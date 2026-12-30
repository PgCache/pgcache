//! CDC point probe: which indexed entries could a concrete row satisfy. The
//! row is treated as an `Equal`-on-every-column query, with each column value
//! coerced into its keyable forms. Proxy-only — the analysis build never
//! probes by row.

use ordered_float::NotNan;
use smallvec::SmallVec;

use super::value_key::ValueKey;
use super::{ConstraintIndex, IdSet};
use crate::catalog::{ColumnMetadata, TableMetadata};
use crate::id_hash::IdHashable;
use crate::pg::protocol::ByteString;
use crate::query::ast::LiteralValue;
use crate::query::constraints::ColumnRange;
use crate::query::evaluate::bool_wire_text_parse;
use crate::query::typed_compare::{ValueKind, wire_text_index_key};

/// Per-column candidate forms a CDC row value can take: the literal string plus
/// optional float/bool reinterpretations. A fixed array (one slot per form) so
/// the per-row point probe never heap-allocates on this axis (PGC-341), and so
/// adding a fourth reinterpretation is a compile error (`[_; 3]` can't hold it)
/// — forcing a deliberate decision about the capacity rather than a silent
/// heap spill. Empty slots are `None`; iterate with `.iter().flatten()`.
pub(crate) type ColumnForms = [Option<ColumnRange>; 3];

/// Per-column `ValueKey`s extracted from a column's `Equal` forms — one slot per
/// `ColumnForms` slot (a form is keyable or it isn't), same fixed-array rules.
type ColumnKeys = [Option<ValueKey>; 3];

/// Per-class collection: one `ColumnForms` per column in the class. Unlike the
/// per-column forms (always ≤3), the column count is data-dependent and
/// unbounded (wide composite predicates), so this is a `SmallVec` — inline for
/// the common 1–2 column case, with a correct heap spill for wider classes,
/// rather than a fixed array (PGC-341).
type ClassForms = SmallVec<[ColumnForms; 2]>;

/// Per-class collection of `ColumnKeys`, same shape and rationale as `ClassForms`.
type ClassKeys = SmallVec<[ColumnKeys; 2]>;

/// A row image to probe with, and what an empty slot of it means. An image
/// that knows a column is NULL probes only the entries a NULL can satisfy;
/// one that does not know the column probes every entry constraining it.
#[derive(Debug, Clone, Copy)]
pub(crate) enum ProbeRow<'a> {
    /// Every column carries its value: an empty slot is SQL NULL.
    Complete(&'a [Option<ByteString>]),
    /// Values at the `known` positions only, an empty slot there SQL NULL.
    Partial {
        row: &'a [Option<ByteString>],
        known: &'a [usize],
    },
    /// Only the primary key is the image's own: whatever else the slice
    /// holds belongs to another version of the row.
    KeyOnly(&'a [Option<ByteString>]),
}

/// What a row image holds for one column.
enum ProbeValue<'a> {
    Value(&'a str),
    Null,
    Unknown,
}

impl<'a> ProbeRow<'a> {
    fn value(self, meta: &ColumnMetadata) -> ProbeValue<'a> {
        let (row, known, null_known) = match self {
            Self::Complete(row) => (row, true, true),
            Self::Partial { row, known } => (row, known.contains(&meta.index()), true),
            Self::KeyOnly(row) => (row, meta.is_primary_key, false),
        };
        match row.get(meta.index()) {
            Some(Some(bytes)) if known => ProbeValue::Value(bytes.as_str()),
            Some(None) if known && null_known => ProbeValue::Null,
            Some(_) | None => ProbeValue::Unknown,
        }
    }
}

/// Coerce a CDC row's value for `column` into the point-probe forms: every
/// keyable interpretation of the wire text, as `Equal` ranges. A present
/// value always yields its lexical `String` form, plus a `Float` form when it
/// parses numerically and a `Boolean` form when it is `t`/`f`. Probing all
/// forms (unioned) is what keeps the probe correct regardless of how the
/// matching entry's literal was typed — a numeric column can hold a
/// `String`-keyed entry via an identity `::text` cast (`val::text = '42'`
/// strips to `Comparison(val, Eq, String("42"))`), and a `String` row form
/// finds it while the `Float` form finds the ordinary `val = 42` entry.
///
/// A known SQL NULL yields `[Null]`: no comparison holds on it, so it
/// reaches only the entries no comparison placed (`IS NULL`, a cast, an
/// unkeyable literal). A column the image does not know, or the table does
/// not have, yields `[Unknown]` — a wildcard that matches every entry
/// constraining the column (conservative, never under-returns). The forms
/// mirror the row-text comparator's row interpretation, so the precise check
/// downstream agrees.
pub(crate) fn row_value_forms(
    table_metadata: &TableMetadata,
    row: ProbeRow<'_>,
    column: &str,
) -> ColumnForms {
    let Some(meta) = table_metadata.columns.get(column) else {
        return [Some(ColumnRange::Unknown), None, None];
    };
    let text = match row.value(meta) {
        ProbeValue::Value(text) => text,
        ProbeValue::Null => return [Some(ColumnRange::Null), None, None],
        ProbeValue::Unknown => return [Some(ColumnRange::Unknown), None, None],
    };
    let kind = ValueKind::of_type(&meta.data_type);
    // One slot per reinterpretation. A fourth would not fit `[_; 3]` — a
    // deliberate compile-time gate on growing the inline capacity.
    //
    // The typed slot is the column kind's key form (PGC-478): a number, a
    // day count or an instant in microseconds, as the entry's typed value
    // keys ([`ValueKey::try_new`]). An untyped column
    // keeps the lexical float reinterpretation.
    let typed = match kind {
        ValueKind::Integer
        | ValueKind::Decimal
        | ValueKind::Float4
        | ValueKind::Float8
        | ValueKind::Date
        | ValueKind::Timestamp
        | ValueKind::TimestampTz => {
            // Text the kind's parser does not read has no key to probe by:
            // the value is as good as unknown.
            let Some(key) = wire_text_index_key(kind, text) else {
                return [Some(ColumnRange::Unknown), None, None];
            };
            Some(ColumnRange::Equal(key.into()))
        }
        ValueKind::Bool
        | ValueKind::Text
        | ValueKind::Bpchar
        | ValueKind::Uuid
        | ValueKind::Enum
        | ValueKind::Unsupported => text
            .parse::<f64>()
            .ok()
            .and_then(|x| NotNan::new(x).ok())
            .map(|n| ColumnRange::Equal(LiteralValue::Float(n).into())),
    };
    let lexical = match kind {
        ValueKind::Bpchar | ValueKind::Uuid => {
            wire_text_index_key(kind, text).unwrap_or_else(|| LiteralValue::String(text.into()))
        }
        ValueKind::Integer
        | ValueKind::Decimal
        | ValueKind::Float4
        | ValueKind::Float8
        | ValueKind::Bool
        | ValueKind::Date
        | ValueKind::Timestamp
        | ValueKind::TimestampTz
        | ValueKind::Text
        | ValueKind::Enum
        | ValueKind::Unsupported => LiteralValue::String(text.into()),
    };
    let boolean =
        bool_wire_text_parse(text).map(|b| ColumnRange::Equal(LiteralValue::Boolean(b).into()));
    [Some(ColumnRange::Equal(lexical.into())), typed, boolean]
}

/// Every joint tuple of the per-column key sets, for the point-probe
/// equality lookup, visited one at a time in a buffer reused across them.
/// Empty input visits one empty tuple (the unconstrained class). Each column
/// carries ≤3 forms and classes have few columns, so the product stays
/// tiny and, up to four columns, on the stack (PGC-341).
fn value_key_tuples(key_sets: &[ColumnKeys], mut visit: impl FnMut(&[ValueKey])) {
    let columns: SmallVec<[SmallVec<[&ValueKey; 3]>; 4]> = key_sets
        .iter()
        .map(|keys| keys.iter().flatten().collect())
        .collect();
    if columns.iter().any(SmallVec::is_empty) {
        return;
    }
    let mut positions: SmallVec<[usize; 4]> = SmallVec::new();
    positions.resize(columns.len(), 0);
    let mut tuple: SmallVec<[ValueKey; 4]> = SmallVec::new();
    loop {
        tuple.clear();
        tuple.extend(
            columns
                .iter()
                .zip(&positions)
                .filter_map(|(keys, &position)| keys.get(position).map(|key| (*key).clone())),
        );
        visit(&tuple);
        // Advance the last column; on wrap, carry into the one before it.
        let mut advanced = false;
        for (position, keys) in positions.iter_mut().zip(&columns).rev() {
            *position += 1;
            if *position < keys.len() {
                advanced = true;
                break;
            }
            *position = 0;
        }
        if !advanced {
            return;
        }
    }
}

impl<K: IdHashable + Copy> ConstraintIndex<K> {
    /// Returning convenience wrapper over [`candidates_point_into`] — production
    /// CDC paths use the `_into` form to reuse a scratch set (PGC-341/344).
    #[cfg(test)]
    pub(crate) fn candidates_point<F>(&self, col_forms_fn: F) -> IdSet<K>
    where
        F: Fn(&str) -> ColumnForms,
    {
        let mut candidates = IdSet::default();
        self.candidates_point_into(col_forms_fn, &mut candidates, |key| key);
        candidates
    }

    /// Like [`candidates_point`], but fills a caller-provided set (cleared first)
    /// instead of allocating a fresh one — lets the CDC hot path reuse a scratch
    /// set, retaining its (possibly large) capacity across probes (PGC-341/344).
    /// Each candidate goes in as `project` maps it.
    pub(crate) fn candidates_point_into<F, O, P>(
        &self,
        col_forms_fn: F,
        candidates: &mut IdSet<O>,
        project: P,
    ) where
        F: Fn(&str) -> ColumnForms,
        O: IdHashable,
        P: Fn(K) -> O,
    {
        candidates.clear();
        self.candidates_point_visit(col_forms_fn, |key| {
            candidates.insert(project(key));
        });
    }

    /// Visit each entry a row with `col_forms_fn`'s values could satisfy,
    /// for a caller that needs no set of them. An entry a value reaches
    /// through two of its forms is visited twice.
    pub(crate) fn candidates_point_visit<F, V>(&self, col_forms_fn: F, mut visit: V)
    where
        F: Fn(&str) -> ColumnForms,
        V: FnMut(K),
    {
        for (column_set, class) in &self.classes {
            let col_forms: ClassForms = column_set
                .columns()
                .iter()
                .map(|c| col_forms_fn(c.as_str()))
                .collect();
            // Equality-pure entries (in `class.equality`) are reachable only
            // through this bucket, and none of them holds on a NULL column.
            // Per column, collect the `ValueKey`s of its `Equal` forms; an
            // empty set (Unknown / non-keyable) is a wildcard for that
            // position. All columns keyed → probe the small cartesian product
            // of joint tuples; any wildcard → scan the bucket, matching
            // non-wildcard positions against their key sets.
            let null_column = col_forms.iter().any(|forms| {
                forms
                    .iter()
                    .flatten()
                    .any(|r| matches!(r, ColumnRange::Null))
            });
            let key_sets: ClassKeys = col_forms
                .iter()
                .map(|forms| {
                    forms.each_ref().map(|slot| {
                        slot.as_ref().and_then(|r| match r {
                            ColumnRange::Equal(v) => ValueKey::try_new(v),
                            ColumnRange::Unknown
                            | ColumnRange::Unconstrained
                            | ColumnRange::Empty
                            | ColumnRange::Null
                            | ColumnRange::InSet(_)
                            | ColumnRange::Range { .. } => None,
                        })
                    })
                })
                .collect();
            if null_column {
                // No equality entry: only the complex ones below.
            } else if key_sets.iter().all(|ks| ks.iter().any(Option::is_some)) {
                value_key_tuples(&key_sets, |tuple| {
                    if let Some(fps) = class.equality.get(tuple) {
                        fps.iter().copied().for_each(&mut visit);
                    }
                });
            } else {
                for (tuple, fps) in &class.equality {
                    let matches = key_sets.iter().zip(tuple).all(|(ks, t)| {
                        // No keyable form for this column → wildcard; else the
                        // tuple value must match one of the column's keys.
                        ks.iter().all(Option::is_none) || ks.iter().flatten().any(|k| k == t)
                    });
                    if matches {
                        fps.iter().copied().for_each(&mut visit);
                    }
                }
            }
            class
                .complex
                .candidates_point(&col_forms)
                .into_iter()
                .for_each(&mut visit);
        }
    }
}
