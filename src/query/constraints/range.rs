//! Value-domain range algebra: reduce a column's constraints to a
//! [`ColumnRange`], and decide whether one range subsumes another.
//!
//! Pure value-level reasoning — no AST. The AST-walking extraction that
//! produces the constraints lives in [`extract`](super::extract); this module
//! is also the range vocabulary consumed by `query::constraint_index`.

use std::cmp::Ordering;
use std::collections::HashSet;

use super::{ColumnConstraintKind, ConstraintValue, NullTest, TableConstraint};
use crate::query::ast::BinaryOp;

/// One end of a column's value range
#[derive(Debug, Clone)]
pub(crate) struct RangeBound {
    pub(crate) value: ConstraintValue,
    pub(super) inclusive: bool, // true = >= or <=, false = > or <
}

/// Canonical representation of all constraints on a single column, reduced
/// from a set of (BinaryOp, ConstraintValue) pairs. Used by subsumption checking.
#[derive(Debug, Clone)]
pub(crate) enum ColumnRange {
    /// Values are incomparable (Parameter, Null, mixed types) — can't reason
    Unknown,
    /// No constraints — any value matches
    Unconstrained,
    /// Contradictory constraints — no value can satisfy (e.g., = 5 AND > 10)
    Empty,
    /// Exactly one value: column = v
    Equal(ConstraintValue),
    /// Finite set of allowed values: column IN (v1, v2, ...)
    InSet(HashSet<ConstraintValue>),
    /// Only NULL: column IS NULL. No other range admits NULL.
    Null,
    /// Bounded interval with possible exclusions. Excludes NULL, as every
    /// comparison does; unbounded without exclusions it is `IS NOT NULL`.
    Range {
        lower: Option<RangeBound>,
        upper: Option<RangeBound>,
        not_equal: Vec<ConstraintValue>,
    },
}

/// Which end of a range a bound sits on. Every bound rule below is written for
/// a lower bound; an upper bound is the same rule with the order reversed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BoundSide {
    Lower,
    Upper,
}

impl BoundSide {
    pub(super) const BOTH: [Self; 2] = [Self::Lower, Self::Upper];

    /// `ord` as seen from this side: for an upper bound, "greater" means
    /// further inside the range.
    fn orient(self, ord: Ordering) -> Ordering {
        match self {
            Self::Lower => ord,
            Self::Upper => ord.reverse(),
        }
    }

    /// Whether a value ordered `value_vs_bound` against a bound on this side
    /// satisfies it.
    pub(super) fn admits(self, value_vs_bound: Ordering, inclusive: bool) -> bool {
        match self.orient(value_vs_bound) {
            Ordering::Greater => true,
            Ordering::Equal => inclusive,
            Ordering::Less => false,
        }
    }
}

/// Tighten a bound: keep the more restrictive of the two (the higher lower
/// bound, the lower upper bound). At equal values, exclusive is tighter than
/// inclusive. Returns None if values are incomparable.
fn bound_tighten(
    side: BoundSide,
    existing: &RangeBound,
    candidate: &RangeBound,
) -> Option<RangeBound> {
    existing
        .value
        .value_order(&candidate.value)
        .map(|ord| match side.orient(ord) {
            // candidate is further inside → tighter
            Ordering::Less => candidate.clone(),
            Ordering::Greater => existing.clone(),
            // same value: exclusive wins
            Ordering::Equal => RangeBound {
                value: existing.value.clone(),
                inclusive: existing.inclusive && candidate.inclusive,
            },
        })
}

/// Whether `value` satisfies `bound`; None if incomparable.
fn value_satisfies(side: BoundSide, value: &ConstraintValue, bound: &RangeBound) -> Option<bool> {
    value
        .value_order(&bound.value)
        .map(|ord| side.admits(ord, bound.inclusive))
}

/// Merge `candidate` into the bound on `side`; false if incomparable.
fn bound_merge(slot: &mut Option<RangeBound>, side: BoundSide, candidate: RangeBound) -> bool {
    let merged = match slot.as_ref() {
        None => Some(candidate),
        Some(existing) => bound_tighten(side, existing, &candidate),
    };
    match merged {
        Some(bound) => {
            *slot = Some(bound);
            true
        }
        None => false,
    }
}

/// A range decided before every constraint has been read.
enum Settled {
    Unknown,
    Empty,
}

impl From<Settled> for ColumnRange {
    fn from(settled: Settled) -> Self {
        match settled {
            Settled::Unknown => Self::Unknown,
            Settled::Empty => Self::Empty,
        }
    }
}

/// A column's constraints sorted by what they say.
#[derive(Default)]
struct ConstraintParts<'a> {
    comparisons: Vec<(BinaryOp, &'a ConstraintValue)>,
    in_set: Option<&'a [ConstraintValue]>,
    null_test: Option<NullTest>,
}

fn constraints_partition<'a>(
    constraints: &[&'a TableConstraint],
) -> Result<ConstraintParts<'a>, Settled> {
    let mut parts = ConstraintParts::default();
    for constraint in constraints {
        match &constraint.kind {
            ColumnConstraintKind::Comparison { op, value }
            | ColumnConstraintKind::CastComparison { op, value, .. } => {
                parts.comparisons.push((*op, value));
            }
            ColumnConstraintKind::AnyOf(values) => {
                // Several sets on one column would intersect; rare enough
                // to leave unknown.
                if parts.in_set.replace(values.as_slice()).is_some() {
                    return Err(Settled::Unknown);
                }
            }
            ColumnConstraintKind::NullTest(test) => {
                let previous = parts.null_test.replace(*test);
                if previous.is_some_and(|existing| existing != *test) {
                    return Err(Settled::Empty);
                }
            }
        }
    }
    Ok(parts)
}

/// The range a NULL test decides on its own; `None` when the column's
/// comparisons and set still have the say.
fn null_test_range(null_test: Option<NullTest>, value_constrained: bool) -> Option<ColumnRange> {
    match null_test {
        // A comparison or set admits no NULL, so beside one nothing is left.
        Some(NullTest::IsNull) if value_constrained => Some(ColumnRange::Empty),
        Some(NullTest::IsNull) => Some(ColumnRange::Null),
        // Every comparison already rejects NULL; alone it is the unbounded range.
        Some(NullTest::IsNotNull) if !value_constrained => Some(ColumnRange::Range {
            lower: None,
            upper: None,
            not_equal: Vec::new(),
        }),
        Some(NullTest::IsNotNull) | None => None,
    }
}

/// Build a ColumnRange from all constraints on a single column.
pub(crate) fn column_range_build(constraints: &[&TableConstraint]) -> ColumnRange {
    if constraints.is_empty() {
        return ColumnRange::Unconstrained;
    }
    let parts = match constraints_partition(constraints) {
        Ok(parts) => parts,
        Err(settled) => return settled.into(),
    };
    let value_constrained = !parts.comparisons.is_empty() || parts.in_set.is_some();
    if let Some(range) = null_test_range(parts.null_test, value_constrained) {
        return range;
    }
    match parts.in_set {
        Some(set_values) => in_set_range_build(set_values, &parts.comparisons),
        None => comparison_range_build(&parts.comparisons),
    }
}

/// Build a ColumnRange from an IN-set, optionally intersected with comparisons.
fn in_set_range_build(
    set_values: &[ConstraintValue],
    comparisons: &[(BinaryOp, &ConstraintValue)],
) -> ColumnRange {
    if set_values.is_empty() {
        return ColumnRange::Empty;
    }

    // Any incomparable value in the set makes it unknowable
    if set_values.iter().any(ConstraintValue::is_incomparable) {
        return ColumnRange::Unknown;
    }

    // If no comparisons, return the set directly
    if comparisons.is_empty() {
        return ColumnRange::InSet(set_values.iter().cloned().collect());
    }

    // Build a temporary range from comparisons and filter the set
    let filter_range = comparison_range_build(comparisons);

    match filter_range {
        ColumnRange::Unknown => ColumnRange::Unknown,
        ColumnRange::Empty => ColumnRange::Empty,
        ColumnRange::Unconstrained => ColumnRange::InSet(set_values.iter().cloned().collect()),
        ColumnRange::Equal(v) => {
            if set_values.contains(&v) {
                ColumnRange::Equal(v)
            } else {
                ColumnRange::Empty
            }
        }
        ColumnRange::InSet(_) | ColumnRange::Null => {
            // comparison_range_build produces neither; Unknown is the safe
            // answer (never claims subsumption) if that ever changes.
            debug_assert!(
                false,
                "comparison_range_build produces neither InSet nor Null"
            );
            ColumnRange::Unknown
        }
        ColumnRange::Range {
            ref lower,
            ref upper,
            ref not_equal,
        } => set_within_range(set_values, RangeView::new(lower, upper, not_equal)),
    }
}

/// The values of `set_values` inside `range`: none is empty, one is that
/// value, more are a set.
fn set_within_range(set_values: &[ConstraintValue], range: RangeView<'_>) -> ColumnRange {
    let mut within = set_values
        .iter()
        .filter(|value| range_contains_value(range, value))
        .cloned();
    match (within.next(), within.next()) {
        (None, _) => ColumnRange::Empty,
        (Some(first), None) => ColumnRange::Equal(first),
        (Some(first), Some(second)) => {
            let mut set: HashSet<ConstraintValue> = HashSet::from_iter([first, second]);
            set.extend(within);
            ColumnRange::InSet(set)
        }
    }
}

/// A column's comparisons gathered by what each one bounds.
#[derive(Default)]
struct ComparisonFold<'a> {
    equal: Option<&'a ConstraintValue>,
    lower: Option<RangeBound>,
    upper: Option<RangeBound>,
    not_equal: Vec<ConstraintValue>,
}

impl<'a> ComparisonFold<'a> {
    fn comparison_add(&mut self, op: BinaryOp, value: &'a ConstraintValue) -> Result<(), Settled> {
        if value.is_incomparable() {
            return Err(Settled::Unknown);
        }
        match op {
            BinaryOp::Equal => self.equal_add(value),
            BinaryOp::NotEqual => {
                self.not_equal.push(value.clone());
                Ok(())
            }
            BinaryOp::GreaterThan => self.bound_add(BoundSide::Lower, value, false),
            BinaryOp::GreaterThanOrEqual => self.bound_add(BoundSide::Lower, value, true),
            BinaryOp::LessThan => self.bound_add(BoundSide::Upper, value, false),
            BinaryOp::LessThanOrEqual => self.bound_add(BoundSide::Upper, value, true),
            BinaryOp::And
            | BinaryOp::Or
            | BinaryOp::Like
            | BinaryOp::ILike
            | BinaryOp::NotLike
            | BinaryOp::NotILike
            | BinaryOp::RegexMatch
            | BinaryOp::RegexIMatch
            | BinaryOp::NotRegexMatch
            | BinaryOp::NotRegexIMatch
            | BinaryOp::IsDistinctFrom
            | BinaryOp::IsNotDistinctFrom => Err(Settled::Unknown),
        }
    }

    fn equal_add(&mut self, value: &'a ConstraintValue) -> Result<(), Settled> {
        match self.equal {
            None => {
                self.equal = Some(value);
                Ok(())
            }
            Some(existing) if *existing == *value => Ok(()),
            // contradictory: = 5 AND = 3
            Some(_) => Err(Settled::Empty),
        }
    }

    fn bound_add(
        &mut self,
        side: BoundSide,
        value: &ConstraintValue,
        inclusive: bool,
    ) -> Result<(), Settled> {
        let slot = match side {
            BoundSide::Lower => &mut self.lower,
            BoundSide::Upper => &mut self.upper,
        };
        let candidate = RangeBound {
            value: value.clone(),
            inclusive,
        };
        if bound_merge(slot, side, candidate) {
            Ok(())
        } else {
            Err(Settled::Unknown)
        }
    }

    /// The single value `value` when the bounds and not-equals admit it.
    fn equality_range(&self, value: &ConstraintValue) -> Result<ColumnRange, Settled> {
        for (side, bound) in [
            (BoundSide::Lower, &self.lower),
            (BoundSide::Upper, &self.upper),
        ] {
            if let Some(bound) = bound {
                bound_admits(side, value, bound)?;
            }
        }
        if self.not_equal.contains(value) {
            return Err(Settled::Empty);
        }
        Ok(ColumnRange::Equal(value.clone()))
    }

    /// The interval between the bounds, once they are known not to cross.
    fn bounds_range(self) -> Result<ColumnRange, Settled> {
        if let (Some(lower), Some(upper)) = (&self.lower, &self.upper) {
            match lower.value.value_order(&upper.value) {
                Some(Ordering::Greater) => return Err(Settled::Empty),
                Some(Ordering::Equal) => return bounds_point_range(lower, upper, &self.not_equal),
                Some(Ordering::Less) => {}
                None => return Err(Settled::Unknown),
            }
        }
        Ok(ColumnRange::Range {
            lower: self.lower,
            upper: self.upper,
            not_equal: self.not_equal,
        })
    }
}

fn bound_admits(
    side: BoundSide,
    value: &ConstraintValue,
    bound: &RangeBound,
) -> Result<(), Settled> {
    match value_satisfies(side, value, bound) {
        Some(true) => Ok(()),
        Some(false) => Err(Settled::Empty),
        None => Err(Settled::Unknown),
    }
}

/// Bounds meeting at one value: the single point when both include it and
/// nothing excludes it.
fn bounds_point_range(
    lower: &RangeBound,
    upper: &RangeBound,
    not_equal: &[ConstraintValue],
) -> Result<ColumnRange, Settled> {
    if !lower.inclusive || !upper.inclusive {
        return Err(Settled::Empty);
    }
    if not_equal.contains(&lower.value) {
        return Err(Settled::Empty);
    }
    Ok(ColumnRange::Equal(lower.value.clone()))
}

/// Build a ColumnRange from comparison-only constraints (no in-sets).
fn comparison_range_build(comparisons: &[(BinaryOp, &ConstraintValue)]) -> ColumnRange {
    if comparisons.is_empty() {
        return ColumnRange::Unconstrained;
    }
    comparisons_range(comparisons).unwrap_or_else(ColumnRange::from)
}

fn comparisons_range(comparisons: &[(BinaryOp, &ConstraintValue)]) -> Result<ColumnRange, Settled> {
    let mut fold = ComparisonFold::default();
    for &(op, value) in comparisons {
        fold.comparison_add(op, value)?;
    }
    match fold.equal {
        Some(value) => fold.equality_range(value),
        None => fold.bounds_range(),
    }
}

/// The bounds and exclusions of a [`ColumnRange::Range`], borrowed.
#[derive(Debug, Clone, Copy)]
pub(super) struct RangeView<'a> {
    pub(super) lower: &'a Option<RangeBound>,
    pub(super) upper: &'a Option<RangeBound>,
    pub(super) not_equal: &'a [ConstraintValue],
}

impl<'a> RangeView<'a> {
    pub(super) fn new(
        lower: &'a Option<RangeBound>,
        upper: &'a Option<RangeBound>,
        not_equal: &'a [ConstraintValue],
    ) -> Self {
        Self {
            lower,
            upper,
            not_equal,
        }
    }

    pub(super) fn bound(&self, side: BoundSide) -> Option<&'a RangeBound> {
        match side {
            BoundSide::Lower => self.lower.as_ref(),
            BoundSide::Upper => self.upper.as_ref(),
        }
    }
}

/// Check if a value falls within a range (satisfies bounds and isn't
/// excluded). An incomparable bound counts as not containing it.
fn range_contains_value(range: RangeView<'_>, value: &ConstraintValue) -> bool {
    let within = BoundSide::BOTH.into_iter().all(|side| {
        range
            .bound(side)
            .is_none_or(|bound| value_satisfies(side, value, bound) == Some(true))
    });
    within && !range.not_equal.contains(value)
}

/// Whether `a` is at least as restrictive as `b` on `side`. At the same value,
/// `a` is at least as tight if it is exclusive or both are inclusive.
fn bound_at_least_as_tight(side: BoundSide, a: &RangeBound, b: &RangeBound) -> Option<bool> {
    a.value
        .value_order(&b.value)
        .map(|ord| match side.orient(ord) {
            Ordering::Greater => true,
            Ordering::Less => false,
            Ordering::Equal => !a.inclusive || b.inclusive,
        })
}

/// A cached bound is covered when new has a bound on that side at least as
/// tight; new being open-ended there is not covered.
fn bound_covered(side: BoundSide, cached: Option<&RangeBound>, new: Option<&RangeBound>) -> bool {
    match (cached, new) {
        (None, _) => true,
        (Some(_), None) => false,
        (Some(cached), Some(new)) => bound_at_least_as_tight(side, new, cached) == Some(true),
    }
}

fn range_subsumes_range(cached: RangeView<'_>, new: RangeView<'_>) -> bool {
    let bounds_covered = BoundSide::BOTH
        .into_iter()
        .all(|side| bound_covered(side, cached.bound(side), new.bound(side)));
    // Each cached exclusion must be excluded by new too: in new's own
    // exclusions, or outside new's range entirely.
    let new_bounds_only = RangeView {
        not_equal: &[],
        ..new
    };
    bounds_covered
        && cached.not_equal.iter().all(|excluded| {
            new.not_equal.contains(excluded) || !range_contains_value(new_bounds_only, excluded)
        })
}

/// Check if cached's ColumnRange subsumes new's ColumnRange.
/// Returns true if every value matching new also matches cached.
pub(super) fn column_range_subsumes(cached: &ColumnRange, new: &ColumnRange) -> bool {
    match (cached, new) {
        // Unknown: can't reason
        (ColumnRange::Unknown, _) | (_, ColumnRange::Unknown) => false,

        // Empty cached: no data to serve from
        (ColumnRange::Empty, _) => false,

        // Empty new: returns nothing, trivially covered
        (_, ColumnRange::Empty) => true,

        // Unconstrained cached: loaded all rows
        (ColumnRange::Unconstrained, _) => true,

        // Unconstrained new: wants everything, cached is restricted
        (_, ColumnRange::Unconstrained) => false,

        // Only NULL covers only NULL; no other range admits NULL
        (ColumnRange::Null, ColumnRange::Null) => true,
        (ColumnRange::Null, _) | (_, ColumnRange::Null) => false,

        // Equal vs Equal
        (ColumnRange::Equal(a), ColumnRange::Equal(b)) => *a == *b,

        // Equal cached can't subsume anything broader
        (ColumnRange::Equal(_), ColumnRange::Range { .. } | ColumnRange::InSet(_)) => false,

        // InSet cached, InSet new: subset check
        (ColumnRange::InSet(cached_set), ColumnRange::InSet(new_set)) => {
            new_set.is_subset(cached_set)
        }

        // InSet cached, Equal new: point in set
        (ColumnRange::InSet(set), ColumnRange::Equal(v)) => set.contains(v),

        // InSet cached, Range new: set is finite, range may be infinite — not subsumed
        (ColumnRange::InSet(_), ColumnRange::Range { .. }) => false,

        // Range cached, InSet new: check all values in the set are within range
        (
            ColumnRange::Range {
                lower,
                upper,
                not_equal,
            },
            ColumnRange::InSet(set),
        ) => set
            .iter()
            .all(|v| range_contains_value(RangeView::new(lower, upper, not_equal), v)),

        // Range cached, Equal new: check point within interval
        (
            ColumnRange::Range {
                lower,
                upper,
                not_equal,
            },
            ColumnRange::Equal(v),
        ) => range_contains_value(RangeView::new(lower, upper, not_equal), v),

        // Range vs Range: full containment check
        (
            ColumnRange::Range {
                lower: cl,
                upper: cu,
                not_equal: cne,
            },
            ColumnRange::Range {
                lower: nl,
                upper: nu,
                not_equal: nne,
            },
        ) => range_subsumes_range(RangeView::new(cl, cu, cne), RangeView::new(nl, nu, nne)),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::wildcard_enum_match_arm)]

    use super::*;
    use crate::query::ast::{LiteralValue, ParameterNumber};

    // ========== ColumnRange unit tests ==========

    fn constraint(kind: ColumnConstraintKind) -> TableConstraint {
        TableConstraint {
            column: "col".into(),
            kind,
        }
    }

    fn comparison(op: BinaryOp, value: impl Into<ConstraintValue>) -> TableConstraint {
        constraint(ColumnConstraintKind::Comparison {
            op,
            value: value.into(),
        })
    }

    /// Helper: build a ColumnRange from comparison tuples (convenience for tests)
    fn range_from_comparisons(comparisons: &[(BinaryOp, ConstraintValue)]) -> ColumnRange {
        let tcs: Vec<TableConstraint> = comparisons
            .iter()
            .map(|(op, val)| comparison(*op, val.clone()))
            .collect();
        let refs: Vec<&TableConstraint> = tcs.iter().collect();
        column_range_build(&refs)
    }

    #[test]
    fn test_column_range_build_unconstrained() {
        let range = range_from_comparisons(&[]);
        assert!(matches!(range, ColumnRange::Unconstrained));
    }

    #[test]
    fn test_column_range_build_equal() {
        let range = range_from_comparisons(&[(BinaryOp::Equal, LiteralValue::Integer(5).into())]);
        assert!(matches!(
            range,
            ColumnRange::Equal(ConstraintValue::Raw(LiteralValue::Integer(5)))
        ));
    }

    #[test]
    fn test_column_range_build_contradictory_equals() {
        let range = range_from_comparisons(&[
            (BinaryOp::Equal, LiteralValue::Integer(5).into()),
            (BinaryOp::Equal, LiteralValue::Integer(3).into()),
        ]);
        assert!(matches!(range, ColumnRange::Empty));
    }

    #[test]
    fn test_column_range_build_equal_with_not_equal_contradiction() {
        let range = range_from_comparisons(&[
            (BinaryOp::Equal, LiteralValue::Integer(5).into()),
            (BinaryOp::NotEqual, LiteralValue::Integer(5).into()),
        ]);
        assert!(matches!(range, ColumnRange::Empty));
    }

    #[test]
    fn test_column_range_build_bounds_contradictory() {
        let range = range_from_comparisons(&[
            (BinaryOp::GreaterThan, LiteralValue::Integer(10).into()),
            (BinaryOp::LessThan, LiteralValue::Integer(5).into()),
        ]);
        assert!(matches!(range, ColumnRange::Empty));
    }

    #[test]
    fn test_column_range_build_bounds_equal_exclusive() {
        let range = range_from_comparisons(&[
            (BinaryOp::GreaterThan, LiteralValue::Integer(5).into()),
            (BinaryOp::LessThan, LiteralValue::Integer(5).into()),
        ]);
        assert!(matches!(range, ColumnRange::Empty));
    }

    /// A labelled build input and a check on the range it produces.
    type BuildCase = (
        &'static str,
        Vec<(BinaryOp, LiteralValue)>,
        fn(&ColumnRange) -> bool,
    );

    fn is_equal_to(range: &ColumnRange, expected: i64) -> bool {
        matches!(range, ColumnRange::Equal(ConstraintValue::Raw(LiteralValue::Integer(v))) if *v == expected)
    }

    fn bound_is(bound: &Option<RangeBound>, expected: i64, inclusive: bool) -> bool {
        matches!(bound, Some(b) if b.value == LiteralValue::Integer(expected).into() && b.inclusive == inclusive)
    }

    #[test]
    fn test_column_range_build_bound_interactions() {
        use BinaryOp::{Equal, GreaterThan, GreaterThanOrEqual, LessThan, LessThanOrEqual};
        use LiteralValue::Integer;
        let cases: [BuildCase; 5] = [
            (
                "= 5 AND > 10 contradicts",
                vec![(Equal, Integer(5)), (GreaterThan, Integer(10))],
                |r| matches!(r, ColumnRange::Empty),
            ),
            (
                "= 5 AND > 3 keeps the point",
                vec![(Equal, Integer(5)), (GreaterThan, Integer(3))],
                |r| is_equal_to(r, 5),
            ),
            (
                ">= 5 AND <= 5 collapses to a point",
                vec![
                    (GreaterThanOrEqual, Integer(5)),
                    (LessThanOrEqual, Integer(5)),
                ],
                |r| is_equal_to(r, 5),
            ),
            (
                "> 3 AND > 7 keeps the higher lower bound",
                vec![(GreaterThan, Integer(3)), (GreaterThan, Integer(7))],
                |r| {
                    matches!(r, ColumnRange::Range { lower, upper: None, .. }
                        if bound_is(lower, 7, false))
                },
            ),
            (
                "< 10 AND < 5 keeps the lower upper bound",
                vec![(LessThan, Integer(10)), (LessThan, Integer(5))],
                |r| {
                    matches!(r, ColumnRange::Range { lower: None, upper, .. }
                        if bound_is(upper, 5, false))
                },
            ),
        ];
        for (label, comparisons, expected) in cases {
            let comparisons: Vec<(BinaryOp, ConstraintValue)> = comparisons
                .into_iter()
                .map(|(op, value)| (op, value.into()))
                .collect();
            let range = range_from_comparisons(&comparisons);
            assert!(expected(&range), "{label}: got {range:?}");
        }
    }

    /// A null test alone is its own range; beside a comparison or set,
    /// `IS NULL` leaves nothing and `IS NOT NULL` changes nothing (PGC-533).
    #[test]
    fn test_column_range_build_null_tests() {
        let null_test = |test| constraint(ColumnConstraintKind::NullTest(test));
        let comparison = |op, v| comparison(op, LiteralValue::Integer(v));
        let build = |constraints: &[TableConstraint]| {
            column_range_build(&constraints.iter().collect::<Vec<_>>())
        };
        assert!(matches!(
            build(&[null_test(NullTest::IsNull)]),
            ColumnRange::Null
        ));
        assert!(matches!(
            build(&[null_test(NullTest::IsNotNull)]),
            ColumnRange::Range { lower: None, upper: None, ref not_equal } if not_equal.is_empty()
        ));
        assert!(matches!(
            build(&[null_test(NullTest::IsNull), comparison(BinaryOp::Equal, 5)]),
            ColumnRange::Empty
        ));
        assert!(matches!(
            build(&[
                null_test(NullTest::IsNull),
                constraint(ColumnConstraintKind::AnyOf(vec![
                    LiteralValue::Integer(1).into()
                ]))
            ]),
            ColumnRange::Empty
        ));
        assert!(matches!(
            build(&[null_test(NullTest::IsNull), null_test(NullTest::IsNotNull)]),
            ColumnRange::Empty
        ));
        assert!(matches!(
            build(&[null_test(NullTest::IsNotNull), comparison(BinaryOp::GreaterThan, 3)]),
            ColumnRange::Range { ref lower, upper: None, .. } if bound_is(lower, 3, false)
        ));
        assert!(matches!(
            build(&[
                null_test(NullTest::IsNotNull),
                null_test(NullTest::IsNotNull)
            ]),
            ColumnRange::Range {
                lower: None,
                upper: None,
                ..
            }
        ));
    }

    #[test]
    fn test_column_range_build_placeholder_unknown() {
        let range = range_from_comparisons(&[(
            BinaryOp::Equal,
            ConstraintValue::Placeholder(ParameterNumber::new(1)),
        )]);
        assert!(matches!(range, ColumnRange::Unknown));
    }

    #[test]
    fn test_column_range_build_null_unknown() {
        let range = range_from_comparisons(&[(BinaryOp::Equal, LiteralValue::Null.into())]);
        assert!(matches!(range, ColumnRange::Unknown));
    }

    /// The canonicalization comparator keeps a total byte order for strings —
    /// hash determinism only, never a PG-semantic claim.
    #[test]
    fn test_canonical_order_sorts_strings() {
        let mut values: [ConstraintValue; 2] = [
            LiteralValue::String("b".into()).into(),
            LiteralValue::String("a".into()).into(),
        ];
        values.sort_by(|a, b| a.canonical_order(b));
        assert_eq!(values[0], LiteralValue::String("a".into()).into());
    }
}
