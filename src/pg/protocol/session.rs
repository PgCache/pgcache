//! What a proxy connection keeps about a statement and a portal beyond the
//! wire frames: a statement's classification and a Bind's result formats. The
//! session itself lives with the connection (`proxy::connection::session`).

use std::sync::Arc;

use crate::cache::query::DigestedQuery;

/// Classification of a prepared statement based on SQL analysis
#[derive(Debug, Clone)]
pub(crate) enum StatementType {
    /// SELECT statement that can be cached
    Cacheable(DigestedQuery),
    /// Non-SELECT statement (INSERT, UPDATE, DELETE, DDL, etc.)
    NonSelect,
    /// SELECT statement that cannot be cached (complex features)
    UncacheableSelect,
    /// Failed to parse the SQL
    ParseError,
}

/// Result-column format codes from a Bind message, collapsed to intent.
///
/// Per the protocol, zero codes means all-text, one code applies to every
/// column, and N codes are per-column. N identical codes ask for what a
/// single code does, but origin still refuses them unless N is the number of
/// result columns, so they keep their count. Only a mixed list allocates.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub enum ResultFormats {
    /// Every column as text: no format codes, or a single zero.
    #[default]
    Implicit,
    /// One non-text format code for all columns (1 = binary).
    Uniform(i16),
    /// The same code given once per column, for `count` columns.
    Repeated { code: i16, count: usize },
    /// Genuinely mixed per-column format codes. Refcounted: a read clones
    /// the list into its cache message and its memo key.
    PerColumn(Arc<[i16]>),
}

impl ResultFormats {
    /// The formats a Bind's code list asks for. Only a mixed list allocates.
    pub(crate) fn from_codes(codes: impl Iterator<Item = i16> + Clone) -> Self {
        let Some(first) = codes.clone().next() else {
            return Self::Implicit;
        };
        if codes.clone().any(|code| code != first) {
            return Self::PerColumn(codes.collect());
        }
        match (first, codes.count()) {
            (0, 1) => Self::Implicit,
            (code, 1) => Self::Uniform(code),
            (code, count) => Self::Repeated { code, count },
        }
    }

    /// The codes as a Bind to the cache database carries them: a repeated
    /// code once, which asks for the same.
    pub(crate) fn codes(&self) -> &[i16] {
        match self {
            Self::Implicit => &[],
            Self::Uniform(code) | Self::Repeated { code, .. } => std::slice::from_ref(code),
            Self::PerColumn(codes) => codes,
        }
    }

    /// How many result columns the client's Bind gave codes for, when it
    /// gave one each: origin refuses any other number than the result has.
    pub(crate) fn column_count(&self) -> Option<usize> {
        match self {
            Self::Implicit | Self::Uniform(_) => None,
            Self::Repeated { count, .. } => Some(*count),
            Self::PerColumn(codes) => Some(codes.len()),
        }
    }

    /// Whether every code is a format PostgreSQL has: text (0) or binary (1).
    pub(crate) fn codes_supported(&self) -> bool {
        self.codes().iter().all(|code| matches!(code, 0 | 1))
    }
}
