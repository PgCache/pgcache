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
/// column, and N codes are per-column. N identical codes are collapsed at
/// parse time — they are wire-equivalent to a single code — and all-text is
/// always `Implicit`, so each intent has one value and the common cases stay
/// allocation-free.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub enum ResultFormats {
    /// Every column as text: no format codes, or only zeros.
    #[default]
    Implicit,
    /// One non-text format code for all columns (1 = binary).
    Uniform(i16),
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
        match first {
            0 => Self::Implicit,
            code => Self::Uniform(code),
        }
    }

    /// The codes as a Bind carries them.
    pub(crate) fn codes(&self) -> &[i16] {
        match self {
            Self::Implicit => &[],
            Self::Uniform(code) => std::slice::from_ref(code),
            Self::PerColumn(codes) => codes,
        }
    }

    /// Whether every code is a format PostgreSQL has: text (0) or binary (1).
    pub(crate) fn codes_supported(&self) -> bool {
        self.codes().iter().all(|code| matches!(code, 0 | 1))
    }
}
