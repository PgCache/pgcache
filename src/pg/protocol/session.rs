//! Per-connection extended-query session state.
//!
//! The mutable state a proxy connection carries between messages — the prepared
//! statements it has parsed and the portals bound from them — as opposed to the
//! stateless wire parsers in [`extended`](super::extended), which only decode a
//! frame into a DTO.

use std::sync::Arc;

use ecow::EcoString;
use tokio_util::bytes::Bytes;

use super::ByteString;
use crate::cache::query::DigestedQuery;
use crate::oid::TypeOid;
use crate::query::write::StatementEffects;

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

/// Prepared statement stored in connection state
#[derive(Debug, Clone)]
pub(crate) struct PreparedStatement {
    /// `ByteString`: a refcounted view into the Parse frame, so storing and
    /// cloning the SQL (e.g. into the describe-cache key) never copies it.
    pub sql: ByteString,
    /// Parameter type OIDs as resolved by origin's `ParameterDescription`,
    /// falling back to the client-supplied OIDs until origin replies. Used
    /// for query fingerprinting under cacheable execution.
    pub parameter_oids: Vec<TypeOid>,
    /// Immutable snapshot of the client-supplied OIDs from `Parse`. Used in
    /// the describe-cache key so populate and lookup hash identically.
    pub client_parameter_oids: Vec<TypeOid>,
    pub sql_type: StatementType,
    /// Raw ParameterDescription bytes from origin, used for Describe('S') in
    /// pipeline. `Bytes` (not `BytesMut`): written once from origin, then only
    /// read and cheaply (refcount) cloned into the describe cache and synth path.
    pub parameter_description: Option<Bytes>,
    /// Raw RowDescription bytes from origin's Describe('S') response. `None`
    /// when origin returned `NoData`; pair with `describe_no_data` to
    /// distinguish "not yet captured" from "captured, no result columns".
    pub row_description: Option<Bytes>,
    /// Origin's Describe('S') response was `NoData`. See `row_description`.
    pub describe_no_data: bool,
    /// True when origin has acknowledged this statement (ParseComplete received).
    /// Gates pipeline activation — the proxy only buffers Parse/Bind/Execute
    /// when origin_prepared is true.
    pub origin_prepared: bool,
    /// Raw Parse message bytes, stored for proactive origin forwarding.
    /// On cache hit for a named statement, origin never sees Parse — these
    /// bytes let the proxy send Parse+Sync to origin so subsequent Bind-only
    /// or transaction paths work correctly. `Bytes` (refcounted, frozen from the
    /// codec split) so storing it doesn't deep-copy the Parse message.
    pub parse_bytes: Option<Bytes>,
    /// What executing the statement does to the connection's tracked state
    /// (write log, isolation, block boundary), captured at Parse time.
    pub effects: StatementEffects,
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

/// Portal (bound prepared statement) stored in connection state
#[derive(Debug, Clone)]
pub(crate) struct Portal {
    pub statement_name: EcoString,
    pub parameter_values: Vec<Option<Bytes>>,
    pub parameter_formats: Vec<i16>, // 0=text, 1=binary
    pub result_formats: ResultFormats,
}
