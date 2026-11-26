use std::sync::Arc;

use crate::cache::query::CacheableQuery;
use crate::query::ast::SessionDigest;
use crate::query::ast::rope::QueryTree;

/// A cacheable query as its statement's text classified it, with the digest
/// its session keys are made from. The digest is taken once, here, so a read
/// of an already-classified text keys without walking its tree. The form with
/// bind values in place is never keyed and stays a bare [`CacheableQuery`].
#[derive(Debug, Clone)]
pub struct DigestedQuery {
    cacheable: Arc<CacheableQuery>,
    session_digest: SessionDigest,
}

impl DigestedQuery {
    pub fn new(cacheable: CacheableQuery) -> Self {
        let session_digest = SessionDigest::of(cacheable.tree());
        Self {
            cacheable: Arc::new(cacheable),
            session_digest,
        }
    }

    pub fn cacheable(&self) -> &Arc<CacheableQuery> {
        &self.cacheable
    }

    pub fn tree(&self) -> &QueryTree {
        self.cacheable.tree()
    }

    pub fn session_digest(&self) -> SessionDigest {
        self.session_digest
    }
}
