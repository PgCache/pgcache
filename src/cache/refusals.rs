//! Refusals the writer remembers for the proxy. A read is refused when it
//! names a table that cannot be cached, or a secured table whose policies
//! cannot be inlined for the session's role. Neither depends on the read's
//! literals, so the answer is stored under the question the proxy can ask
//! before it resolves anything: the table name as written, the search_path
//! it resolves on and, for a policy verdict, the role. Dispatch forwards a
//! read naming a refused table without a writer round trip.
//!
//! Only refusals are stored. A stale one costs a forward, which is always
//! correct; a read with no refusal resolves at the writer as before.

use std::hash::{DefaultHasher, Hash, Hasher};

use dashmap::DashMap;
use ecow::EcoString;
use metrics::Counter;

use super::CacheError;
use crate::id_hash::{BuildIdHasher, impl_id_hashable};

const DOMAIN_TABLE: u8 = 1;
const DOMAIN_ROLE: u8 = 2;

/// A table as a read names it: the name it wrote and the search_path the
/// read runs on.
#[derive(Clone, Copy, Debug)]
pub(crate) struct NamedTable<'a> {
    search_path: &'a [EcoString],
    schema: Option<&'a str>,
    name: &'a str,
}

impl<'a> NamedTable<'a> {
    pub(crate) fn new(
        search_path: &'a [EcoString],
        schema: Option<&'a str>,
        name: &'a str,
    ) -> Self {
        Self {
            search_path,
            schema,
            name,
        }
    }

    /// A qualified name means the same on every path, so the path is left
    /// out of its key.
    fn hash_into(self, hasher: &mut DefaultHasher) {
        match self.schema {
            Some(schema) => schema.hash(hasher),
            None => self.search_path.hash(hasher),
        }
        self.schema.is_some().hash(hasher);
        self.name.hash(hasher);
    }
}

/// The hash of a question: a table name as a read wrote it, on a
/// search_path, alone or for one role.
#[repr(transparent)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct RefusalKey(u64);

impl_id_hashable!(RefusalKey);

impl RefusalKey {
    fn table(table: NamedTable<'_>) -> Self {
        let mut hasher = DefaultHasher::new();
        hasher.write_u8(DOMAIN_TABLE);
        table.hash_into(&mut hasher);
        Self(hasher.finish())
    }

    fn role(table: NamedTable<'_>, role: &str) -> Self {
        let mut hasher = DefaultHasher::new();
        hasher.write_u8(DOMAIN_ROLE);
        table.hash_into(&mut hasher);
        role.hash(&mut hasher);
        Self(hasher.finish())
    }
}

/// Why no read of a table can be cached, whoever sends it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TableRefusal {
    PrimaryKeyMissing,
    /// A view, materialized view, foreign table or other non-table relation.
    NotATable,
    InheritanceParent,
    PartitionIdentity,
}

impl TableRefusal {
    /// The refusal `error` stands for, when it is one a schema change on
    /// origin is what reverses. Anything else is asked again at each read.
    pub(crate) fn of(error: &CacheError) -> Option<Self> {
        if matches!(error, CacheError::PrimaryKeyMissing { .. }) {
            Some(Self::PrimaryKeyMissing)
        } else if matches!(error, CacheError::RelationNotTable { .. }) {
            Some(Self::NotATable)
        } else if matches!(error, CacheError::InheritanceParent { .. }) {
            Some(Self::InheritanceParent)
        } else if matches!(error, CacheError::PartitionIdentity { .. }) {
            Some(Self::PartitionIdentity)
        } else {
            None
        }
    }
}

/// Why one role's reads of a secured table cannot be cached.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RlsRefusal {
    /// pgcache's own role is subject to the policies.
    RoleCannotBypass,
    /// A policy that applies to the role could not be parsed for inlining.
    Uninlinable,
    /// No permissive policy applies to the role.
    DefaultDeny,
}

impl RlsRefusal {
    /// The counter the writer counts the same refusal under.
    fn counter(self) -> &'static Counter {
        let query = &crate::metrics::handles().query;
        match self {
            Self::RoleCannotBypass | Self::Uninlinable => &query.rls_skipped,
            Self::DefaultDeny => &query.rls_forward_default_deny,
        }
    }
}

/// A remembered reason a read forwards.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Refusal {
    Table(TableRefusal),
    Rls(RlsRefusal),
}

impl Refusal {
    /// Count one read forwarded for this refusal, as the writer counted the
    /// read that recorded it.
    pub(crate) fn forward_count(self) {
        match self {
            Self::Table(_) => {}
            Self::Rls(refusal) => refusal.counter().increment(1),
        }
    }
}

/// The refusal store: written by the writer where it refuses, read by
/// dispatch on an alias miss. Its keys name relations that exist on origin
/// (a name that resolves to nothing is never recorded), so it grows with
/// origin's refused relations times the search_paths and roles clients send.
/// Nothing caps it (PGC-667).
#[derive(Debug, Default)]
pub struct ReadRefusals {
    tables: DashMap<RefusalKey, TableRefusal, BuildIdHasher<RefusalKey>>,
    roles: DashMap<RefusalKey, RlsRefusal, BuildIdHasher<RefusalKey>>,
}

impl ReadRefusals {
    pub(crate) fn table_record(&self, table: NamedTable<'_>, refusal: TableRefusal) {
        self.tables.insert(RefusalKey::table(table), refusal);
    }

    pub(crate) fn role_record(&self, table: NamedTable<'_>, role: &str, refusal: RlsRefusal) {
        self.roles.insert(RefusalKey::role(table, role), refusal);
    }

    /// The first refusal remembered for a table among `tables`, as a read on
    /// `search_path` by `role` names them. `role` is `None` for a read that
    /// names no secured relation.
    pub(crate) fn find<'a>(
        &self,
        tables: impl IntoIterator<Item = (Option<&'a str>, &'a str)>,
        search_path: &[EcoString],
        role: Option<&str>,
    ) -> Option<Refusal> {
        if self.tables.is_empty() && self.roles.is_empty() {
            return None;
        }
        tables.into_iter().find_map(|(schema, name)| {
            let table = NamedTable::new(search_path, schema, name);
            if let Some(refusal) = self.tables.get(&RefusalKey::table(table)) {
                return Some(Refusal::Table(*refusal));
            }
            let role = role?;
            self.roles
                .get(&RefusalKey::role(table, role))
                .map(|refusal| Refusal::Rls(*refusal))
        })
    }

    /// Origin ran DDL: any table may have gained what it lacked, and a name
    /// may resolve to another relation.
    pub(crate) fn schema_changed(&self) {
        self.tables.clear();
        self.roles.clear();
    }

    /// A policy, a role or pgcache's own bypass changed: which policies
    /// apply to whom is no longer what was recorded.
    pub(crate) fn policies_changed(&self) {
        self.roles.clear();
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.tables.len() + self.roles.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn path(schemas: &[&str]) -> Vec<EcoString> {
        schemas.iter().map(|s| EcoString::from(*s)).collect()
    }

    #[test]
    fn test_table_refusal_is_found_under_the_name_and_path_it_was_recorded_with() {
        let refusals = ReadRefusals::default();
        let public = path(&["public"]);
        refusals.table_record(
            NamedTable::new(&public, None, "docs"),
            TableRefusal::PrimaryKeyMissing,
        );

        let found = refusals.find([(None, "docs")], &public, None);
        assert_eq!(found, Some(Refusal::Table(TableRefusal::PrimaryKeyMissing)));
        assert_eq!(
            refusals.find([(None, "docs")], &path(&["tenant", "public"]), None),
            None,
            "a bare name may resolve elsewhere on another path"
        );
        assert_eq!(
            refusals.find([(Some("public"), "docs")], &public, None),
            None,
            "a qualified name is another question"
        );
        assert_eq!(refusals.find([(None, "other")], &public, None), None);
    }

    #[test]
    fn test_qualified_table_refusal_holds_on_every_path() {
        let refusals = ReadRefusals::default();
        refusals.table_record(
            NamedTable::new(&path(&["public"]), Some("app"), "docs"),
            TableRefusal::NotATable,
        );

        let found = refusals.find([(Some("app"), "docs")], &path(&["tenant"]), None);
        assert_eq!(found, Some(Refusal::Table(TableRefusal::NotATable)));
    }

    #[test]
    fn test_role_refusal_is_found_for_that_role_only() {
        let refusals = ReadRefusals::default();
        let public = path(&["public"]);
        refusals.role_record(
            NamedTable::new(&public, None, "docs"),
            "reader",
            RlsRefusal::Uninlinable,
        );

        let tables = [(None, "plain"), (None, "docs")];
        assert_eq!(
            refusals.find(tables, &public, Some("reader")),
            Some(Refusal::Rls(RlsRefusal::Uninlinable))
        );
        assert_eq!(refusals.find(tables, &public, Some("owner")), None);
        assert_eq!(refusals.find(tables, &public, None), None);
    }

    #[test]
    fn test_policy_change_forgets_role_refusals_and_schema_change_forgets_all() {
        let refusals = ReadRefusals::default();
        let public = path(&["public"]);
        refusals.table_record(
            NamedTable::new(&public, None, "keyless"),
            TableRefusal::PrimaryKeyMissing,
        );
        refusals.role_record(
            NamedTable::new(&public, None, "docs"),
            "reader",
            RlsRefusal::DefaultDeny,
        );

        refusals.policies_changed();
        assert_eq!(
            refusals.find([(None, "docs")], &public, Some("reader")),
            None
        );
        assert_eq!(refusals.len(), 1, "the table refusal stays");

        refusals.schema_changed();
        assert_eq!(refusals.len(), 0);
    }

    #[test]
    fn test_table_refusal_of_maps_only_schema_reversible_errors() {
        let named = |schema: &str, name: &str| (EcoString::from(schema), EcoString::from(name));
        let (schema, name) = named("public", "docs");
        assert_eq!(
            TableRefusal::of(&CacheError::PrimaryKeyMissing {
                schema: schema.clone(),
                name: name.clone(),
            }),
            Some(TableRefusal::PrimaryKeyMissing)
        );
        assert_eq!(
            TableRefusal::of(&CacheError::RelationNotTable { name: name.clone() }),
            Some(TableRefusal::NotATable)
        );
        assert_eq!(
            TableRefusal::of(&CacheError::UnknownTable {
                oid: None,
                name: None,
            }),
            None,
            "a name that resolves to nothing is asked again"
        );
        assert_eq!(
            TableRefusal::of(&CacheError::TableExcluded { schema, name }),
            None
        );
    }
}
