//! The event-trigger payload (`pg::event_trigger`): which origin relations a
//! DDL command altered, dropped or created as partitions. Every
//! object the trigger saw is listed; only tables matter to the cache today,
//! the rest is reported for the policy, grant and view consumers to come.

use ecow::EcoString;
use serde::Deserialize;
use tracing::trace;

use crate::cache::messages::{PartitionCreated, SchemaChange};
use crate::oid::{FunctionOid, Oid};

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
enum Payload {
    Ddl {
        objects: Vec<DdlObject>,
    },
    Drop {
        objects: Vec<DroppedObject>,
    },
    /// From pgcache 0.9's per-partition truncate trigger, left on origin until
    /// an administrator removes it. The stream reports the truncate itself.
    Truncate {},
}

#[derive(Deserialize)]
struct DdlObject {
    tag: String,
    #[serde(rename = "type")]
    object_type: String,
    oid: Option<u32>,
    /// `pg_identify_object().identity`: for a policy, `<name> on <schema>.<table>`.
    #[serde(default)]
    identity: Option<String>,
    /// The direct parent when the object is a partition (`pg_inherits`, still
    /// visible at `ddl_command_end`).
    #[serde(default)]
    parent: Option<u32>,
}

#[derive(Deserialize)]
struct DroppedObject {
    #[serde(rename = "type")]
    object_type: String,
    oid: Option<u32>,
    #[serde(default)]
    identity: Option<String>,
}

/// A row-level security policy: created, altered or dropped (PGC-113).
const POLICY: &str = "policy";

/// The `(schema, table)` a policy's identity names: `<policy> on
/// <schema>.<table>`, each part possibly quoted. `None` for anything else.
fn policy_table_parse(identity: &str) -> Option<(EcoString, EcoString)> {
    let table = unquoted_on_split(identity)?;
    let (schema, name) = qualified_name_split(table)?;
    Some((identifier_unquote(schema), identifier_unquote(name)))
}

/// What follows the first ` on ` outside double quotes: the policy name
/// before it and the table after it may both contain the words when quoted.
fn unquoted_on_split(identity: &str) -> Option<&str> {
    let mut quoted = false;
    for (index, ch) in identity.char_indices() {
        if ch == '"' {
            quoted = !quoted;
        } else if !quoted
            && identity
                .get(index..)
                .is_some_and(|rest| rest.starts_with(" on "))
        {
            return identity.get(index + " on ".len()..);
        }
    }
    None
}

/// `schema.name` with either part possibly double-quoted (quotes doubled
/// inside): the split at the dot outside quotes.
fn qualified_name_split(text: &str) -> Option<(&str, &str)> {
    let mut quoted = false;
    for (index, ch) in text.char_indices() {
        match ch {
            '"' => quoted = !quoted,
            '.' if !quoted => {
                let (schema, rest) = text.split_at(index);
                return Some((schema, rest.strip_prefix('.').unwrap_or(rest)));
            }
            _ => {}
        }
    }
    None
}

fn identifier_unquote(text: &str) -> EcoString {
    match text
        .strip_prefix('"')
        .and_then(|rest| rest.strip_suffix('"'))
    {
        Some(inner) => EcoString::from(inner.replace("\"\"", "\"")),
        None => EcoString::from(text),
    }
}

/// `pg_event_trigger_ddl_commands().object_type` for plain and partitioned
/// tables alike; an `ALTER TABLE` on a partitioned parent reports the
/// parent.
const TABLE: &str = "table";
/// A foreign table can be a partition too.
const FOREIGN_TABLE: &str = "foreign table";
/// Any command on a view (create, replace, alter, rename) or its drop: the
/// write-alias lists are reloaded rather than tracked per view.
const VIEW: &str = "view";

/// The one command tag that changes an existing table: every subcommand
/// (columns, ATTACH/DETACH PARTITION, RLS flags, OWNER, RENAME) reports it.
/// `CREATE TABLE` also lists a `table` object, but a table with no pre-state
/// has nothing cached to evict, and its message routinely arrives after a
/// query has already registered on the new table.
const ALTER_TABLE: &str = "ALTER TABLE";
const CREATE_TABLE: &str = "CREATE TABLE";
const CREATE_FOREIGN_TABLE: &str = "CREATE FOREIGN TABLE";

fn is_table(object_type: &str) -> bool {
    object_type == TABLE || object_type == FOREIGN_TABLE
}

/// `pg_identify_object` types that are `pg_proc` rows.
fn is_function(object_type: &str) -> bool {
    matches!(object_type, "function" | "procedure" | "aggregate")
}

const SCHEMA: &str = "schema";

/// A command that can move or rename functions without listing them.
/// `CREATE EXTENSION` and the extension's drop list every function they
/// create or remove; `ALTER EXTENSION ... SET SCHEMA` and `ALTER SCHEMA ...
/// RENAME` report the container only.
fn relocates_functions(tag: &str, object_type: &str) -> bool {
    matches!(
        (tag, object_type),
        ("ALTER EXTENSION", "extension") | ("ALTER SCHEMA", SCHEMA)
    )
}

/// Decode a `pgcache` logical message into the relation OIDs it affects.
pub(super) fn schema_change_parse(content: &[u8]) -> Result<SchemaChange, serde_json::Error> {
    let mut change = SchemaChange::default();
    match serde_json::from_slice::<Payload>(content)? {
        Payload::Ddl { objects } => {
            change.privileges_changed = true;
            for object in &objects {
                change.ddl_object_record(object);
            }
        }
        Payload::Drop { objects } => {
            change.privileges_changed = true;
            for object in &objects {
                change.dropped_object_record(object);
            }
        }
        Payload::Truncate {} => {}
    }
    Ok(change)
}

impl SchemaChange {
    /// Record what a DDL command did to one object.
    fn ddl_object_record(&mut self, object: &DdlObject) {
        let tag = object.tag.as_str();
        let object_type = object.object_type.as_str();
        if object_type == VIEW {
            self.views_changed = true;
        } else if object_type == POLICY {
            self.ddl_policy_record(object);
        } else if is_function(object_type) {
            self.ddl_function_record(object);
        } else if relocates_functions(tag, object_type) {
            self.functions_relocated = true;
            let schema = object.oid.filter(|_| object_type == SCHEMA);
            self.schemas_altered.extend(schema.map(Oid::from_raw));
        } else {
            self.ddl_table_record(object);
        }
    }

    fn ddl_policy_record(&mut self, object: &DdlObject) {
        match object.identity.as_deref().and_then(policy_table_parse) {
            Some(table) => self.policies_changed.push(table),
            None => trace!(
                tag = object.tag.as_str(),
                "policy object without a table identity"
            ),
        }
    }

    fn ddl_function_record(&mut self, object: &DdlObject) {
        match object.oid {
            Some(oid) => self.functions_changed.push(FunctionOid::from_raw(oid)),
            None => trace!(tag = object.tag.as_str(), "function object without an oid"),
        }
    }

    /// Record an altered table, or a partition created under a parent.
    fn ddl_table_record(&mut self, object: &DdlObject) {
        let tag = object.tag.as_str();
        let object_type = object.object_type.as_str();
        match (tag, object.oid, object.parent) {
            (ALTER_TABLE, Some(oid), _) if is_table(object_type) => {
                self.altered_tables.push(Oid::from_raw(oid));
            }
            (CREATE_TABLE | CREATE_FOREIGN_TABLE, Some(oid), Some(parent))
                if is_table(object_type) =>
            {
                self.partitions_created.push(PartitionCreated {
                    partition: Oid::from_raw(oid),
                    parent: Oid::from_raw(parent),
                });
            }
            _ => trace!(tag, object_type, "schema change on an untracked object"),
        }
    }

    /// Record one object a command dropped.
    fn dropped_object_record(&mut self, object: &DroppedObject) {
        let object_type = object.object_type.as_str();
        if object_type == VIEW {
            self.views_changed = true;
        } else if object_type == POLICY {
            let table = object.identity.as_deref().and_then(policy_table_parse);
            self.policies_changed.extend(table);
        } else if is_table(object_type) {
            self.dropped_tables.extend(object.oid.map(Oid::from_raw));
        } else if is_function(object_type) {
            self.functions_changed
                .extend(object.oid.map(FunctionOid::from_raw));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_schema_change_parse_collects_altered_tables() {
        let payload = br#"{"kind":"ddl","objects":[
            {"tag":"ALTER TABLE","type":"table","oid":16384,"identity":"public.plain","parent":null},
            {"tag":"CREATE TABLE","type":"table","oid":16500,"identity":"public.fresh","parent":null},
            {"tag":"CREATE POLICY","type":"policy","oid":16400,"identity":"pol on public.plain","parent":null},
            {"tag":"GRANT","type":"TABLE","oid":null,"identity":null,"parent":null}]}"#;
        let change = schema_change_parse(payload).expect("parse ddl payload");
        assert_eq!(change.altered_tables, vec![Oid::from_raw(16384)]);
        assert!(change.dropped_tables.is_empty());
        assert!(change.partitions_created.is_empty());
    }

    #[test]
    fn test_schema_change_parse_collects_created_partitions_with_parent() {
        let payload = br#"{"kind":"ddl","objects":[
            {"tag":"CREATE TABLE","type":"table","oid":16500,"identity":"public.events_p2","parent":16384},
            {"tag":"CREATE FOREIGN TABLE","type":"foreign table","oid":16510,"identity":"public.events_p3","parent":16384}]}"#;
        let change = schema_change_parse(payload).expect("parse ddl payload");
        assert!(change.altered_tables.is_empty());
        assert_eq!(
            change.partitions_created,
            vec![
                PartitionCreated {
                    partition: Oid::from_raw(16500),
                    parent: Oid::from_raw(16384)
                },
                PartitionCreated {
                    partition: Oid::from_raw(16510),
                    parent: Oid::from_raw(16384)
                }
            ]
        );
    }

    #[test]
    fn test_schema_change_parse_collects_dropped_tables_only() {
        let payload = br#"{"kind":"drop","objects":[
            {"type":"table","oid":16384,"identity":"public.plain","original":true},
            {"type":"type","oid":16386,"identity":"public.plain","original":false},
            {"type":"index","oid":16390,"identity":"public.plain_pkey","original":false},
            {"type":"trigger","oid":16391,"identity":"audit on public.child","original":false},
            {"type":"table","oid":16500,"identity":"public.child","original":false}]}"#;
        let change = schema_change_parse(payload).expect("parse drop payload");
        assert!(change.altered_tables.is_empty());
        assert_eq!(
            change.dropped_tables,
            vec![Oid::from_raw(16384), Oid::from_raw(16500)]
        );
    }

    /// Any command on a view, and a view's drop, flag the alias reload; the
    /// view's dependent objects in the drop payload do not.
    #[test]
    fn test_schema_change_parse_flags_view_changes() {
        let created = br#"{"kind":"ddl","objects":[
            {"tag":"CREATE VIEW","type":"view","oid":16400,"identity":"public.v","parent":null}]}"#;
        let change = schema_change_parse(created).expect("parse ddl payload");
        assert!(change.views_changed);
        assert!(change.altered_tables.is_empty());
        assert!(!change.is_empty());

        let dropped = br#"{"kind":"drop","objects":[
            {"type":"view","oid":16400,"identity":"public.v","original":true},
            {"type":"type","oid":16402,"identity":"public.v","original":false},
            {"type":"rule","oid":16403,"identity":"\"_RETURN\" on public.v","original":false}]}"#;
        let change = schema_change_parse(dropped).expect("parse drop payload");
        assert!(change.views_changed);
        assert!(change.dropped_tables.is_empty());

        let grant = br#"{"kind":"ddl","objects":[
            {"tag":"GRANT","type":"TABLE","oid":null,"identity":null,"parent":null}]}"#;
        let change = schema_change_parse(grant).expect("parse");
        assert!(!change.views_changed);
        assert!(
            change.privileges_changed,
            "a GRANT reaches the writer to flush verdicts"
        );
        assert!(!change.is_empty());
    }

    #[test]
    fn test_schema_change_parse_ignores_a_legacy_partition_truncate() {
        let payload = br#"{"kind":"truncate","objects":[{"oid":16500,"identity":"events_p2"}]}"#;
        let change = schema_change_parse(payload).expect("parse legacy truncate payload");
        assert!(change.is_empty());
    }

    #[test]
    fn test_schema_change_parse_rejects_unknown_kind() {
        assert!(schema_change_parse(br#"{"kind":"rename","objects":[]}"#).is_err());
        assert!(schema_change_parse(b"not json").is_err());
    }
}

#[cfg(test)]
mod policy_tests {
    use super::*;

    /// A policy object names its table in its identity, quoted parts
    /// included; the table's queries are evicted and its policies reloaded.
    #[test]
    fn test_schema_change_parse_collects_policy_tables_from_identities() {
        let payload = br#"{"kind":"ddl","objects":[
            {"tag":"CREATE POLICY","type":"policy","oid":16400,"identity":"tenant_policy on public.docs","parent":null},
            {"tag":"ALTER POLICY","type":"policy","oid":16401,"identity":"\"my pol\" on \"My Schema\".\"T.x\"","parent":null}]}"#;
        let change = schema_change_parse(payload).expect("parse ddl payload");
        assert_eq!(
            change.policies_changed,
            vec![
                ("public".into(), "docs".into()),
                ("My Schema".into(), "T.x".into()),
            ]
        );
        assert!(change.altered_tables.is_empty());
        assert!(!change.is_empty());

        let dropped = br#"{"kind":"drop","objects":[
            {"type":"policy","oid":16400,"identity":"tenant_policy on public.docs","original":true}]}"#;
        let change = schema_change_parse(dropped).expect("parse drop payload");
        assert_eq!(
            change.policies_changed,
            vec![("public".into(), "docs".into())]
        );
        assert!(change.dropped_tables.is_empty());
    }

    /// A function created, replaced, altered or dropped is reported by oid;
    /// procedures and aggregates are `pg_proc` rows too.
    #[test]
    fn test_schema_change_parse_collects_functions() {
        let payload = br#"{"kind":"ddl","objects":[
            {"tag":"CREATE FUNCTION","type":"function","oid":16400,"identity":"public.double_it(integer)","parent":null},
            {"tag":"ALTER FUNCTION","type":"procedure","oid":16401,"identity":"public.p()","parent":null},
            {"tag":"CREATE AGGREGATE","type":"aggregate","oid":16402,"identity":"public.agg(integer)","parent":null}]}"#;
        let change = schema_change_parse(payload).expect("parse ddl payload");
        assert_eq!(
            change.functions_changed,
            vec![
                FunctionOid::from_raw(16400),
                FunctionOid::from_raw(16401),
                FunctionOid::from_raw(16402)
            ]
        );
        assert!(change.altered_tables.is_empty());
        assert!(!change.is_empty());

        let dropped = br#"{"kind":"drop","objects":[
            {"type":"function","oid":16400,"identity":"public.double_it(integer)","original":true}]}"#;
        let change = schema_change_parse(dropped).expect("parse drop payload");
        assert_eq!(change.functions_changed, vec![FunctionOid::from_raw(16400)]);
        assert!(change.dropped_tables.is_empty());
    }

    /// `CREATE EXTENSION` reports every command its script ran, the
    /// functions among them, so they are collected like any other; the
    /// extension object itself adds nothing.
    #[test]
    fn test_schema_change_parse_collects_an_extensions_functions() {
        let payload = br#"{"kind":"ddl","objects":[
            {"tag":"CREATE FUNCTION","type":"function","oid":16500,"identity":"public.similarity(text,text)","parent":null},
            {"tag":"CREATE OPERATOR","type":"operator","oid":16501,"identity":"public.%(text,text)","parent":null},
            {"tag":"CREATE EXTENSION","type":"extension","oid":16502,"identity":"pg_trgm","parent":null}]}"#;
        let change = schema_change_parse(payload).expect("parse ddl payload");
        assert_eq!(change.functions_changed, vec![FunctionOid::from_raw(16500)]);
        assert!(!change.functions_relocated);
    }

    /// Moving an extension or renaming a schema reports the container only,
    /// so the catalog is marked for a reload.
    #[test]
    fn test_schema_change_parse_marks_relocated_functions() {
        for payload in [
            br#"{"kind":"ddl","objects":[
            {"tag":"ALTER EXTENSION","type":"extension","oid":16502,"identity":"pg_trgm","parent":null}]}"# as &[u8],
            br#"{"kind":"ddl","objects":[
            {"tag":"ALTER SCHEMA","type":"schema","oid":16600,"identity":"app2","parent":null}]}"#,
        ] {
            let change = schema_change_parse(payload).expect("parse ddl payload");
            assert!(change.functions_relocated);
            assert!(change.functions_changed.is_empty());
            assert!(!change.is_empty());
        }
        let created = br#"{"kind":"ddl","objects":[
            {"tag":"CREATE SCHEMA","type":"schema","oid":16600,"identity":"app","parent":null}]}"#;
        let change = schema_change_parse(created).expect("parse ddl payload");
        assert!(!change.functions_relocated, "a new schema holds nothing");
        assert!(change.schemas_altered.is_empty());
    }

    /// `ALTER SCHEMA` names the schema by oid: its tables are found on
    /// origin, since the payload lists none. An extension's alter moves no
    /// table.
    #[test]
    fn test_schema_change_parse_names_an_altered_schema() {
        let altered = br#"{"kind":"ddl","objects":[
            {"tag":"ALTER SCHEMA","type":"schema","oid":16600,"identity":"app2","parent":null}]}"#;
        let change = schema_change_parse(altered).expect("parse ddl payload");
        assert_eq!(change.schemas_altered, vec![Oid::from_raw(16600)]);
        let extension = br#"{"kind":"ddl","objects":[
            {"tag":"ALTER EXTENSION","type":"extension","oid":16502,"identity":"pg_trgm","parent":null}]}"#;
        let change = schema_change_parse(extension).expect("parse ddl payload");
        assert!(change.schemas_altered.is_empty());
    }

    #[test]
    fn test_policy_table_parse_splits_at_the_first_unquoted_on() {
        assert_eq!(
            policy_table_parse(r#"p on public."docs on hold""#),
            Some(("public".into(), "docs on hold".into()))
        );
        assert_eq!(
            policy_table_parse(r#""hold on" on "s on s".t"#),
            Some(("s on s".into(), "t".into()))
        );
    }

    #[test]
    fn test_policy_table_parse_rejects_identities_without_a_table() {
        assert_eq!(policy_table_parse("tenant_policy"), None);
        assert_eq!(policy_table_parse("p on docs"), None, "no schema");
        assert_eq!(
            policy_table_parse("p on s.t.u"),
            Some(("s".into(), "t.u".into())),
            "the first unquoted dot splits"
        );
    }
}
