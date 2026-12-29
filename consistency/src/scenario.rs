//! The two schema scenarios and all the SQL that differs between them.
//!
//! - **Single-table**: one `stress_items(id, group_id, version, data)`; the
//!   version lives on the row. Single-table queries are maintained in-place and
//!   never invalidated, so each query populates exactly once — the
//!   population/CDC race only has a window at first touch.
//! - **Two-table**: `stress_groups(group_id, version)` + `stress_items(id,
//!   group_id, data)`; the oracle reads the join. Inserting an item *grows* the
//!   per-group join result, which invalidates that query, so it repopulates
//!   throughout the run — the race fires continuously, not just at first touch.
//!
//! Both keep the group-version invariant by construction: bumps only touch the
//! version (the row, or the groups row); item insert/delete/pk-update never
//! touch it, so all items of a group always share the group's version.

use anyhow::{Context, Result};
use clap::ValueEnum;
use tokio_postgres::Client;

use crate::schema::{DATA_MAX, GROUPS_TABLE, Model, PAIR_GROUP_BASE, PAYLOAD_EXPR, TABLE};

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum Variant {
    /// One table; version on the row.
    SingleTable,
    /// Groups + items; version reached through a join.
    TwoTable,
}

#[derive(Clone)]
pub struct Scenario {
    pub variant: Variant,
    pub model: Model,
}

impl Scenario {
    pub fn new(variant: Variant, groups: i32, pairs: i32) -> Self {
        Self {
            variant,
            model: Model::new(groups, pairs),
        }
    }

    /// Create the schema and seed every normal and paired group with
    /// `rows_per_group` items at version 0. Run against origin directly.
    pub async fn provision(&self, client: &Client, rows_per_group: i32) -> Result<()> {
        let plan = SeedPlan {
            groups: self.model.groups,
            last_pair: PAIR_GROUP_BASE + 2 * self.model.pairs.len() as i32 - 1,
            rows_per_group,
        };
        match self.variant {
            Variant::SingleTable => single_table_provision(client, &plan).await,
            Variant::TwoTable => two_table_provision(client, &plan).await,
        }
    }

    fn read_shape(&self) -> ReadShape {
        match self.variant {
            Variant::SingleTable => ReadShape {
                item: "",
                version: "version",
                from: TABLE.to_string(),
            },
            Variant::TwoTable => ReadShape {
                item: "i.",
                version: "g.version",
                from: format!("{TABLE} i JOIN {GROUPS_TABLE} g ON i.group_id = g.group_id"),
            },
        }
    }

    /// `WHERE group_id = $1` → `(id, group_id, version, data, payload_len)`.
    ///
    /// `length(payload)` rides along so the equality checks catch TOAST
    /// corruption (PGC-264): seeded payloads are out-of-line and never written
    /// by the mix, so every row UPDATE elides them as unchanged-toast — a hole
    /// applied as NULL would surface here as a length mismatch vs origin.
    pub fn per_group_select(&self) -> String {
        let shape = self.read_shape();
        shape.item_rows_select(&format!("WHERE {}group_id = $1", shape.item))
    }

    /// `WHERE group_id = ANY($1)` → `(group_id, version)`, one atomic snapshot.
    pub fn pair_select(&self) -> String {
        let shape = self.read_shape();
        shape.group_versions_select(&format!("WHERE {}group_id = ANY($1)", shape.item))
    }

    /// Predicated probe over the lower-half `data` range → `(group_id, version)`.
    pub fn cross_group_select(&self, data_hi: i32) -> String {
        let shape = self.read_shape();
        shape.group_versions_select(&format!("WHERE {}data BETWEEN 0 AND {data_hi}", shape.item))
    }

    /// Whole-table read ordered by item id → `(id, group_id, version, data,
    /// payload_len)`. See `per_group_select` for the payload-length rationale.
    pub fn full_table_select(&self) -> String {
        let shape = self.read_shape();
        shape.item_rows_select(&format!("ORDER BY {}id", shape.item))
    }

    /// Version bump, `$1 = group_id[]` (one group, or N for a fat frame). One
    /// statement / one transaction regardless of N, so it stays atomic per
    /// group and the invariant holds.
    pub fn version_bump(&self) -> String {
        match self.variant {
            Variant::SingleTable => {
                format!("UPDATE {TABLE} SET version = version + 1 WHERE group_id = ANY($1)")
            }
            Variant::TwoTable => {
                format!("UPDATE {GROUPS_TABLE} SET version = version + 1 WHERE group_id = ANY($1)")
            }
        }
    }

    /// [`Self::version_bump`] returning `(group_id, version)` per bumped
    /// group-row, for the in-transaction own-write check.
    pub fn version_bump_returning(&self) -> String {
        format!("{} RETURNING group_id, version", self.version_bump())
    }

    /// Delete one item from a group, `$1 = group_id`.
    pub fn item_delete(&self) -> String {
        format!(
            "DELETE FROM {TABLE} WHERE id IN \
             (SELECT id FROM {TABLE} WHERE group_id = $1 LIMIT 1)"
        )
    }

    /// Reassign one item's PK, `$1 = group_id`.
    pub fn pk_update(&self) -> String {
        format!(
            "UPDATE {TABLE} SET id = nextval('stress_pk') WHERE id IN \
             (SELECT id FROM {TABLE} WHERE group_id = $1 LIMIT 1)"
        )
    }

    /// Insert. Single-table: a whole new group at version 0 (`$1 = data`).
    /// Two-table: a new item in an existing group (`$1 = group_id, $2 = data`),
    /// which grows — and thus invalidates — that group's join query.
    pub fn item_insert(&self) -> String {
        match self.variant {
            Variant::SingleTable => format!(
                "INSERT INTO {TABLE} (group_id, version, data) \
                 VALUES (nextval('stress_group'), 0, $1)"
            ),
            Variant::TwoTable => {
                format!("INSERT INTO {TABLE} (group_id, data) VALUES ($1, $2)")
            }
        }
    }

    /// One transaction bumping both groups of a pair.
    pub fn cross_group_txn(&self, a: i32, b: i32) -> String {
        let table = match self.variant {
            Variant::SingleTable => TABLE,
            Variant::TwoTable => GROUPS_TABLE,
        };
        format!(
            "BEGIN;
             UPDATE {table} SET version = version + 1 WHERE group_id = {a};
             UPDATE {table} SET version = version + 1 WHERE group_id = {b};
             COMMIT;"
        )
    }
}

/// The pieces of a read that differ between the variants.
struct ReadShape {
    /// Qualifier of an item column: empty, or the items alias in the join.
    item: &'static str,
    version: &'static str,
    from: String,
}

impl ReadShape {
    /// `(id, group_id, version, data, payload_len)` rows; `tail` is the
    /// WHERE or ORDER BY clause.
    fn item_rows_select(&self, tail: &str) -> String {
        let Self {
            item,
            version,
            from,
        } = self;
        format!(
            "SELECT {item}id, {item}group_id, {version}, {item}data, length({item}payload) \
             FROM {from} {tail}"
        )
    }

    /// `(group_id, version)` rows; `tail` is the WHERE clause.
    fn group_versions_select(&self, tail: &str) -> String {
        let Self {
            item,
            version,
            from,
        } = self;
        format!("SELECT {item}group_id, {version} FROM {from} {tail}")
    }
}

/// Which groups to seed, and with how many items each: every normal group
/// `0..groups` and every paired group `PAIR_GROUP_BASE..=last_pair`.
struct SeedPlan {
    groups: i32,
    last_pair: i32,
    rows_per_group: i32,
}

impl SeedPlan {
    /// Seed the items of every group, projecting `select_expr` into
    /// `columns`.
    async fn items_seed(&self, client: &Client, columns: &str, select_expr: &str) -> Result<()> {
        let Self {
            groups,
            last_pair,
            rows_per_group,
        } = self;
        let normal = format!(
            "INSERT INTO {TABLE} ({columns})
             SELECT {select_expr}
             FROM generate_series(0, {groups} - 1) g, generate_series(1, {rows_per_group}) r;"
        );
        client.batch_execute(&normal).await.context("seed normal")?;

        if *last_pair >= PAIR_GROUP_BASE {
            let paired = format!(
                "INSERT INTO {TABLE} ({columns})
                 SELECT {select_expr}
                 FROM generate_series({PAIR_GROUP_BASE}, {last_pair}) g,
                      generate_series(1, {rows_per_group}) r;"
            );
            client.batch_execute(&paired).await.context("seed paired")?;
        }
        Ok(())
    }
}

fn data_expr() -> String {
    format!("(random() * {DATA_MAX})::int")
}

async fn single_table_provision(client: &Client, plan: &SeedPlan) -> Result<()> {
    let ddl = format!(
        "DROP TABLE IF EXISTS {TABLE};
         DROP SEQUENCE IF EXISTS stress_pk;
         DROP SEQUENCE IF EXISTS stress_group;
         CREATE SEQUENCE stress_pk;
         CREATE SEQUENCE stress_group START 2000000;
         CREATE TABLE {TABLE} (
             id       int PRIMARY KEY DEFAULT nextval('stress_pk'),
             group_id int NOT NULL,
             version  int NOT NULL,
             data     int NOT NULL,
             payload  text
         );
         ALTER TABLE {TABLE} ALTER COLUMN payload SET STORAGE EXTERNAL;"
    );
    client
        .batch_execute(&ddl)
        .await
        .context("provision single")?;
    let select_expr = format!("g, 0, {}, {PAYLOAD_EXPR}", data_expr());
    plan.items_seed(client, "group_id, version, data, payload", &select_expr)
        .await
}

async fn two_table_provision(client: &Client, plan: &SeedPlan) -> Result<()> {
    let ddl = format!(
        "DROP TABLE IF EXISTS {TABLE};
         DROP TABLE IF EXISTS {GROUPS_TABLE};
         DROP SEQUENCE IF EXISTS stress_pk;
         CREATE SEQUENCE stress_pk;
         CREATE TABLE {GROUPS_TABLE} (
             group_id int PRIMARY KEY,
             version  int NOT NULL
         );
         CREATE TABLE {TABLE} (
             id       int PRIMARY KEY DEFAULT nextval('stress_pk'),
             group_id int NOT NULL REFERENCES {GROUPS_TABLE}(group_id),
             data     int NOT NULL,
             payload  text
         );
         ALTER TABLE {TABLE} ALTER COLUMN payload SET STORAGE EXTERNAL;"
    );
    client.batch_execute(&ddl).await.context("provision two")?;
    // Groups first (FK target), then items.
    let seed_groups = format!(
        "INSERT INTO {GROUPS_TABLE} (group_id, version)
         SELECT g, 0 FROM generate_series(0, {} - 1) g;
         INSERT INTO {GROUPS_TABLE} (group_id, version)
         SELECT g, 0 FROM generate_series({PAIR_GROUP_BASE}, {}) g;",
        plan.groups, plan.last_pair
    );
    client
        .batch_execute(&seed_groups)
        .await
        .context("seed groups")?;
    let select_expr = format!("g, {}, {PAYLOAD_EXPR}", data_expr());
    plan.items_seed(client, "group_id, data, payload", &select_expr)
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn selects(variant: Variant) -> [String; 4] {
        let scenario = Scenario::new(variant, 4, 1);
        [
            scenario.per_group_select(),
            scenario.pair_select(),
            scenario.cross_group_select(500_000),
            scenario.full_table_select(),
        ]
    }

    #[test]
    fn test_single_table_selects_read_the_items_table() {
        assert_eq!(
            selects(Variant::SingleTable),
            [
                "SELECT id, group_id, version, data, length(payload) \
                 FROM stress_items WHERE group_id = $1",
                "SELECT group_id, version FROM stress_items WHERE group_id = ANY($1)",
                "SELECT group_id, version FROM stress_items WHERE data BETWEEN 0 AND 500000",
                "SELECT id, group_id, version, data, length(payload) \
                 FROM stress_items ORDER BY id",
            ]
        );
    }

    #[test]
    fn test_two_table_selects_read_the_version_through_the_join() {
        let join = "FROM stress_items i JOIN stress_groups g ON i.group_id = g.group_id";
        assert_eq!(
            selects(Variant::TwoTable),
            [
                format!(
                    "SELECT i.id, i.group_id, g.version, i.data, length(i.payload) {join} \
                     WHERE i.group_id = $1"
                ),
                format!("SELECT i.group_id, g.version {join} WHERE i.group_id = ANY($1)"),
                format!("SELECT i.group_id, g.version {join} WHERE i.data BETWEEN 0 AND 500000"),
                format!(
                    "SELECT i.id, i.group_id, g.version, i.data, length(i.payload) {join} \
                     ORDER BY i.id"
                ),
            ]
        );
    }
}
