//! Portal snapshots (ADR-076) number a result's rows with
//! `row_number() OVER ()` over the read as a subquery, and pages read them
//! back by that number. The rows must be numbered in the order the read
//! sorts them; PostgreSQL does not promise this, so it is checked here on
//! the reads the cache sends: source-row reads with LIMIT and OFFSET, joins,
//! grouping, index order, sorts that spill to disk, and MV reads.

use std::io::Error;

use pgtemp::{PgTempDB, PgTempDBBuilder};
use serde_json::Value;
use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, SimpleQueryMessage};

use crate::util::{pgtemp_start, test_db_connect};

mod util;

/// A read the cache could send, and how to compare its sort keys.
struct Read {
    label: &'static str,
    sql: &'static str,
    /// Column types of the read's output, for the snapshot table.
    columns: &'static [&'static str],
    /// The output columns, by position from 1, that the read sorts on.
    sort_columns: &'static [usize],
}

const READS: &[Read] = &[
    Read {
        label: "source-row read with LIMIT and OFFSET",
        sql: "SELECT id, grp, name FROM items WHERE grp >= $1 ORDER BY grp DESC, name LIMIT $2 OFFSET $3",
        columns: &["integer", "integer", "text"],
        sort_columns: &[2, 3],
    },
    Read {
        label: "sort that spills to disk",
        sql: "SELECT id, name FROM items WHERE grp >= $1 ORDER BY name LIMIT $2 OFFSET $3",
        columns: &["integer", "text"],
        sort_columns: &[2],
    },
    Read {
        label: "join",
        sql: "SELECT a.id, b.name FROM items a JOIN items b ON a.id = b.id + 1 WHERE a.grp >= $1 ORDER BY b.name DESC LIMIT $2 OFFSET $3",
        columns: &["integer", "text"],
        sort_columns: &[2],
    },
    Read {
        label: "grouping",
        sql: "SELECT id / 10, count(*) FROM items WHERE grp >= $1 GROUP BY 1 ORDER BY 2 DESC, 1 LIMIT $2 OFFSET $3",
        columns: &["integer", "bigint"],
        sort_columns: &[2, 1],
    },
    Read {
        label: "index order",
        sql: "SELECT id, name FROM items WHERE grp >= $1 ORDER BY id DESC LIMIT $2 OFFSET $3",
        columns: &["integer", "text"],
        sort_columns: &[1],
    },
    Read {
        label: "MV read",
        sql: r#"SELECT c0 AS "grp", c1 AS "name" FROM mv WHERE c0 >= $1 ORDER BY 2 DESC LIMIT $2 OFFSET $3"#,
        columns: &["integer", "text"],
        sort_columns: &[2],
    },
];

/// A database holding `items` and an MV-shaped copy of it. It stops when
/// the returned `PgTempDB` drops.
async fn database() -> Result<(PgTempDB, Client), Error> {
    let db = pgtemp_start(PgTempDBBuilder::new().with_dbname("snapshot_order")).await?;
    let client = test_db_connect(&db).await?;
    client
        .batch_execute(
            "CREATE TABLE items (id int PRIMARY KEY, grp int, name text);
             INSERT INTO items SELECT n, n % 7, md5(n::text) FROM generate_series(1, 50000) n;
             CREATE UNLOGGED TABLE mv AS SELECT grp AS c0, name AS c1 FROM items;
             ANALYZE;
             SET work_mem = '64kB';",
        )
        .await
        .map_err(Error::other)?;
    Ok((db, client))
}

/// The snapshot write for `read`: the read as a subquery, numbered.
fn snapshot_insert(read: &Read) -> String {
    format!(
        "INSERT INTO snapshot SELECT $4, row_number() OVER (), q.* FROM ({}) q",
        read.sql
    )
}

/// The node types on the path from the plan's root to its WindowAgg.
fn window_path(plan: &Value) -> Option<Vec<String>> {
    let node_type = plan.get("Node Type")?.as_str()?.to_owned();
    if node_type == "WindowAgg" {
        return Some(vec![node_type]);
    }
    let children = plan.get("Plans")?.as_array()?;
    children.iter().find_map(|child| {
        let mut path = window_path(child)?;
        path.insert(0, node_type.clone());
        Some(path)
    })
}

/// The sort-key columns of each row, rendered as text.
fn keys(
    rows: &[tokio_postgres::Row],
    columns: &[usize],
    offset: usize,
) -> Result<Vec<Vec<String>>, Error> {
    rows.iter()
        .map(|row| {
            columns
                .iter()
                .map(|column| {
                    let index = column - 1 + offset;
                    row.try_get::<_, String>(index)
                        .or_else(|_| row.try_get::<_, i32>(index).map(|v| v.to_string()))
                        .or_else(|_| row.try_get::<_, i64>(index).map(|v| v.to_string()))
                        .map_err(Error::other)
                })
                .collect()
        })
        .collect()
}

/// Every read is numbered in its own sort order: no sort sits above the
/// numbering, and the numbered rows read back by number give the sort keys
/// the read gives.
#[tokio::test]
async fn test_snapshot_rows_are_numbered_in_the_read_order() -> Result<(), Error> {
    let (_db, client) = database().await?;
    let mut failures = Vec::new();
    for (portal, read) in (1_i64..).zip(READS) {
        let column_list: Vec<String> = read
            .columns
            .iter()
            .enumerate()
            .map(|(index, column)| format!("c{} {column}", index + 1))
            .collect();
        client
            .batch_execute(&format!(
                "DROP TABLE IF EXISTS snapshot;
                 CREATE UNLOGGED TABLE snapshot (portal_id bigint, rn bigint, {});
                 CREATE INDEX ON snapshot (portal_id, rn);",
                column_list.join(", ")
            ))
            .await
            .map_err(Error::other)?;

        let params: [&(dyn ToSql + Sync); 4] = [&0_i32, &20000_i64, &1000_i64, &portal];
        let insert = snapshot_insert(read);
        // EXPLAIN's JSON comes back as text through a prepared statement run
        // by a simple query.
        client
            .batch_execute(&format!(
                "DEALLOCATE ALL; PREPARE snapshot_write(int, bigint, bigint, bigint) AS {insert}"
            ))
            .await
            .map_err(Error::other)?;
        let explain = client
            .simple_query(&format!(
                "EXPLAIN (FORMAT JSON) EXECUTE snapshot_write(0, 20000, 1000, {portal})"
            ))
            .await
            .map_err(Error::other)?;
        let text = explain
            .iter()
            .find_map(|message| match message {
                SimpleQueryMessage::Row(row) => row.get(0).map(str::to_owned),
                SimpleQueryMessage::CommandComplete(_)
                | SimpleQueryMessage::RowDescription(_)
                | _ => None,
            })
            .ok_or_else(|| Error::other("EXPLAIN returned no row"))?;
        let plan: Value = serde_json::from_str(&text).map_err(Error::other)?;
        let path = plan
            .get(0)
            .and_then(|top| top.get("Plan"))
            .and_then(window_path);
        match &path {
            Some(path) if path.iter().any(|node| node.contains("Sort")) => {
                failures.push(format!(
                    "{}: a sort above the numbering: {path:?}",
                    read.label
                ));
            }
            Some(_) => {}
            None => failures.push(format!("{}: no WindowAgg in the plan", read.label)),
        }

        client
            .execute(&insert, &params)
            .await
            .map_err(Error::other)?;
        let stored = client
            .query(
                "SELECT * FROM snapshot WHERE portal_id = $1 ORDER BY rn",
                &[&portal],
            )
            .await
            .map_err(Error::other)?;
        let direct = client
            .query(read.sql, &params[..3])
            .await
            .map_err(Error::other)?;
        if direct.is_empty() {
            failures.push(format!("{}: the read returned no rows", read.label));
        } else if stored.len() != direct.len() {
            failures.push(format!(
                "{}: {} rows stored, {} read",
                read.label,
                stored.len(),
                direct.len()
            ));
        } else if keys(&stored, read.sort_columns, 2)? != keys(&direct, read.sort_columns, 0)? {
            failures.push(format!("{}: rows numbered out of order", read.label));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}
