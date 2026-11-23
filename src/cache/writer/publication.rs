use std::collections::HashSet;

use postgres_protocol::escape;
use tokio_postgres::error::SqlState;
use tracing::{debug, warn};

use super::core::WriterCore;
#[cfg(feature = "fault-injection")]
use super::core::fault;
use crate::cache::{CacheError, CacheResult, MapIntoReport, PublicationLoss, ReportExt};
use crate::oid::Oid;
use crate::result::error_chain_format;

impl WriterCore {
    /// Increment refcounts for each relation_oid the new cached_query
    /// touches. On a 0→1 transition the stream relations are republished and
    /// `relations_dirty` set, so the next `publication_dirty_drain` syncs the
    /// origin publication. Returns `true` if the active set changed; a
    /// registration then adds the new relations inline
    /// (`publication_relations_add`), since they must be in the publication
    /// before its population snapshots origin.
    pub(super) fn active_relations_acquire(&mut self, oids: &[Oid]) -> bool {
        let mut changed = false;
        for &oid in oids {
            let count = self.relation_refcounts.entry(oid).or_insert(0);
            changed |= *count == 0;
            *count += 1;
        }
        if changed {
            self.stream_relations_publish();
            self.relations_dirty = true;
        }
        changed
    }

    /// Decrement refcounts. On a 1→0 transition the stream relations are
    /// republished and `relations_dirty` set. Removal paths don't need to
    /// sync the publication inline: the CDC processor drops the rows of a
    /// relation that left the stream relations. Returns `true` if the active
    /// set changed.
    pub(super) fn active_relations_release(&mut self, oids: &[Oid]) -> bool {
        let mut changed = false;
        for &oid in oids {
            if let Some(count) = self.relation_refcounts.get_mut(&oid) {
                *count -= 1;
                if *count == 0 {
                    self.relation_refcounts.remove(&oid);
                    changed = true;
                }
            }
        }
        if changed {
            self.stream_relations_publish();
            self.relations_dirty = true;
        }
        changed
    }

    /// Add the active relations not yet published, inline at registration.
    /// Only additions: a removal drops the relation's cache table with it,
    /// and that `DROP TABLE` on the cache DB would wait on the locks an open
    /// frame holds, with the writer loop that commits the frame stuck here
    /// (PGC-501). Removals wait for the guarded drain.
    pub(super) async fn publication_relations_add(&mut self) -> CacheResult<()> {
        let added = self.relations_unpublished();
        if added.is_empty() {
            return Ok(());
        }
        let mut outcome = self.publication_add_execute(&added).await;
        // The add names a relation someone else already published. Their
        // entries are taken out, whatever filter they carry, and the add is
        // issued again (PGC-655, PGC-672).
        if outcome
            .as_ref()
            .is_err_and(|error| error.code() == Some(&SqlState::DUPLICATE_OBJECT))
        {
            let drift = self.publication_drift_read().await?;
            self.publication_extras_drop(&drift).await?;
            outcome = self.publication_add_execute(&added).await;
        }
        if let Err(error) = outcome {
            if error.code() == Some(&SqlState::UNDEFINED_TABLE) {
                return Err(CacheError::UnknownTable {
                    oid: None,
                    name: None,
                }
                .into());
            }
            return Err(error)
                .map_into_report::<CacheError>()
                .attach_loc("adding relations to the publication");
        }
        self.publication_oids.extend(added);
        Ok(())
    }

    /// The active relations with a cache table that the publication is not
    /// known to hold.
    fn relations_unpublished(&self) -> Vec<Oid> {
        self.relation_refcounts
            .keys()
            .copied()
            .filter(|oid| {
                !self.publication_oids.contains(oid) && self.cache.tables.contains_key1(oid)
            })
            .collect()
    }

    async fn publication_add_execute(&self, added: &[Oid]) -> Result<(), tokio_postgres::Error> {
        // The statement names tables, and a name may have passed to another
        // table (dropped and recreated) since its OID was read. The check
        // runs in the statement's transaction, so a mismatch publishes
        // nothing and the registration is refused.
        let oid_list = added
            .iter()
            .map(|oid| oid.to_string())
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!(
            "ALTER PUBLICATION {publication} ADD TABLE {tables}; \
             DO $$ BEGIN \
             IF (SELECT count(*) FROM pg_publication_rel r \
                 JOIN pg_publication p ON p.oid = r.prpubid \
                 WHERE p.pubname = {publication_literal} AND r.prrelid IN ({oid_list})) <> {count} \
             THEN RAISE EXCEPTION 'pgcache: a relation was replaced before it was published' \
                 USING ERRCODE = 'undefined_table'; \
             END IF; END $$",
            publication = self.publication_name,
            tables = self.oids_to_table_list(added),
            publication_literal = escape::escape_literal(&self.publication_name),
            count = added.len(),
        );
        debug!("publication add: {sql}");
        self.db_origin.batch_execute(&sql).await
    }

    /// One audit of the publication against the state the writer maintains
    /// (PGC-672). Entries pgcache never added are taken out in place. A
    /// difference that kept changes off the stream is an error: the caller
    /// resets the cache.
    pub(super) async fn publication_poll(&self) -> CacheResult<()> {
        let drift = self.publication_drift_read().await?;
        if let Some(loss) = drift.loss {
            return Err(CacheError::PublicationAltered { loss }.into());
        }
        if drift.extra_tables.is_empty() && drift.extra_schemas.is_empty() {
            return Ok(());
        }
        warn!(
            tables = drift.extra_tables.len(),
            schemas = drift.extra_schemas.len(),
            "the publication holds entries pgcache did not add: removing them"
        );
        // Whoever added them may have taken them out again since the read;
        // the next poll audits afresh.
        if let Err(error) = self.publication_extras_drop(&drift).await {
            warn!(
                "removing outside publication entries failed: {}",
                error_chain_format(error.current_context())
            );
        }
        Ok(())
    }

    /// How origin's publication differs from `publication_oids`. Only a
    /// relation the cache still has a table for can be missed: one forgotten
    /// after a schema change waits in `publication_oids` for the drain. A
    /// relation dropped on origin leaves the publication before its drop
    /// signal arrives here, so it counts as removed only while it exists.
    async fn publication_drift_read(&self) -> CacheResult<PublicationDrift> {
        let held: Vec<Oid> = self.publication_oids.iter().copied().collect();
        let cached: Vec<Oid> = held
            .iter()
            .copied()
            .filter(|oid| self.cache.tables.contains_key1(oid))
            .collect();
        let row = self
            .db_origin
            .query_one(
                PUBLICATION_DRIFT_SQL,
                &[&self.publication_name.as_str(), &held, &cached],
            )
            .await
            .map_into_report::<CacheError>()
            .attach_loc("auditing the publication")?;
        let present: i64 = row.get("present");
        let options_default: Option<bool> = row.get("options_default");
        // The widest loss first.
        let loss = [
            (present == 0, PublicationLoss::Missing),
            (options_default != Some(true), PublicationLoss::Options),
            (row.get("removed"), PublicationLoss::TableRemoved),
            (row.get("narrowed"), PublicationLoss::TableNarrowed),
        ]
        .into_iter()
        .find_map(|(found, loss)| found.then_some(loss));
        Ok(PublicationDrift {
            extra_tables: row.get("extra_tables"),
            extra_schemas: row.get("extra_schemas"),
            loss,
        })
    }

    /// Take the entries pgcache never added out of the publication.
    async fn publication_extras_drop(&self, drift: &PublicationDrift) -> CacheResult<()> {
        let mut objects = Vec::new();
        let tables = self.origin_table_list(&drift.extra_tables).await?;
        if !tables.is_empty() {
            objects.push(format!("TABLE {tables}"));
        }
        if !drift.extra_schemas.is_empty() {
            let schemas = drift
                .extra_schemas
                .iter()
                .map(|schema| escape::escape_identifier(schema))
                .collect::<Vec<_>>()
                .join(", ");
            objects.push(format!("TABLES IN SCHEMA {schemas}"));
        }
        if objects.is_empty() {
            return Ok(());
        }
        let sql = format!(
            "ALTER PUBLICATION {} DROP {}",
            self.publication_name,
            objects.join(", ")
        );
        debug!("publication drift: {sql}");
        self.db_origin
            .batch_execute(&sql)
            .await
            .map_into_report::<CacheError>()
            .attach_loc("removing outside entries from the publication")
    }

    /// Bring the publication to the active set and drop the cache tables of
    /// everything that left it. Only the guarded drain
    /// (`publication_dirty_drain`) runs this: the drops need locks an open
    /// frame may hold.
    async fn publication_update(&mut self) -> CacheResult<()> {
        let new_oids: HashSet<Oid> = self.relation_refcounts.keys().copied().collect();

        if new_oids == self.publication_oids {
            // Already in sync. Clear the dirty flag so a deferred drain
            // doesn't redo this comparison.
            self.relations_dirty = false;
            self.forgotten_tables_drop().await;
            return Ok(());
        }

        let removed: Vec<Oid> = self
            .publication_oids
            .difference(&new_oids)
            .copied()
            .collect();

        let sql = if new_oids.is_empty() {
            let published: Vec<Oid> = self.publication_oids.iter().copied().collect();
            let table_list = self.origin_table_list(&published).await?;
            (!table_list.is_empty()).then(|| {
                format!(
                    "ALTER PUBLICATION {} DROP TABLE {}",
                    self.publication_name, table_list
                )
            })
        } else {
            let table_list = self.oids_to_table_list(&new_oids.iter().copied().collect::<Vec<_>>());
            Some(format!(
                "ALTER PUBLICATION {} SET TABLE {}",
                self.publication_name, table_list
            ))
        };

        #[cfg(feature = "fault-injection")]
        let sql = match sql {
            Some(_) if fault::publication_update_fail() => Some("SELECT 1/0".to_owned()),
            sql => sql,
        };
        if let Some(sql) = sql {
            debug!("publication update: {sql}");
            self.db_origin
                .batch_execute(&sql)
                .await
                .map_into_report::<CacheError>()
                .attach_loc("updating publication table list")?;
        }
        self.publication_oids = new_oids;

        if !removed.is_empty() {
            self.cache_tables_drop(&removed).await;
        }
        self.forgotten_tables_drop().await;
        // Publication now matches the active relations; any pending drain is
        // satisfied by this call.
        self.relations_dirty = false;
        Ok(())
    }

    /// Resolve active relations to a comma-separated `schema.table` string
    /// from the writer's catalog.
    fn oids_to_table_list(&self, oids: &[Oid]) -> String {
        oids.iter()
            .filter_map(|oid| self.cache.tables.get1(oid))
            .map(|table| table_qualified(&table.schema, &table.name))
            .collect::<Vec<_>>()
            .join(", ")
    }

    /// Resolve relations leaving the publication to their current names on
    /// origin. A forgotten relation is out of the writer's catalog, and the
    /// name it was registered under may be stale by now (`RENAME`, `SET
    /// SCHEMA`); one dropped since is already out of the publication and is
    /// left out here.
    async fn origin_table_list(&self, oids: &[Oid]) -> CacheResult<String> {
        let rows = self
            .db_origin
            .query(
                "SELECT n.nspname, c.relname FROM pg_class c \
                 JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.oid = ANY($1)",
                &[&oids],
            )
            .await
            .map_into_report::<CacheError>()
            .attach_loc("resolving the names of relations leaving the publication")?;
        Ok(rows
            .iter()
            .map(|row| table_qualified(row.get(0), row.get(1)))
            .collect::<Vec<_>>()
            .join(", "))
    }
}

/// How origin's publication differs from the one the writer maintains.
struct PublicationDrift {
    /// Tables and schemas pgcache never added: more on the stream, nothing
    /// lost.
    extra_tables: Vec<Oid>,
    extra_schemas: Vec<String>,
    loss: Option<PublicationLoss>,
}

/// `$1` the publication's name, `$2` the relations the writer holds in it,
/// `$3` those of them the cache has a table for.
const PUBLICATION_DRIFT_SQL: &str = "\
    WITH publication AS ( \
        SELECT p.oid, \
               NOT p.puballtables AND p.pubinsert AND p.pubupdate AND p.pubdelete \
               AND p.pubtruncate AND NOT p.pubviaroot \
               AND coalesce(to_jsonb(p) ->> 'pubgencols', 'n') = 'n' AS options_default \
        FROM pg_publication p WHERE p.pubname = $1) \
    SELECT \
        (SELECT count(*) FROM publication) AS present, \
        (SELECT bool_and(options_default) FROM publication) AS options_default, \
        ARRAY(SELECT r.prrelid FROM pg_publication_rel r \
              JOIN publication p ON p.oid = r.prpubid \
              WHERE r.prrelid <> ALL($2)) AS extra_tables, \
        ARRAY(SELECT n.nspname::text FROM pg_publication_namespace s \
              JOIN publication p ON p.oid = s.pnpubid \
              JOIN pg_namespace n ON n.oid = s.pnnspid) AS extra_schemas, \
        EXISTS (SELECT 1 FROM pg_class c WHERE c.oid = ANY($3) AND NOT EXISTS ( \
                    SELECT 1 FROM pg_publication_rel r \
                    JOIN publication p ON p.oid = r.prpubid \
                    WHERE r.prrelid = c.oid)) AS removed, \
        EXISTS (SELECT 1 FROM pg_publication_rel r \
                JOIN publication p ON p.oid = r.prpubid \
                WHERE r.prrelid = ANY($2) \
                  AND (r.prqual IS NOT NULL OR r.prattrs IS NOT NULL)) AS narrowed";

/// One entry of a publication table list. `ONLY`: without it the entry
/// names the table's inheritance children too, which the publication was
/// never given (a cached table has none when it is added, and one that
/// gains a child is dropped from the list after the child exists).
fn table_qualified(schema: &str, name: &str) -> String {
    format!(
        "ONLY {}.{}",
        escape::escape_identifier(schema),
        escape::escape_identifier(name)
    )
}

impl WriterCore {
    /// Drain the dirty flag: sync the origin publication (which also drops
    /// orphaned cache tables).
    pub(super) async fn publication_dirty_drain(&mut self) -> CacheResult<()> {
        if !self.relations_dirty {
            return Ok(());
        }
        // Defer while a CDC frame is open: publication_update's
        // cache_tables_drop (DROP TABLE on db_cache) would block on the
        // frame's uncommitted cache-table locks. relations_dirty stays set;
        // the drain re-runs after frame_commit at CommitMark.
        if self.frame_holds_locks() {
            return Ok(());
        }
        // The flag is cleared by the update once it succeeds, so a failed
        // one is tried again at the next drain.
        self.publication_update().await
    }
}
