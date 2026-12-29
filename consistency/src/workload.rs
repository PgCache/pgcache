//! The load generator: concurrent writer and reader tasks driven through the
//! proxy. The SQL for each op comes from the active [`Scenario`], so the same
//! tasks drive both variants. Every op preserves the group-version invariant at
//! origin by construction (see `scenario` / `schema` for the rationale).

use anyhow::{Result, bail};
use clap::ValueEnum;
use rand::Rng;
use rand::SeedableRng;
use rand::rngs::StdRng;
use tokio::time::{Duration, Instant};
use tokio_postgres::error::SqlState;
use tokio_postgres::{Client, Statement};

use crate::db;
use crate::invariants::{Violation, intra_snapshot_reduce};
use crate::scenario::{Scenario, Variant};
use crate::schema::DATA_MAX;
use crate::snapshot::PROBE_DATA_HI;

/// Isolation level of the explicit transaction blocks `--txn-reads` opens.
/// REPEATABLE READ stands in for every strict level: pgcache forwards all
/// in-block reads at any level other than READ COMMITTED through one path, and
/// SERIALIZABLE would only add PostgreSQL's SSI aborts to the contended mix.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum TxnIsolation {
    ReadCommitted,
    RepeatableRead,
}

impl TxnIsolation {
    pub fn begin_sql(self) -> &'static str {
        match self {
            Self::ReadCommitted => "BEGIN",
            Self::RepeatableRead => "BEGIN ISOLATION LEVEL REPEATABLE READ",
        }
    }
}

/// The in-transaction mix (PGC-387): when enabled, half of the reader's reads
/// and half of the writer's bumps run inside an explicit block.
#[derive(Clone, Copy, Debug)]
pub struct TxnMix {
    pub enabled: bool,
    pub isolation: TxnIsolation,
}

impl TxnMix {
    fn roll(self, rng: &mut StdRng) -> bool {
        self.enabled && rng.random_bool(0.5)
    }
}

/// Whether an error is a serialization failure (`40001`): expected for a
/// REPEATABLE READ bump racing another writer on the same rows, so the block
/// is rolled back and the op skipped rather than failed.
fn serialization_failure(err: &anyhow::Error) -> bool {
    err.chain()
        .filter_map(|cause| cause.downcast_ref::<tokio_postgres::Error>())
        .any(|pg| pg.code() == Some(&SqlState::T_R_SERIALIZATION_FAILURE))
}

/// Every group in a served per-group result must show one version (the same
/// intra-snapshot atomicity the oracle checks, applied to an in-block read).
fn rows_uniform_check(rows: &[tokio_postgres::Row], what: &str) -> Result<()> {
    let versions: Vec<(i32, i32)> = rows.iter().map(|r| (r.get(1), r.get(2))).collect();
    if let Err(v) = intra_snapshot_reduce(&versions) {
        bail!("consistency violation ({what}): {v}");
    }
    Ok(())
}

/// Per-task tally of write ops executed.
#[derive(Debug, Default, Clone, Copy)]
pub struct OpCounts {
    pub version_bump: u64,
    pub cross_group_txn: u64,
    pub delete: u64,
    pub insert: u64,
    pub pk_update: u64,
    /// In-block bumps rolled back on a serialization failure (strict levels).
    pub serialization_failure: u64,
}

impl OpCounts {
    pub fn merge(&mut self, other: OpCounts) {
        self.version_bump += other.version_bump;
        self.cross_group_txn += other.cross_group_txn;
        self.delete += other.delete;
        self.insert += other.insert;
        self.pk_update += other.pk_update;
        self.serialization_failure += other.serialization_failure;
    }

    pub fn total(&self) -> u64 {
        self.version_bump + self.cross_group_txn + self.delete + self.insert + self.pk_update
    }
}

enum WriteOp {
    VersionBump,
    CrossGroupTxn,
    Delete,
    Insert,
    PkUpdate,
}

/// `(op, weight)` mix. Bumps dominate (they're the core invariant driver);
/// deletes are kept low so normal groups don't deplete over a long run.
const WRITE_MIX: &[(WriteOp, u32)] = &[
    (WriteOp::VersionBump, 50),
    (WriteOp::CrossGroupTxn, 15),
    (WriteOp::PkUpdate, 15),
    (WriteOp::Insert, 10),
    (WriteOp::Delete, 10),
];

fn write_op_pick(rng: &mut StdRng) -> &'static WriteOp {
    let total: u32 = WRITE_MIX.iter().map(|(_, w)| w).sum();
    let mut roll = rng.random_range(0..total);
    for (op, weight) in WRITE_MIX {
        if roll < *weight {
            return op;
        }
        roll -= *weight;
    }
    &WriteOp::VersionBump
}

/// What every load task runs with.
#[derive(Clone)]
pub struct LoadPlan {
    pub proxy_url: String,
    pub scenario: Scenario,
    pub txn: TxnMix,
    pub deadline: Instant,
    /// Pause between a writer's ops, capping the aggregate write rate.
    pub write_think_ms: u64,
    /// Groups one version bump touches in one statement (>1 = fat CDC
    /// frame).
    pub bump_groups: usize,
}

/// The statements a writer prepares once and runs for the whole load.
struct WriteStatements {
    bump: Statement,
    bump_returning: Statement,
    per_group: Statement,
    delete: Statement,
    pk_update: Statement,
    insert: Statement,
}

impl WriteStatements {
    async fn prepare(client: &Client, scenario: &Scenario) -> Result<Self> {
        Ok(Self {
            bump: client.prepare(&scenario.version_bump()).await?,
            bump_returning: client.prepare(&scenario.version_bump_returning()).await?,
            per_group: client.prepare(&scenario.per_group_select()).await?,
            delete: client.prepare(&scenario.item_delete()).await?,
            pk_update: client.prepare(&scenario.pk_update()).await?,
            insert: client.prepare(&scenario.item_insert()).await?,
        })
    }
}

/// One writer connection and the state its ops draw on.
struct Writer {
    client: Client,
    scenario: Scenario,
    txn: TxnMix,
    rng: StdRng,
    counts: OpCounts,
    statements: WriteStatements,
    /// Normal groups; paired groups are excluded from single-group ops.
    groups: i32,
    /// Groups one version bump touches, clamped to the normal-group count.
    bump_span: i32,
}

impl Writer {
    async fn connect(plan: &LoadPlan, seed: u64) -> Result<Self> {
        let client = db::connect(&plan.proxy_url).await?;
        let groups = plan.scenario.model.groups;
        let statements = WriteStatements::prepare(&client, &plan.scenario).await?;
        Ok(Self {
            client,
            scenario: plan.scenario.clone(),
            txn: plan.txn,
            rng: StdRng::seed_from_u64(seed),
            counts: OpCounts::default(),
            statements,
            groups,
            bump_span: plan.bump_groups.clamp(1, groups as usize) as i32,
        })
    }

    async fn op_run(&mut self) -> Result<()> {
        match write_op_pick(&mut self.rng) {
            WriteOp::VersionBump if self.txn.roll(&mut self.rng) => self.txn_bump().await,
            WriteOp::VersionBump => self.version_bump().await,
            WriteOp::CrossGroupTxn => self.cross_group_txn().await,
            WriteOp::Delete => self.item_delete().await,
            WriteOp::Insert => self.item_insert().await,
            WriteOp::PkUpdate => self.pk_update().await,
        }
    }

    fn group_pick(&mut self) -> i32 {
        self.rng.random_range(0..self.groups)
    }

    /// Bump one group inside a block, then read it back inside the same
    /// block: every row must show the bumped version — the block's own
    /// uncommitted write can never be hidden by a cache serve (PGC-387). A
    /// second, untouched group is read too (it may serve from cache at READ
    /// COMMITTED) and must be uniform.
    async fn txn_bump(&mut self) -> Result<()> {
        let group = self.group_pick();
        let other = self.group_pick();
        match self.txn_bump_block(group, other).await {
            Ok(()) => self.counts.version_bump += 1,
            // A strict-level block can fail at any step up to and including
            // COMMIT when it races another writer.
            Err(e) if serialization_failure(&e) => {
                db::batch_timed(&self.client, "ROLLBACK", "txn rollback").await?;
                self.counts.serialization_failure += 1;
            }
            Err(e) => {
                let _ = db::batch_timed(&self.client, "ROLLBACK", "txn rollback").await;
                return Err(e);
            }
        }
        Ok(())
    }

    /// One in-block bump: `BEGIN; bump group RETURNING; read group
    /// (own-write check); read other (uniformity); COMMIT`. Errors propagate
    /// with the block still open; the caller rolls back.
    async fn txn_bump_block(&self, group: i32, other: i32) -> Result<()> {
        let client = &self.client;
        let WriteStatements {
            bump_returning,
            per_group,
            ..
        } = &self.statements;
        db::batch_timed(client, self.txn.isolation.begin_sql(), "txn begin").await?;
        let bumped =
            db::query_timed(client, bump_returning, &[&vec![group]], "txn version bump").await?;
        let expected: i32 = bumped.first().map(|r| r.get(1)).unwrap_or(0);
        let rows = db::query_timed(client, per_group, &[&group], "txn own-write read").await?;
        if let Some(observed) = rows
            .iter()
            .map(|r| r.get::<_, i32>(2))
            .find(|v| *v != expected)
        {
            bail!(
                "consistency violation: {}",
                Violation::OwnWrite {
                    group,
                    expected,
                    observed,
                }
            );
        }
        let rows = db::query_timed(client, per_group, &[&other], "txn other-group read").await?;
        rows_uniform_check(&rows, "txn other-group read")?;
        db::batch_timed(client, "COMMIT", "txn commit").await
    }

    /// Contiguous window of `bump_span` normal groups → a frame with that
    /// many row changes on the version table.
    async fn version_bump(&mut self) -> Result<()> {
        let start = self.rng.random_range(0..=(self.groups - self.bump_span));
        let group_ids: Vec<i32> = (start..start + self.bump_span).collect();
        db::execute_timed(
            &self.client,
            &self.statements.bump,
            &[&group_ids],
            "version bump",
        )
        .await?;
        self.counts.version_bump += 1;
        Ok(())
    }

    async fn cross_group_txn(&mut self) -> Result<()> {
        let pairs = &self.scenario.model.pairs;
        let (a, b) = pairs[self.rng.random_range(0..pairs.len())];
        let sql = self.scenario.cross_group_txn(a, b);
        db::batch_timed(&self.client, &sql, "cross-group txn").await?;
        self.counts.cross_group_txn += 1;
        Ok(())
    }

    async fn item_delete(&mut self) -> Result<()> {
        let group = self.group_pick();
        db::execute_timed(&self.client, &self.statements.delete, &[&group], "delete").await?;
        self.counts.delete += 1;
        Ok(())
    }

    async fn item_insert(&mut self) -> Result<()> {
        let data = self.rng.random_range(0..DATA_MAX);
        let insert = &self.statements.insert;
        match self.scenario.variant {
            // Single-table: a brand-new group at version 0.
            Variant::SingleTable => {
                db::execute_timed(&self.client, insert, &[&data], "insert").await?;
            }
            // Two-table: a new item in an existing normal group, which
            // grows and so invalidates that group's join query.
            Variant::TwoTable => {
                let group = self.rng.random_range(0..self.groups);
                db::execute_timed(&self.client, insert, &[&group, &data], "insert").await?;
            }
        }
        self.counts.insert += 1;
        Ok(())
    }

    async fn pk_update(&mut self) -> Result<()> {
        let group = self.group_pick();
        db::execute_timed(
            &self.client,
            &self.statements.pk_update,
            &[&group],
            "pk update",
        )
        .await?;
        self.counts.pk_update += 1;
        Ok(())
    }
}

/// Drive writes through the proxy until the plan's deadline, pausing between
/// ops to cap the aggregate write rate.
pub async fn writer_task(plan: LoadPlan, seed: u64) -> Result<OpCounts> {
    let mut writer = Writer::connect(&plan, seed).await?;
    let think = (plan.write_think_ms > 0).then(|| Duration::from_millis(plan.write_think_ms));

    while Instant::now() < plan.deadline {
        writer.op_run().await?;
        if let Some(pause) = think {
            tokio::time::sleep(pause).await;
        }
    }

    Ok(writer.counts)
}

/// One reader connection and the two reads it issues.
struct Reader {
    client: Client,
    txn: TxnMix,
    single: Statement,
    cross: String,
}

impl Reader {
    /// Two reads inside one block: each must be internally atomic (PGC-387
    /// in-transaction serving).
    async fn txn_reads_run(&self, group: i32) -> Result<()> {
        let client = &self.client;
        db::batch_timed(client, self.txn.isolation.begin_sql(), "txn begin").await?;
        let rows =
            db::query_timed(client, &self.single, &[&group], "txn single-group read").await?;
        rows_uniform_check(&rows, "txn single-group read")?;
        let probe = db::query_timed(client, &self.cross, &[], "txn cross-group read").await?;
        let pairs: Vec<(i32, i32)> = probe.iter().map(|r| (r.get(0), r.get(1))).collect();
        if let Err(v) = intra_snapshot_reduce(&pairs) {
            bail!("consistency violation (txn cross-group read): {v}");
        }
        db::batch_timed(client, "COMMIT", "txn commit").await
    }
}

/// Drive cacheable reads through the proxy until the plan's deadline, keeping
/// queries populated and served. Returns the number of reads issued.
pub async fn reader_task(plan: LoadPlan, seed: u64) -> Result<u64> {
    let client = db::connect(&plan.proxy_url).await?;
    let mut rng = StdRng::seed_from_u64(seed);

    // Normal and paired groups both get single-group read traffic.
    let readable = plan.scenario.model.all_groups();

    let single = client.prepare(&plan.scenario.per_group_select()).await?;
    let reader = Reader {
        client,
        txn: plan.txn,
        single,
        cross: plan.scenario.cross_group_select(PROBE_DATA_HI),
    };

    let mut reads = 0u64;
    while Instant::now() < plan.deadline {
        if plan.txn.roll(&mut rng) {
            let group = readable[rng.random_range(0..readable.len())];
            reader.txn_reads_run(group).await?;
            reads += 2;
            continue;
        }
        if rng.random_range(0..100) < 70 {
            let group = readable[rng.random_range(0..readable.len())];
            db::query_timed(
                &reader.client,
                &reader.single,
                &[&group],
                "single-group read",
            )
            .await?;
        } else {
            db::query_timed(&reader.client, &reader.cross, &[], "cross-group read").await?;
        }
        reads += 1;
    }

    Ok(reads)
}
