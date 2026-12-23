//! Replaying a script against origin and against the proxy, and comparing
//! what each answers.

use std::fmt;
use std::io::Error;
use std::time::Duration;

use tokio::time::{sleep, timeout};

use crate::script::{
    Batch, Message, Name, Parameter, Portal, SLOTS, Script, SessionSql, SimpleQuery, Sql,
};
use crate::util::{
    TestContext, WireClient, WireMessage, bind_portal_message_build, close_message_build,
    describe_message_build, execute_portal_message_build, flush_message_build, parse_message_build,
    query_message_build, sync_message_build,
};

/// Rows in `items`; a script takes `SLOTS` ids nothing before it has read.
const ITEM_COUNT: i32 = 50_000;

/// How long a reply may take before the connection counts as stuck.
const REPLY_TIMEOUT: Duration = Duration::from_secs(2);

/// How long the proxy may take to send something nothing asked for, after
/// the last reply of a script.
const TRAILING_TIMEOUT: Duration = Duration::from_millis(30);

/// How long a connection is watched for replies no Flush or Sync asked for.
const SILENCE_WINDOW: Duration = Duration::from_millis(20);

/// How long origin's backend may take to come to rest after a ReadyForQuery
/// (the proxy's own probes run there too).
const ORIGIN_REST_TIMEOUT: Duration = Duration::from_secs(1);

/// The row ids a script's slots stand for in one run.
#[derive(Clone, Copy)]
struct Values {
    ids: [i32; SLOTS as usize],
}

impl Values {
    fn id(&self, slot: u8) -> i32 {
        self.ids[usize::from(slot) % self.ids.len()]
    }

    fn parameter_encode(&self, parameter: Parameter) -> (Vec<i16>, Vec<Vec<u8>>) {
        match parameter {
            Parameter::None => (Vec::new(), Vec::new()),
            Parameter::IntText(slot) => (Vec::new(), vec![self.id(slot).to_string().into_bytes()]),
            Parameter::IntBinary(slot) => (vec![1], vec![self.id(slot).to_be_bytes().to_vec()]),
            Parameter::Name(slot) => (Vec::new(), vec![self.name(slot).into_bytes()]),
            Parameter::Invalid => (Vec::new(), vec![b"x".to_vec()]),
        }
    }

    fn name(&self, slot: u8) -> String {
        format!("n{}", self.id(slot))
    }

    fn message_encode(&self, message: &Message) -> Result<Vec<u8>, Error> {
        match message {
            Message::Parse { name, sql, typed } => {
                let oids = [sql.parameter_oid()];
                let oids: &[u32] = if *typed { &oids } else { &[] };
                parse_message_build(name.as_str(), sql.text(), oids)
            }
            Message::DescribeStatement(name) => describe_message_build(b'S', name.as_str()),
            Message::DescribePortal(portal) => describe_message_build(b'P', portal.as_str()),
            Message::Bind {
                name,
                portal,
                parameter,
                result_formats,
            } => {
                let (formats, values) = self.parameter_encode(*parameter);
                let values: Vec<&[u8]> = values.iter().map(Vec::as_slice).collect();
                bind_portal_message_build(
                    portal.as_str(),
                    name.as_str(),
                    &formats,
                    &values,
                    result_formats,
                )
            }
            Message::Execute { portal, max_rows } => {
                execute_portal_message_build(portal.as_str(), *max_rows)
            }
            Message::CloseStatement(name) => close_message_build(b'S', name.as_str()),
            Message::ClosePortal(portal) => close_message_build(b'P', portal.as_str()),
            Message::Sync => sync_message_build(),
            Message::Flush => flush_message_build(),
            Message::Query(SimpleQuery::One) => query_message_build("select 1"),
            Message::Query(SimpleQuery::Begin) => query_message_build("begin"),
            Message::Query(SimpleQuery::Commit) => query_message_build("commit"),
            Message::Query(SimpleQuery::Rollback) => query_message_build("rollback"),
            Message::Query(SimpleQuery::Session(sql)) => query_message_build(&match sql {
                SessionSql::Prepare(name) => format!("prepare {} as select 1", name.as_str()),
                SessionSql::Execute(name, slot) => {
                    format!("execute {}({})", name.as_str(), self.id(*slot))
                }
                SessionSql::Deallocate(name) => format!("deallocate {}", name.as_str()),
                SessionSql::DeallocateAll => "deallocate all".to_owned(),
                SessionSql::DiscardAll => "discard all".to_owned(),
                SessionSql::Fetch => "fetch 1 from p1".to_owned(),
                SessionSql::ClosePortal => "close p1".to_owned(),
                SessionSql::CloseAll => "close all".to_owned(),
            }),
            Message::Query(SimpleQuery::Batch(batch)) => query_message_build(&match batch {
                Batch::Setting => {
                    "select set_config('bytea_output', 'hex', false); select 1".to_owned()
                }
                Batch::BeginSetting => {
                    "begin; select set_config('bytea_output', 'hex', true)".to_owned()
                }
                Batch::Block => "begin; select 1; commit".to_owned(),
                Batch::SettingBegin => {
                    "select set_config('bytea_output', 'hex', true); begin".to_owned()
                }
                Batch::SettingRollback => {
                    "select set_config('bytea_output', 'hex', false); rollback".to_owned()
                }
                Batch::Touch(slot) => format!(
                    "{}; select 1",
                    Sql::Touch.text().replace("$1", &self.id(*slot).to_string())
                ),
            }),
            Message::Query(SimpleQuery::Statement(sql, slot)) => {
                let literal = match sql {
                    Sql::IdByName => format!("'{}'", self.name(*slot)),
                    Sql::NameById
                    | Sql::QuantityById
                    | Sql::IdsFrom
                    | Sql::IdsLong
                    | Sql::Arithmetic
                    | Sql::Touch
                    | Sql::Invalid
                    | Sql::Setting
                    | Sql::Commit
                    | Sql::Begin => self.id(*slot).to_string(),
                };
                query_message_build(&sql.text().replace("$1", &literal))
            }
        }
    }
}

/// The replies to one script: one list per ReadyForQuery, in order.
struct Replay {
    groups: Vec<Vec<WireMessage>>,
    /// The connection stopped answering part way through the last group.
    stuck: bool,
    /// What origin's backend still held at a ReadyForQuery, by group.
    held: Option<(usize, String)>,
    /// Replies sent before a Flush or Sync asked for them, by the group they
    /// belong to.
    early: Option<(usize, String)>,
}

/// What a reply-producing message is answered with last, or the error that
/// ends the group's replies until its Sync.
fn reply_ends(tag: u8) -> bool {
    matches!(tag, b'1' | b'2' | b'3' | b'T' | b'n' | b'C' | b's' | b'I')
}

/// Messages origin may send at any point, which say nothing about the script.
fn asynchronous(tag: u8) -> bool {
    matches!(tag, b'S' | b'N' | b'A')
}

/// Reads a connection's replies by what the script wrote, so a script that
/// flushes without a Sync is read without waiting on a timeout.
struct Reader {
    groups: Vec<Vec<WireMessage>>,
    current: Vec<WireMessage>,
    /// Messages written since the last Flush or Sync that origin answers.
    owed: usize,
    /// The group met an error: origin answers nothing more until its Sync.
    errored: bool,
    /// The first replies sent before a Flush or Sync asked for them, by the
    /// group they belong to.
    early: Option<(usize, String)>,
}

impl Reader {
    fn new() -> Self {
        Self {
            groups: Vec::new(),
            current: Vec::new(),
            owed: 0,
            errored: false,
            early: None,
        }
    }

    /// Read what `message` makes origin send. `false` when the connection
    /// stops answering.
    async fn message_read(&mut self, client: &mut WireClient, message: &Message) -> bool {
        match message {
            Message::Sync | Message::Query(_) => {
                let answered = self.read_until(client, |tag, _| tag == b'Z').await;
                self.groups.push(std::mem::take(&mut self.current));
                self.owed = 0;
                self.errored = false;
                answered
            }
            Message::Flush => {
                let mut owed = std::mem::take(&mut self.owed);
                if self.errored || owed == 0 {
                    return true;
                }
                self.read_until(client, |tag, errored| {
                    if reply_ends(tag) {
                        owed -= 1;
                    }
                    errored || owed == 0 || tag == b'Z'
                })
                .await
            }
            Message::Parse { .. }
            | Message::DescribeStatement(_)
            | Message::DescribePortal(_)
            | Message::Bind { .. }
            | Message::Execute { .. }
            | Message::CloseStatement(_)
            | Message::ClosePortal(_) => {
                self.owed += 1;
                true
            }
        }
    }

    async fn read_until(
        &mut self,
        client: &mut WireClient,
        mut last: impl FnMut(u8, bool) -> bool,
    ) -> bool {
        loop {
            let Ok(Ok(message)) = timeout(REPLY_TIMEOUT, client.message_read()).await else {
                return false;
            };
            let tag = message.tag;
            if tag == b'E' {
                self.errored = true;
            }
            if !asynchronous(tag) {
                self.current.push(message);
            }
            if last(tag, self.errored) {
                return true;
            }
        }
    }

    /// Watch for replies while the client has asked for none. Origin sends
    /// ahead of a Flush or Sync only what an error flushes out.
    async fn silence_watch(&mut self, client: &mut WireClient) {
        let mut unasked = String::new();
        let mut error_flushed = false;
        while let Ok(Ok(message)) = timeout(SILENCE_WINDOW, client.message_read()).await {
            let tag = message.tag;
            if asynchronous(tag) {
                continue;
            }
            if !unasked.is_empty() {
                unasked.push(' ');
            }
            unasked.push(char::from(tag));
            error_flushed |= tag == b'E';
            self.errored |= tag == b'E';
            if reply_ends(tag) {
                self.owed = self.owed.saturating_sub(1);
            }
            self.current.push(message);
            if tag == b'Z' {
                self.groups.push(std::mem::take(&mut self.current));
                self.owed = 0;
                self.errored = false;
            }
        }
        if !unasked.is_empty() && !error_flushed && self.early.is_none() {
            self.early = Some((self.groups.len(), unasked));
        }
    }

    fn finish(mut self, stuck: bool) -> Replay {
        if stuck || !self.current.is_empty() {
            self.groups.push(self.current);
        }
        Replay {
            groups: self.groups,
            stuck,
            held: None,
            early: self.early,
        }
    }
}

/// A RowDescription without each field's table OID and column number: a
/// portal's description of a cached read carries the cache database's.
fn row_description_normalize(body: &[u8]) -> Option<Vec<u8>> {
    let count = u16::from_be_bytes(body.get(..2)?.try_into().ok()?);
    let mut out = body.get(..2)?.to_vec();
    let mut rest = body.get(2..)?;
    for _ in 0..count {
        let name_len = rest.iter().position(|byte| *byte == 0)? + 1;
        out.extend_from_slice(rest.get(..name_len)?);
        out.extend_from_slice(&[0; 6]);
        out.extend_from_slice(rest.get(name_len + 6..name_len + 18)?);
        rest = rest.get(name_len + 18..)?;
    }
    Some(out)
}

/// An ErrorResponse reduced to its SQLSTATE and message: where in the
/// server's source it was raised is not the client's concern.
fn error_normalize(body: &[u8]) -> Vec<u8> {
    body.split(|byte| *byte == 0)
        .filter(|field| matches!(field.first(), Some(b'C' | b'M')))
        .flat_map(|field| field.iter().copied().chain(std::iter::once(0)))
        .collect()
}

fn message_normalize(message: &WireMessage) -> WireMessage {
    let body = match message.tag {
        b'T' => row_description_normalize(&message.body).unwrap_or_else(|| message.body.clone()),
        b'E' => error_normalize(&message.body),
        _ => message.body.clone(),
    };
    WireMessage {
        tag: message.tag,
        body,
    }
}

/// A reply list as its tags, with each error's SQLSTATE.
fn tags_render(messages: &[WireMessage]) -> String {
    let mut out = String::new();
    for message in messages {
        if !out.is_empty() {
            out.push(' ');
        }
        out.push(char::from(message.tag));
        if message.tag == b'E' {
            let sqlstate = message
                .body
                .split(|byte| *byte == 0)
                .find(|field| field.first() == Some(&b'C'))
                .map(|field| String::from_utf8_lossy(&field[1..]).into_owned())
                .unwrap_or_default();
            out.push_str(&format!("({sqlstate})"));
        }
    }
    out
}

/// A message body with its unprintable bytes escaped.
fn body_render(body: &[u8]) -> String {
    format!("\"{}\"", body.escape_ascii())
}

/// How the proxy's answer to a script differs from origin's.
#[derive(Clone, Debug)]
pub(crate) enum Divergence {
    /// A group's replies differ. When the tags agree, `detail` names the
    /// first differing message and `bodies` holds origin's and the proxy's.
    Reply {
        group: usize,
        expected: String,
        actual: String,
        detail: Option<String>,
        bodies: Option<(String, String)>,
    },
    /// The proxy stopped answering.
    Stuck {
        group: usize,
        expected: String,
        actual: String,
    },
    /// The client was at ReadyForQuery while origin's backend was not at
    /// rest.
    OriginHeld { group: usize, held: String },
    /// The proxy sent replies before a Flush or Sync asked for them, with no
    /// error among them.
    Early { group: usize, actual: String },
}

impl Divergence {
    /// What kind of difference this is, without where in the script it
    /// happened: scripts with one signature usually share a cause.
    pub(crate) fn signature(&self) -> String {
        match self {
            Divergence::Reply {
                expected,
                actual,
                detail,
                ..
            } => match detail {
                Some(detail) => format!("reply differs in {detail}"),
                None => format!("reply [{actual}] where origin sends [{expected}]"),
            },
            Divergence::Stuck {
                expected, actual, ..
            } => format!("no reply after [{actual}] where origin sends [{expected}]"),
            Divergence::OriginHeld { held, .. } => format!("origin left holding: {held}"),
            Divergence::Early { actual, .. } => {
                format!("reply [{actual}] before a Flush or Sync asked for it")
            }
        }
    }

    fn group(&self) -> usize {
        match self {
            Divergence::Reply { group, .. }
            | Divergence::Stuck { group, .. }
            | Divergence::OriginHeld { group, .. }
            | Divergence::Early { group, .. } => *group,
        }
    }
}

impl fmt::Display for Divergence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "group {}: {}", self.group(), self.signature())?;
        if let Divergence::Reply {
            bodies: Some((expected, actual)),
            ..
        } = self
        {
            write!(f, ": origin {expected}, proxy {actual}")?;
        }
        Ok(())
    }
}

fn replays_compare(expected: &Replay, actual: &Replay) -> Option<Divergence> {
    let groups = expected.groups.len().max(actual.groups.len());
    for group in 0..groups {
        let empty = Vec::new();
        let want = expected.groups.get(group).unwrap_or(&empty);
        let got = actual.groups.get(group).unwrap_or(&empty);
        if let Some((early_group, early)) = &actual.early
            && *early_group == group
        {
            return Some(Divergence::Early {
                group,
                actual: early.clone(),
            });
        }
        let last = group + 1 == actual.groups.len();
        if actual.stuck && last {
            return Some(Divergence::Stuck {
                group,
                expected: tags_render(want),
                actual: tags_render(got),
            });
        }
        let want: Vec<WireMessage> = want.iter().map(message_normalize).collect();
        let got: Vec<WireMessage> = got.iter().map(message_normalize).collect();
        if want != got {
            let (expected, actual) = (tags_render(&want), tags_render(&got));
            let differing = (expected == actual)
                .then(|| want.iter().zip(&got).find(|(want, got)| want != got))
                .flatten();
            return Some(Divergence::Reply {
                group,
                expected,
                actual,
                detail: differing.map(|(want, _)| format!("the body of {}", char::from(want.tag))),
                bodies: differing
                    .map(|(want, got)| (body_render(&want.body), body_render(&got.body))),
            });
        }
        if let Some((held_group, held)) = &actual.held
            && *held_group == group
        {
            return Some(Divergence::OriginHeld {
                group,
                held: held.clone(),
            });
        }
    }
    actual
        .early
        .as_ref()
        .map(|(group, early)| Divergence::Early {
            group: *group,
            actual: early.clone(),
        })
}

/// Whether the proxy runs its read-after-write gate (PGC-124): on, a write
/// is followed by a commit-LSN probe on the client's origin connection, and
/// the connection's reads go to origin until the write is applied. The
/// integration suite runs with it off.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReadAfterWrite {
    Off,
    On,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct KeptPortals {
    pub(crate) partial: u64,
    pub(crate) pages: u64,
    pub(crate) handovers: u64,
}

/// One origin and one proxy to replay scripts against.
pub(crate) struct Harness {
    ctx: TestContext,
    next_id: i32,
    /// Scripts replayed, shrink attempts included.
    pub(crate) runs: usize,
}

impl Harness {
    pub(crate) async fn setup(gate: ReadAfterWrite) -> Result<Self, Error> {
        let mut ctx = match gate {
            ReadAfterWrite::Off => TestContext::setup().await?,
            ReadAfterWrite::On => {
                TestContext::setup_fault(&[("PGCACHE_FAULT_READ_YOUR_WRITES_OFF", "0")]).await?
            }
        };
        ctx.query(
            "create table items (id integer primary key, name text not null, quantity integer)",
            &[],
        )
        .await?;
        ctx.query(
            &format!(
                "insert into items select g, 'n' || g, g * 10 from generate_series(1, {ITEM_COUNT}) g"
            ),
            &[],
        )
        .await?;
        let mut harness = Self {
            ctx,
            next_id: 1,
            runs: 0,
        };
        if gate == ReadAfterWrite::On {
            harness.gate_check().await?;
        }
        Ok(harness)
    }

    /// A gate that never probed would make every script a repeat of its
    /// gate-off run: one write must be followed by a commit-LSN probe.
    async fn gate_check(&mut self) -> Result<(), Error> {
        let write = "cold x1: Q:W1:1".parse::<Script>().map_err(Error::other)?;
        if let Some(divergence) = self.script_run(&write).await? {
            return Err(Error::other(format!(
                "a single write diverged: {divergence}"
            )));
        }
        if self.ctx.metrics().await?.raw_probes == 0 {
            return Err(Error::other(
                "the read-after-write gate is on and a write was followed by no probe",
            ));
        }
        Ok(())
    }

    fn values_take(&mut self) -> Values {
        let mut ids = [0; SLOTS as usize];
        for id in &mut ids {
            *id = self.next_id;
            self.next_id = self.next_id % ITEM_COUNT + 1;
        }
        Values { ids }
    }

    /// Have another connection cache every read of slot 0.
    async fn reads_warm(&mut self, values: Values) -> Result<(), Error> {
        let mut client = WireClient::connect(self.ctx.cache_port).await?;
        for _ in 0..2 {
            for sql in Sql::ALL.into_iter().filter(|sql| sql.warmed()) {
                let parameter = match sql {
                    Sql::IdByName => Parameter::Name(0),
                    Sql::NameById
                    | Sql::QuantityById
                    | Sql::IdsFrom
                    | Sql::IdsLong
                    | Sql::Arithmetic
                    | Sql::Touch
                    | Sql::Invalid
                    | Sql::Setting
                    | Sql::Commit
                    | Sql::Begin => Parameter::IntText(0),
                };
                let messages = [
                    Message::Parse {
                        name: Name::Unnamed,
                        sql,
                        typed: true,
                    },
                    Message::Bind {
                        name: Name::Unnamed,
                        portal: Portal::Unnamed,
                        parameter,
                        result_formats: Vec::new(),
                    },
                    Message::execute(),
                    Message::Sync,
                ];
                let mut bytes = Vec::new();
                for message in &messages {
                    bytes.push(values.message_encode(message)?);
                }
                client.messages_send(&bytes).await?;
            }
            self.long_read_warm(&mut client, values).await?;
            self.ctx.cache_settle().await?;
        }
        Ok(())
    }

    /// Have `client` read slot 0's `IdsLong` as a cursor does, a page of it
    /// in a block: the cache loads the rows a serve keeps of it and one
    /// more, and holds the result in part (ADR-077).
    async fn long_read_warm(
        &mut self,
        client: &mut WireClient,
        values: Values,
    ) -> Result<(), Error> {
        let messages = [
            Message::Parse {
                name: Name::Unnamed,
                sql: Sql::IdsLong,
                typed: true,
            },
            Message::Bind {
                name: Name::Unnamed,
                portal: Portal::P1,
                parameter: Parameter::IntText(0),
                result_formats: Vec::new(),
            },
            Message::Execute {
                portal: Portal::P1,
                max_rows: Sql::KEPT_PAGE,
            },
            Message::Sync,
        ];
        let mut bytes = Vec::new();
        for message in &messages {
            bytes.push(values.message_encode(message)?);
        }
        client.query("begin").await?;
        client.messages_send(&bytes).await?;
        client.query("commit").await?;
        Ok(())
    }

    /// Portals stored in part, pages answered from stored portals, and
    /// portals origin took over, so far.
    pub(crate) async fn kept_portals(&mut self) -> Result<KeptPortals, Error> {
        let metrics = self.ctx.metrics().await?;
        Ok(KeptPortals {
            partial: metrics.cache_portal_snapshot_partial,
            pages: metrics.cache_portal_snapshot_pages,
            handovers: metrics.cache_portal_snapshot_handovers,
        })
    }

    /// What origin's backend `pid` holds once it should be at rest, or
    /// `None` when it is at rest.
    async fn origin_held(&mut self, pid: i32) -> Result<Option<String>, Error> {
        let deadline = tokio::time::Instant::now() + ORIGIN_REST_TIMEOUT;
        loop {
            let rows = self
                .ctx
                .origin_query(
                    "select a.state, \
                     (select count(*) from pg_locks l \
                      where l.pid = a.pid and l.locktype = 'relation') \
                     from pg_stat_activity a where a.pid = $1",
                    &[&pid],
                )
                .await?;
            let Some(row) = rows.first() else {
                return Ok(Some("no backend".to_owned()));
            };
            let state: Option<String> = row.get(0);
            let locks: i64 = row.get(1);
            let state = state.unwrap_or_default();
            if state == "idle" && locks == 0 {
                return Ok(None);
            }
            if tokio::time::Instant::now() >= deadline {
                return Ok(Some(format!("state {state}, {locks} relation locks")));
            }
            sleep(Duration::from_millis(10)).await;
        }
    }

    /// Replay `script` on `client`. With `origin_pid`, the connection is the
    /// proxy's: the cache settles between passes, and origin's backend is
    /// checked at each ReadyForQuery the client stops to read.
    async fn replay(
        &mut self,
        client: &mut WireClient,
        script: &Script,
        values: Values,
        origin_pid: Option<i32>,
    ) -> Result<Replay, Error> {
        let mut reader = Reader::new();
        let mut held = None;
        for pass in 0..script.passes {
            if pass > 0 && origin_pid.is_some() {
                self.ctx.cache_settle().await?;
            }
            let mut flights = script.flights.iter().peekable();
            while let Some(first) = flights.next() {
                let mut unit = vec![first];
                while let Some(next) = flights.next_if(|flight| flight.pipelined) {
                    unit.push(next);
                }
                let mut bytes = Vec::new();
                for message in unit.iter().flat_map(|flight| &flight.messages) {
                    bytes.push(values.message_encode(message)?);
                }
                client.messages_write(&bytes).await?;

                for message in unit.iter().flat_map(|flight| &flight.messages) {
                    if !reader.message_read(client, message).await {
                        return Ok(reader.finish(true));
                    }
                }
                let asked_for_all = unit
                    .last()
                    .and_then(|flight| flight.messages.last())
                    .is_none_or(Message::ends_group);
                if !asked_for_all {
                    reader.silence_watch(client).await;
                }

                let at_rest = reader.current.is_empty()
                    && reader.owed == 0
                    && reader
                        .groups
                        .last()
                        .and_then(|group| group.last())
                        .is_some_and(|last| last.tag == b'Z' && last.body == *b"I");
                if held.is_none()
                    && at_rest
                    && let Some(pid) = origin_pid
                    && let Some(what) = self.origin_held(pid).await?
                {
                    held = Some((reader.groups.len() - 1, what));
                }
            }
        }
        if origin_pid.is_some()
            && let Ok(Ok(unasked)) = timeout(TRAILING_TIMEOUT, client.message_read()).await
        {
            reader.current.push(unasked);
        }
        let mut replay = reader.finish(false);
        replay.held = held;
        Ok(replay)
    }

    /// Replay `script` against origin and against the proxy. `None` when the
    /// proxy answers as origin does and leaves origin at rest.
    pub(crate) async fn script_run(
        &mut self,
        script: &Script,
    ) -> Result<Option<Divergence>, Error> {
        self.runs += 1;
        let values = self.values_take();
        if script.warm {
            self.reads_warm(values).await?;
        }

        let mut origin = WireClient::connect(self.ctx.dbs.origin.db_port()).await?;
        origin.query("select pg_backend_pid()").await?;
        let expected = self.replay(&mut origin, script, values, None).await?;
        // A block the script left open holds its row locks until the
        // connection closes.
        drop(origin);
        if expected.stuck {
            return Err(Error::other(format!(
                "origin stopped answering, so the script cannot be judged: {script}"
            )));
        }
        if let Some((group, early)) = &expected.early {
            return Err(Error::other(format!(
                "origin sent [{early}] in group {group} before a Flush or Sync asked for it: {script}"
            )));
        }

        let mut client = WireClient::connect(self.ctx.cache_port).await?;
        let pid = client
            .query("select pg_backend_pid()")
            .await?
            .first_value()
            .and_then(|pid| pid.parse::<i32>().ok())
            .ok_or_else(|| Error::other("no backend pid through the proxy"))?;
        let actual = self.replay(&mut client, script, values, Some(pid)).await?;
        Ok(replays_compare(&expected, &actual))
    }
}
