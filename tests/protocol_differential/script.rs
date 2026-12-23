//! What the harness replays: the messages a client writes and where its
//! writes break. A script has a one-line text form, so a diverging script can
//! be reported, pasted back and replayed.
//!
//! ```text
//! warm x3: P:_:R1:t DS:_ B:_:I0:bt E S | B:_:i1 E S + Q:1
//! ```
//!
//! `warm` or `cold` says whether another connection first caches the reads
//! of slot 0 (slot 1 always starts uncached), `xN` how many times the flights
//! run on one connection. A flight is one write; `|` before it means the
//! client first read every reply it was owed, `+` that it wrote on without
//! reading.
//!
//! | token | message |
//! |---|---|
//! | `P:<name>:<sql>[:t]` | Parse; `:t` declares the parameter's type |
//! | `DS:<name>`, `DP` | Describe of a statement, of a portal |
//! | `B:<name>:<parameter>[:<formats>]` | Bind |
//! | `E`, `E:<rows>` | Execute, of at most `<rows>` rows |
//! | `CS:<name>`, `CP` | Close of a statement, of a portal |
//! | `S`, `H` | Sync, Flush |
//! | `Q:1`, `Q:<sql>:<slot>` | simple Query |
//! | `Q:begin`, `Q:commit`, `Q:rollback` | simple Query on the transaction block |
//! | `Q:prepare:<name>`, `Q:exec:<name>:<slot>` | `PREPARE`, `EXECUTE` of a named statement |
//! | `Q:dealloc:<name>`, `Q:dealloc:all`, `Q:discard` | `DEALLOCATE`, `DISCARD ALL` |
//! | `Q:fetch:p1`, `Q:close:p1`, `Q:close:all` | `FETCH`, `CLOSE` on the portal `p1`, `CLOSE ALL` |
//! | `Q:batch:set`, `Q:batch:begin`, `Q:batch:block`, `Q:batch:touch:<slot>` | simple Query of several statements |
//! | `Q:batch:setbegin`, `Q:batch:setrollback` | the same, a setting ahead of `BEGIN`, of `ROLLBACK` |
//!
//! A name is `_` (unnamed), `s1`, `s2` or `s3`. `DP`, `B`, `E` and `CP` act
//! on the unnamed portal, or on `p1` with `>p1` appended (`E:1>p1`). A
//! parameter is `-` (none), `i<slot>` (integer as text), `I<slot>` (integer
//! in binary), `n<slot>` (a row's name as text) or `x` (text no integer
//! parses from). Result formats are one `b` or `t` per code.

use std::fmt;
use std::str::FromStr;

/// How many distinct rows a script's parameters can name.
pub(crate) const SLOTS: u8 = 2;

/// The statements scripts are written over.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Sql {
    NameById,
    QuantityById,
    IdByName,
    /// A read of several rows, for an Execute that stops part way.
    IdsFrom,
    /// A read of more rows than a serve keeps of a portal read two rows a
    /// page (ADR-077), for a cursor that pages past them. Written into
    /// shapes only: drawn by the generator it would change the script every
    /// seed names.
    IdsLong,
    /// A read of no table, which the cache is never asked for.
    Arithmetic,
    /// A write that leaves its row as it was, so a script replays alike on
    /// origin and through the proxy.
    Touch,
    /// A statement origin refuses to parse.
    Invalid,
    /// A setting changed to the value it has, which origin does not report:
    /// the proxy probes for it.
    Setting,
    /// The end of a block, for a client that commits through Parse and Bind.
    Commit,
    /// The start of one, for a group that opens its block behind another
    /// statement.
    Begin,
}

impl Sql {
    pub(crate) const ALL: [Sql; 11] = [
        Sql::NameById,
        Sql::QuantityById,
        Sql::IdByName,
        Sql::IdsFrom,
        Sql::IdsLong,
        Sql::Arithmetic,
        Sql::Touch,
        Sql::Invalid,
        Sql::Setting,
        Sql::Commit,
        Sql::Begin,
    ];

    pub(crate) fn text(self) -> &'static str {
        match self {
            Sql::NameById => "select id, name from items where id = $1",
            Sql::QuantityById => "select quantity from items where id = $1",
            Sql::IdByName => "select id from items where name = $1",
            Sql::IdsFrom => "select id from items where id >= $1 order by id limit 3",
            Sql::IdsLong => "select id from items where id >= $1 order by id limit 12",
            Sql::Arithmetic => "select $1::int4 + 1",
            Sql::Touch => "update items set quantity = quantity where id = $1",
            Sql::Invalid => "select missing from items where id = $1",
            Sql::Setting => "select set_config('bytea_output', 'hex', $1 < 0)",
            Sql::Commit => "commit",
            Sql::Begin => "begin",
        }
    }

    fn code(self) -> &'static str {
        match self {
            Sql::NameById => "R1",
            Sql::QuantityById => "R2",
            Sql::IdByName => "R3",
            Sql::IdsFrom => "R4",
            Sql::IdsLong => "R5",
            Sql::Arithmetic => "U1",
            Sql::Touch => "W1",
            Sql::Invalid => "X1",
            Sql::Setting => "G1",
            Sql::Commit => "T1",
            Sql::Begin => "T0",
        }
    }

    /// The type a Parse declares for the parameter when it declares one.
    pub(crate) fn parameter_oid(self) -> u32 {
        match self {
            Sql::IdByName => 25,
            Sql::NameById
            | Sql::QuantityById
            | Sql::IdsFrom
            | Sql::IdsLong
            | Sql::Arithmetic
            | Sql::Touch
            | Sql::Invalid
            | Sql::Setting
            | Sql::Commit
            | Sql::Begin => 23,
        }
    }

    pub(crate) fn column_count(self) -> usize {
        match self {
            Sql::NameById => 2,
            Sql::QuantityById
            | Sql::IdByName
            | Sql::IdsFrom
            | Sql::IdsLong
            | Sql::Arithmetic
            | Sql::Touch
            | Sql::Invalid
            | Sql::Setting
            | Sql::Commit
            | Sql::Begin => 1,
        }
    }

    /// Whether a warm script has the read cached beforehand. `IdsLong` is
    /// read by a cursor in a block instead, which leaves the cache its first
    /// rows only: see [`Sql::KEPT_PAGE`].
    pub(crate) fn warmed(self) -> bool {
        matches!(
            self,
            Sql::NameById | Sql::QuantityById | Sql::IdByName | Sql::IdsFrom
        )
    }

    /// The row limit a warm script's cursor reads `IdsLong` with, and the
    /// shapes over it page by: four such pages are fewer rows than it has.
    pub(crate) const KEPT_PAGE: u32 = 2;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Name {
    Unnamed,
    S1,
    S2,
    S3,
}

impl Name {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Name::Unnamed => "",
            Name::S1 => "s1",
            Name::S2 => "s2",
            Name::S3 => "s3",
        }
    }

    fn code(self) -> &'static str {
        match self {
            Name::Unnamed => "_",
            Name::S1 | Name::S2 | Name::S3 => self.as_str(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Portal {
    Unnamed,
    P1,
}

impl Portal {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Portal::Unnamed => "",
            Portal::P1 => "p1",
        }
    }

    /// What follows a token that acts on this portal.
    fn suffix(self) -> &'static str {
        match self {
            Portal::Unnamed => "",
            Portal::P1 => ">p1",
        }
    }
}

/// The one parameter a Bind carries, naming a row by slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Parameter {
    None,
    IntText(u8),
    IntBinary(u8),
    Name(u8),
    /// Text no integer parses from.
    Invalid,
}

/// SQL that names a prepared statement or a portal, as the protocol's own
/// messages do. A statement here is a named one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SessionSql {
    /// `prepare <name> as select 1`.
    Prepare(Name),
    /// `execute <name>(<the id of a slot>)`.
    Execute(Name, u8),
    Deallocate(Name),
    DeallocateAll,
    DiscardAll,
    /// `fetch 1 from p1`.
    Fetch,
    /// `close p1`.
    ClosePortal,
    CloseAll,
}

/// A simple Query of several statements.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Batch {
    /// A setting changed to the value it has, then a read of no table.
    Setting,
    /// A block opened and a setting changed for it.
    BeginSetting,
    /// A setting changed for the transaction, and the block opened behind
    /// it.
    SettingBegin,
    /// A setting changed, and rolled back behind it.
    SettingRollback,
    /// A block opened and committed around a read of no table.
    Block,
    /// The write of [`Sql::Touch`], then a read of no table.
    Touch(u8),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SimpleQuery {
    One,
    Statement(Sql, u8),
    Begin,
    Commit,
    Rollback,
    Session(SessionSql),
    Batch(Batch),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Message {
    Parse {
        name: Name,
        sql: Sql,
        typed: bool,
    },
    DescribeStatement(Name),
    DescribePortal(Portal),
    Bind {
        name: Name,
        portal: Portal,
        parameter: Parameter,
        result_formats: Vec<i16>,
    },
    Execute {
        portal: Portal,
        /// 0 for every row.
        max_rows: u32,
    },
    CloseStatement(Name),
    ClosePortal(Portal),
    Sync,
    Flush,
    Query(SimpleQuery),
}

impl Message {
    /// Whether origin answers the message with a ReadyForQuery.
    pub(crate) fn ends_group(&self) -> bool {
        matches!(self, Message::Sync | Message::Query(_))
    }

    /// An Execute of every row of the unnamed portal.
    pub(crate) fn execute() -> Self {
        Message::Execute {
            portal: Portal::Unnamed,
            max_rows: 0,
        }
    }
}

/// One write.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Flight {
    /// Written without first reading the replies owed for earlier flights.
    pub(crate) pipelined: bool,
    pub(crate) messages: Vec<Message>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Script {
    /// Another connection first caches every read of slot 0. Slot 1 starts
    /// uncached, so a warm script meets hits and misses both.
    pub(crate) warm: bool,
    /// How many times the flights run, on one connection.
    pub(crate) passes: u8,
    pub(crate) flights: Vec<Flight>,
}

impl Script {
    /// Drop empty flights; the first flight follows nothing, so it is never
    /// pipelined.
    pub(crate) fn normalized(mut self) -> Self {
        self.flights.retain(|flight| !flight.messages.is_empty());
        if let Some(first) = self.flights.first_mut() {
            first.pipelined = false;
        }
        self
    }

    /// Whether the script names a write. Executed, the read-after-write
    /// gate answers it with a probe and a hold on the connection's later
    /// reads.
    pub(crate) fn writes(&self) -> bool {
        self.flights
            .iter()
            .flat_map(|flight| &flight.messages)
            .any(|message| {
                matches!(
                    message,
                    Message::Parse {
                        sql: Sql::Touch,
                        ..
                    } | Message::Query(
                        SimpleQuery::Statement(Sql::Touch, _)
                            | SimpleQuery::Session(SessionSql::Execute(..))
                            | SimpleQuery::Batch(Batch::Touch(_))
                    )
                )
            })
    }
}

impl fmt::Display for Message {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Message::Parse { name, sql, typed } => {
                write!(f, "P:{}:{}", name.code(), sql.code())?;
                if *typed {
                    f.write_str(":t")?;
                }
                Ok(())
            }
            Message::DescribeStatement(name) => write!(f, "DS:{}", name.code()),
            Message::DescribePortal(portal) => write!(f, "DP{}", portal.suffix()),
            Message::Bind {
                name,
                portal,
                parameter,
                result_formats,
            } => {
                write!(f, "B:{}:", name.code())?;
                match parameter {
                    Parameter::None => f.write_str("-")?,
                    Parameter::IntText(slot) => write!(f, "i{slot}")?,
                    Parameter::IntBinary(slot) => write!(f, "I{slot}")?,
                    Parameter::Name(slot) => write!(f, "n{slot}")?,
                    Parameter::Invalid => f.write_str("x")?,
                }
                if !result_formats.is_empty() {
                    f.write_str(":")?;
                    for format in result_formats {
                        f.write_str(if *format == 1 { "b" } else { "t" })?;
                    }
                }
                f.write_str(portal.suffix())
            }
            Message::Execute { portal, max_rows } => {
                f.write_str("E")?;
                if *max_rows > 0 {
                    write!(f, ":{max_rows}")?;
                }
                f.write_str(portal.suffix())
            }
            Message::CloseStatement(name) => write!(f, "CS:{}", name.code()),
            Message::ClosePortal(portal) => write!(f, "CP{}", portal.suffix()),
            Message::Sync => f.write_str("S"),
            Message::Flush => f.write_str("H"),
            Message::Query(SimpleQuery::One) => f.write_str("Q:1"),
            Message::Query(SimpleQuery::Statement(sql, slot)) => {
                write!(f, "Q:{}:{slot}", sql.code())
            }
            Message::Query(SimpleQuery::Begin) => f.write_str("Q:begin"),
            Message::Query(SimpleQuery::Commit) => f.write_str("Q:commit"),
            Message::Query(SimpleQuery::Rollback) => f.write_str("Q:rollback"),
            Message::Query(SimpleQuery::Session(sql)) => match sql {
                SessionSql::Prepare(name) => write!(f, "Q:prepare:{}", name.code()),
                SessionSql::Execute(name, slot) => write!(f, "Q:exec:{}:{slot}", name.code()),
                SessionSql::Deallocate(name) => write!(f, "Q:dealloc:{}", name.code()),
                SessionSql::DeallocateAll => f.write_str("Q:dealloc:all"),
                SessionSql::DiscardAll => f.write_str("Q:discard"),
                SessionSql::Fetch => f.write_str("Q:fetch:p1"),
                SessionSql::ClosePortal => f.write_str("Q:close:p1"),
                SessionSql::CloseAll => f.write_str("Q:close:all"),
            },
            Message::Query(SimpleQuery::Batch(batch)) => match batch {
                Batch::Setting => f.write_str("Q:batch:set"),
                Batch::BeginSetting => f.write_str("Q:batch:begin"),
                Batch::SettingBegin => f.write_str("Q:batch:setbegin"),
                Batch::SettingRollback => f.write_str("Q:batch:setrollback"),
                Batch::Block => f.write_str("Q:batch:block"),
                Batch::Touch(slot) => write!(f, "Q:batch:touch:{slot}"),
            },
        }
    }
}

impl fmt::Display for Script {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let warmth = if self.warm { "warm" } else { "cold" };
        write!(f, "{warmth} x{}:", self.passes)?;
        for (index, flight) in self.flights.iter().enumerate() {
            if index > 0 {
                f.write_str(if flight.pipelined { " +" } else { " |" })?;
            }
            for message in &flight.messages {
                write!(f, " {message}")?;
            }
        }
        Ok(())
    }
}

fn name_parse(code: &str) -> Result<Name, String> {
    [Name::Unnamed, Name::S1, Name::S2, Name::S3]
        .into_iter()
        .find(|name| name.code() == code)
        .ok_or_else(|| format!("unknown statement name {code:?}"))
}

fn sql_parse(code: &str) -> Result<Sql, String> {
    Sql::ALL
        .into_iter()
        .find(|sql| sql.code() == code)
        .ok_or_else(|| format!("unknown statement {code:?}"))
}

fn slot_parse(text: &str) -> Result<u8, String> {
    text.parse::<u8>()
        .ok()
        .filter(|slot| *slot < SLOTS)
        .ok_or_else(|| format!("unknown slot {text:?}"))
}

fn parameter_parse(text: &str) -> Result<Parameter, String> {
    match text {
        "-" => return Ok(Parameter::None),
        "x" => return Ok(Parameter::Invalid),
        _ => {}
    }
    let (kind, slot) = text.split_at(text.len().min(1));
    let slot = slot_parse(slot)?;
    match kind {
        "i" => Ok(Parameter::IntText(slot)),
        "I" => Ok(Parameter::IntBinary(slot)),
        "n" => Ok(Parameter::Name(slot)),
        _ => Err(format!("unknown parameter {text:?}")),
    }
}

fn session_query(sql: SessionSql) -> Message {
    Message::Query(SimpleQuery::Session(sql))
}

/// A name SQL can spell: not the unnamed statement's.
fn named_parse(text: &str) -> Result<Name, String> {
    match name_parse(text)? {
        Name::Unnamed => Err(format!("{text:?} names no statement in SQL")),
        name @ (Name::S1 | Name::S2 | Name::S3) => Ok(name),
    }
}

fn formats_parse(text: &str) -> Result<Vec<i16>, String> {
    text.chars()
        .map(|code| match code {
            'b' => Ok(1),
            't' => Ok(0),
            _ => Err(format!("unknown result format {code:?}")),
        })
        .collect()
}

fn max_rows_parse(text: &str) -> Result<u32, String> {
    text.parse::<u32>()
        .ok()
        .filter(|rows| *rows > 0)
        .ok_or_else(|| format!("unknown row limit {text:?}"))
}

impl FromStr for Message {
    type Err = String;

    fn from_str(token: &str) -> Result<Self, Self::Err> {
        let (head, portal) = match token.split_once('>') {
            None => (token, Portal::Unnamed),
            Some((head, "p1")) => (head, Portal::P1),
            Some((_, portal)) => return Err(format!("unknown portal {portal:?}")),
        };
        let fields: Vec<&str> = head.split(':').collect();
        let message = match fields.as_slice() {
            ["DP"] => Message::DescribePortal(portal),
            ["B", name, parameter] => Message::Bind {
                name: name_parse(name)?,
                portal,
                parameter: parameter_parse(parameter)?,
                result_formats: Vec::new(),
            },
            ["B", name, parameter, formats] => Message::Bind {
                name: name_parse(name)?,
                portal,
                parameter: parameter_parse(parameter)?,
                result_formats: formats_parse(formats)?,
            },
            ["E"] => Message::Execute {
                portal,
                max_rows: 0,
            },
            ["E", rows] => Message::Execute {
                portal,
                max_rows: max_rows_parse(rows)?,
            },
            ["CP"] => Message::ClosePortal(portal),
            _ if portal != Portal::Unnamed => {
                return Err(format!("{head:?} does not act on a portal"));
            }
            ["P", name, sql] => Message::Parse {
                name: name_parse(name)?,
                sql: sql_parse(sql)?,
                typed: false,
            },
            ["P", name, sql, "t"] => Message::Parse {
                name: name_parse(name)?,
                sql: sql_parse(sql)?,
                typed: true,
            },
            ["DS", name] => Message::DescribeStatement(name_parse(name)?),
            ["CS", name] => Message::CloseStatement(name_parse(name)?),
            ["S"] => Message::Sync,
            ["H"] => Message::Flush,
            ["Q", "1"] => Message::Query(SimpleQuery::One),
            ["Q", "begin"] => Message::Query(SimpleQuery::Begin),
            ["Q", "commit"] => Message::Query(SimpleQuery::Commit),
            ["Q", "rollback"] => Message::Query(SimpleQuery::Rollback),
            ["Q", "discard"] => session_query(SessionSql::DiscardAll),
            ["Q", "dealloc", "all"] => session_query(SessionSql::DeallocateAll),
            ["Q", "dealloc", name] => session_query(SessionSql::Deallocate(named_parse(name)?)),
            ["Q", "prepare", name] => session_query(SessionSql::Prepare(named_parse(name)?)),
            ["Q", "exec", name, slot] => {
                session_query(SessionSql::Execute(named_parse(name)?, slot_parse(slot)?))
            }
            ["Q", "fetch", "p1"] => session_query(SessionSql::Fetch),
            ["Q", "close", "p1"] => session_query(SessionSql::ClosePortal),
            ["Q", "close", "all"] => session_query(SessionSql::CloseAll),
            ["Q", "batch", "set"] => Message::Query(SimpleQuery::Batch(Batch::Setting)),
            ["Q", "batch", "begin"] => Message::Query(SimpleQuery::Batch(Batch::BeginSetting)),
            ["Q", "batch", "block"] => Message::Query(SimpleQuery::Batch(Batch::Block)),
            ["Q", "batch", "setbegin"] => Message::Query(SimpleQuery::Batch(Batch::SettingBegin)),
            ["Q", "batch", "setrollback"] => {
                Message::Query(SimpleQuery::Batch(Batch::SettingRollback))
            }
            ["Q", "batch", "touch", slot] => {
                Message::Query(SimpleQuery::Batch(Batch::Touch(slot_parse(slot)?)))
            }
            ["Q", sql, slot] => {
                Message::Query(SimpleQuery::Statement(sql_parse(sql)?, slot_parse(slot)?))
            }
            _ => return Err(format!("unknown message {token:?}")),
        };
        Ok(message)
    }
}

impl FromStr for Script {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let (header, body) = text
            .split_once(": ")
            .ok_or_else(|| format!("no `<warmth> x<passes>: ` header in {text:?}"))?;
        let (warm, passes) = match header.split_once(" x") {
            Some(("warm", passes)) => (true, passes),
            Some(("cold", passes)) => (false, passes),
            _ => return Err(format!("unknown header {header:?}")),
        };
        let passes = passes
            .parse::<u8>()
            .ok()
            .filter(|passes| *passes > 0)
            .ok_or_else(|| format!("unknown pass count {passes:?}"))?;

        let mut flights = vec![Flight {
            pipelined: false,
            messages: Vec::new(),
        }];
        for token in body.split_whitespace() {
            match token {
                "|" | "+" => flights.push(Flight {
                    pipelined: token == "+",
                    messages: Vec::new(),
                }),
                message => {
                    if let Some(flight) = flights.last_mut() {
                        flight.messages.push(message.parse()?);
                    }
                }
            }
        }
        Ok(Script {
            warm,
            passes,
            flights,
        }
        .normalized())
    }
}

#[test]
fn test_script_text_round_trips() {
    let text = "warm x3: P:_:R1:t DS:_ B:_:I0:bt E S | B:s2:n1 DP E H + CS:s2 CP S | Q:1 + Q:R2:1 \
                | B:_:- E S | Q:begin | P:s1:R4 B:s1:x>p1 DP>p1 E:2>p1 S | E>p1 CP>p1 S \
                | Q:W1:0 + Q:commit | Q:rollback | Q:prepare:s3 | Q:exec:s3:1 + Q:dealloc:s3 \
                | Q:dealloc:all | Q:discard | Q:fetch:p1 | Q:close:p1 + Q:close:all \
                | Q:batch:set + Q:batch:begin | Q:batch:touch:1 | Q:batch:block \
                | Q:batch:setbegin + Q:batch:setrollback | P:_:T0 B:_:- E S";
    let script: Script = text.parse().expect("parse the script");
    assert_eq!(script.to_string(), text);
    assert_eq!(script.flights.len(), 27);
    assert!(script.flights[1].messages.contains(&Message::Flush));
}

#[test]
fn test_script_text_rejects_an_unknown_token() {
    assert!("cold x1: P:_:R9 S".parse::<Script>().is_err());
    assert!("cold x1: B:_:i7 S".parse::<Script>().is_err());
    assert!("cold x1: E:0 S".parse::<Script>().is_err());
    assert!("cold x1: S>p1".parse::<Script>().is_err());
    assert!("cold x1: E>p2 S".parse::<Script>().is_err());
    assert!("cold x1: Q:dealloc:_".parse::<Script>().is_err());
    assert!("cold x1: Q:close:p2".parse::<Script>().is_err());
    assert!("cold x1: Q:batch:touch".parse::<Script>().is_err());
    assert!("P:_:R1 S".parse::<Script>().is_err());
}
