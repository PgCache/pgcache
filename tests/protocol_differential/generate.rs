//! Where scripts come from: the shapes real clients send, and a seeded
//! generator that wanders the same message set.

use std::collections::HashMap;

use crate::script::{
    Batch, Flight, Message, Name, Parameter, Portal, SLOTS, Script, SessionSql, SimpleQuery, Sql,
};

/// The batch shapes of the clients the proxy is known to meet, and the
/// sequences that have diverged before. Flights only: each is replayed cold,
/// warm, and several times over.
pub(crate) const CLIENT_SHAPES: &[(&str, &str)] = &[
    (
        "Bun, named statement reused",
        "P:s1:R1:t DS:s1 B:s1:I0:bt E S | B:s1:I0:bt E S | B:s1:I1:bt E S | CS:s1 S",
    ),
    (
        "named statement described on every execution",
        "P:s1:R1:t DS:s1 B:s1:I0:bt E S | DS:s1 B:s1:I0:bt E S | B:s1:I0:bt DS:s1 E S | CS:s1 S",
    ),
    (
        "Bun and postgres.js with prepare: false",
        "P:_:R1:t DS:_ B:_:I0:bt E S | P:_:R1:t DS:_ B:_:I0:bt E S | P:_:R2:t DS:_ B:_:I0:b E S",
    ),
    (
        "postgres.js with a parameter type it must ask for",
        "P:_:R1 DS:_ H | B:_:I0:bt E S | P:_:R1 DS:_ H | B:_:I0:bt E S",
    ),
    (
        "node-postgres, unnamed with a portal Describe",
        "P:_:R1 B:_:i0 DP E S | P:_:R1 B:_:i1 DP E S",
    ),
    (
        "Bind ahead of a Flush, Execute after it",
        "P:_:R1:t B:_:I0 DP H | E S | P:_:R1:t B:_:I0 DP H | E S",
    ),
    (
        "simple query pipelined ahead of a Bind and its Flush",
        "Q:1 + P:_:R1:t B:_:I0 DP H | E S",
    ),
    (
        "statement prepared at a Flush between a Bind and its Execute",
        "P:_:R1:t B:_:I0 DP H | P:s2:R2:t DS:s2 H | E S | CS:s2 S",
    ),
    (
        "pgx, unnamed statement described then executed",
        "P:_:R1 DS:_ S | B:_:I0:bt E S | B:_:I1:bt E S",
    ),
    (
        "named statement prepared, executed, closed",
        "P:s1:R1:t DS:s1 S | B:s1:I0 E S | B:s1:I0 E S | CS:s1 S",
    ),
    (
        "pipelined named prepares",
        "P:s1:R1:t DS:s1 S + P:s2:R2:t DS:s2 S | P:s3:R2:t DS:s3 S | CS:s1 CS:s2 CS:s3 S",
    ),
    (
        "pipelined reads on the unnamed statement",
        "P:_:R1:t DS:_ B:_:I0:bt E S + P:_:R2:t DS:_ B:_:I0:b E S | P:_:R2:t DS:_ B:_:I0:b E S",
    ),
    (
        "forward of a statement origin lacks, pipelined behind another forward",
        "P:s1:R1:t DS:s1 S | P:s2:R1:t DS:s2 S | P:_:U1 B:_:i0 E S + B:s2:I0:bt B:s2:I0:bt E S | CS:s1 CS:s2 S",
    ),
    (
        "unnamed statement bound again with no Parse",
        "P:_:R2:t B:_:I0 E S | P:_:R1:t B:_:I0:bt E S | B:_:I1:bt E S",
    ),
    (
        "two executions in one batch",
        "P:_:R1:t B:_:I0 E B:_:I1 E S",
    ),
    (
        "statement closed and its name parsed again",
        "P:s1:R1:t B:s1:I0 E S | CS:s1 P:s1:R2:t B:s1:I0 E S | B:s1:I1 E S | CS:s1 S",
    ),
    (
        "simple query between a Parse and its Bind",
        "P:_:R1:t B:_:I0 E S | Q:1 | B:_:I0 E S",
    ),
    ("batch split across two writes", "P:_:R1:t | B:_:I0 E S"),
    (
        "named prepare split across three writes",
        "P:s1:R1:t | DS:s1 | S | B:s1:I0 | E | S | CS:s1 S",
    ),
    (
        "error ahead of a Sync",
        "P:_:X1 | B:_:i0 E | S | P:_:R1:t B:_:I0 | DP E S",
    ),
    (
        "statement origin refuses, then one it accepts",
        "P:_:X1 B:_:i0 E S | P:_:R1:t B:_:I0 E S",
    ),
    (
        "statement only the proxy holds, deallocated and its name parsed again",
        "P:s1:R1:t DS:s1 S | CS:s1 S | P:s1:R1:t S | Q:dealloc:s1 | P:s1:R1:t S | B:s1:I0 E S | CS:s1 S",
    ),
    (
        "Bind of a statement SQL deallocated",
        "P:s1:R1:t S | B:s1:I0 E S | Q:dealloc:s1 | B:s1:I0 E S",
    ),
    (
        "Bind pipelined behind DEALLOCATE ALL",
        "P:s1:R1:t S | B:s1:I0 E S | Q:dealloc:all + B:s1:I0 E S",
    ),
    (
        "DISCARD ALL between two uses of a name",
        "P:s1:R1:t S | B:s1:I0 E S | Q:discard | B:s1:I0 E S | P:s1:R1:t S | B:s1:I0 E S | CS:s1 S",
    ),
    (
        "SQL EXECUTE of a statement only the proxy holds",
        "P:s1:R1:t DS:s1 S | CS:s1 S | P:s1:R1:t S | Q:exec:s1:0 | CS:s1 S",
    ),
    (
        "Parse of a name SQL PREPARE took",
        "P:s1:R1:t DS:s1 S | CS:s1 S | Q:prepare:s1 | P:s1:R1:t S | B:s1:I0 E S | CS:s1 S",
    ),
    (
        "portal the cache ran, closed by SQL",
        "Q:begin | P:s1:R1:t S | B:s1:I0>p1 E>p1 S | Q:close:p1 | E>p1 S | Q:rollback | CS:s1 S",
    ),
    (
        "portal the cache ran, fetched from by SQL",
        "Q:begin | P:s1:R1:t S | B:s1:I0>p1 E>p1 S | Q:fetch:p1 | Q:close:all | Q:rollback | CS:s1 S",
    ),
    (
        "portal the cache ran, run behind a group origin finished",
        "P:s1:R1:t S | B:s1:I0>p1 E>p1 B:s1:I1 E S + E>p1 S | CS:s1 S",
    ),
    (
        "portal the cache ran, bound again behind a group origin finished",
        "P:s1:R1:t S | B:s1:I0>p1 E>p1 B:s1:I1 E S + B:s1:I0>p1 E>p1 S | CS:s1 S",
    ),
    (
        "portal the cache ran, described behind a group origin finished",
        "P:s1:R1:t S | B:s1:I0>p1 E>p1 B:s1:I1 E S + DP>p1 S | CS:s1 S",
    ),
    (
        "portal the cache ran, run behind the group the cache answered",
        "P:s1:R1:t S | B:s1:I0>p1 E>p1 S + E>p1 S | CS:s1 S",
    ),
    (
        "portal the cache ran in a block, run behind its commit",
        "P:s1:R1:t S | Q:begin | B:s1:I0>p1 E>p1 S | Q:commit + E>p1 S | CS:s1 S",
    ),
    (
        "portal the cache ran in a block, run behind its commit in one write",
        "P:s1:R1:t S | Q:begin | B:s1:I0>p1 E>p1 S + Q:commit + E>p1 S | CS:s1 S",
    ),
    (
        "portal the cache ran in a block, run behind its rollback",
        "P:s1:R1:t S | Q:begin | B:s1:I0>p1 E>p1 S | Q:rollback + E>p1 S | CS:s1 S",
    ),
    (
        "portal the cache ran in a block, bound again behind its commit",
        "P:s1:R1:t S | Q:begin | B:s1:I0>p1 E>p1 S | Q:commit + B:s1:I0>p1 E>p1 S | CS:s1 S",
    ),
    (
        "portal the cache ran in a block, run again behind its group",
        "P:s1:R1:t S | Q:begin | B:s1:I0>p1 E>p1 S + E>p1 S | Q:commit | CS:s1 S",
    ),
    (
        "portal the cache ran in a block, run again behind a write",
        "P:s1:R1:t S | Q:begin | B:s1:I0>p1 E>p1 S | Q:W1:1 + E>p1 S | Q:commit | CS:s1 S",
    ),
    (
        "portal the cache ran in a block, closed by SQL behind its commit",
        "P:s1:R1:t S | Q:begin | B:s1:I0>p1 E>p1 S | Q:commit + Q:close:p1 | CS:s1 S",
    ),
    (
        "Bind with no parameter value",
        "P:s1:R1:t S | B:s1:- E S | B:s1:I0 E S | CS:s1 S",
    ),
    (
        "name parsed again while its statement still exists",
        "P:s1:R1:t B:s1:I0 E S | P:s1:R2:t B:s1:I0 E S | B:s1:I0 E S | CS:s1 S",
    ),
    (
        "statement parsed with no Describe, then bound with no Execute",
        "P:s1:R1:t DS:s1 S | P:s2:R1:t S | B:s2:I0:bt S | CS:s1 CS:s2 S",
    ),
    (
        "refused unnamed Parse drops the statement before it",
        "P:_:R1:t S | P:_:X1 S | B:_:I0 E S",
    ),
    (
        "Parse skipped behind an error leaves the statement before it",
        "P:_:R1:t S | E P:_:R2:t S | B:_:I0 E S",
    ),
    (
        "second statement over a text origin has described",
        "P:s1:R1:t DS:s1 S | P:s2:R1:t DS:s2 S | B:s2:I0 E S | CS:s1 CS:s2 S",
    ),
    ("Close of names that do not exist", "CS:s3 CP CP>p1 S"),
    (
        "statement closed while a portal is bound to it",
        "P:s1:R1:t B:s1:I0 CS:s1 E S | B:s1:I0 E S",
    ),
    (
        "refused simple Query drops the unnamed statement",
        "P:_:R1:t S | Q:X1:0 | B:_:I0 E S",
    ),
    (
        "simple read between a Parse and its Bind",
        "P:_:R1:t B:_:I0 E S | Q:R1:0 | B:_:I0 E S",
    ),
    (
        "write pipelined ahead of an unnamed prepare",
        "P:s1:W1:t B:s1:I0 E S + P:_:R1:t DS:_ S | B:_:I0 E S | CS:s1 S",
    ),
    (
        "portal bound in one group, executed in the next",
        "P:s1:R1:t B:s1:I0 S | E S | CS:s1 S",
    ),
    (
        "named portal executed after its group",
        "P:s1:R4:t B:s1:I0>p1 E:1>p1 S | E>p1 S | CS:s1 S",
    ),
    (
        "portal fetched a row at a time inside a block",
        "Q:begin | P:s1:R4:t B:s1:I0>p1 E:1>p1 S | E:1>p1 S | E>p1 S | CP>p1 S | Q:commit | CS:s1 S",
    ),
    (
        "row-limited Execute, then the rest in the same group",
        "P:_:R4:t B:_:I0 E:1 E:1 E S",
    ),
    (
        "row-limited Execute behind a Flush",
        "P:_:R4:t B:_:I0 E:2 H | E S",
    ),
    // A warm run has the cache hold the first nine rows of R5's twelve, so
    // a portal read two rows a page keeps eight and origin holds the rest.
    (
        "long portal paged through the rows the cache kept and past them",
        "Q:begin | P:s1:R5:t B:s1:I0>p1 E:2>p1 S | E:2>p1 S | E:2>p1 S | E:2>p1 S | E:2>p1 S | E:2>p1 S | E:2>p1 S | Q:commit | CS:s1 S",
    ),
    (
        "long portal read to its end past the rows the cache kept",
        "Q:begin | P:s1:R5:t B:s1:I0>p1 E:2>p1 S | E>p1 S | Q:commit | CS:s1 S",
    ),
    (
        "long portal read by an Execute that ends past the rows the cache kept",
        "Q:begin | P:s1:R5:t B:s1:I0>p1 E:2>p1 S | E:9>p1 S | E>p1 S | Q:commit | CS:s1 S",
    ),
    (
        "long portal paged in one group across the rows the cache kept",
        "Q:begin | P:s1:R5:t B:s1:I0>p1 E:2>p1 S | E:3>p1 E:3>p1 E:3>p1 S | Q:commit | CS:s1 S",
    ),
    (
        "long portal read on without waiting for its pages",
        "Q:begin | P:s1:R5:t B:s1:I0>p1 E:2>p1 S + E:2>p1 S + E>p1 S | Q:commit | CS:s1 S",
    ),
    (
        "long portal closed within the rows the cache kept",
        "Q:begin | P:s1:R5:t B:s1:I0>p1 E:2>p1 S | E:2>p1 S | CP>p1 S | Q:commit | CS:s1 S",
    ),
    (
        "long portal described, closed and bound again",
        "Q:begin | P:s1:R5:t B:s1:I0>p1 E:2>p1 S | DP>p1 S | CP>p1 S | B:s1:I1>p1 E:2>p1 S | E:2>p1 S | Q:commit | CS:s1 S",
    ),
    (
        "long portal fetched by SQL, then paged",
        "Q:begin | P:s1:R5:t B:s1:I0>p1 E:2>p1 S | Q:fetch:p1 | E:2>p1 S | Q:commit | CS:s1 S",
    ),
    (
        "long portal closed by SQL",
        "Q:begin | P:s1:R5:t B:s1:I0>p1 E:2>p1 S | Q:close:p1 | Q:commit | CS:s1 S",
    ),
    (
        "long portal paged behind a write in its block",
        "Q:begin | P:s1:R5:t B:s1:I0>p1 E:2>p1 S | Q:W1:1 | E:2>p1 S | E>p1 S | Q:commit | CS:s1 S",
    ),
    (
        "long portal in a block that fails",
        "Q:begin | P:s1:R5:t B:s1:I0>p1 E:2>p1 S | P:_:X1 S | E:2>p1 S | Q:rollback | CS:s1 S",
    ),
    (
        "long portal with a Bind that takes its name",
        "Q:begin | P:s1:R5:t B:s1:I0>p1 E:2>p1 S | B:s1:I1>p1 S | Q:rollback | CS:s1 S",
    ),
    (
        "long portal run behind its commit",
        "Q:begin | P:s1:R5:t B:s1:I0>p1 E:2>p1 S | E:2>p1 S | Q:commit + E:2>p1 S | CS:s1 S",
    ),
    (
        "long unnamed portal paged in a block opened in the same write",
        "Q:begin + P:_:R5:t B:_:I0 DP E:2 S | E:2 S | E:2 S | E:2 S | E:2 S | E S | Q:commit",
    ),
    (
        "long portal bound at a Flush, then paged",
        "Q:begin | P:_:R5:t B:_:I0>p1 DP>p1 H | E:2>p1 H | E:2>p1 H | CP>p1 S | Q:commit",
    ),
    (
        "parameter no integer parses from",
        "P:_:R1:t B:_:x E S | P:_:R1 B:_:x E S | P:_:R1:t B:_:I0 E S",
    ),
    (
        "read, write, read in a block",
        "Q:begin | P:_:R2:t B:_:I0 E S | P:_:W1:t B:_:I0 E S | P:_:R2:t B:_:I0 E S | Q:commit | P:_:R2:t B:_:I0 E S",
    ),
    (
        "read in a failed block",
        "Q:begin | Q:X1:0 | P:_:R1:t B:_:I0 E S | Q:rollback | P:_:R1:t B:_:I0 E S",
    ),
    (
        "block rolled back",
        "Q:begin | P:s1:R1:t B:s1:I0 E S | Q:rollback | B:s1:I0 E S | CS:s1 S",
    ),
    (
        "write, then a read of the same row",
        "P:_:W1:t B:_:I0 E S | P:_:R2:t B:_:I0 E S | Q:W1:0 | Q:R2:0",
    ),
    (
        "read and write in one group",
        "P:_:R1:t B:_:I0 E P:_:W1:t B:_:I0 E P:_:R1:t B:_:I1 E S",
    ),
    (
        "prepare in a block, flushed",
        "Q:begin | P:_:R1 DS:_ H | B:_:I0:bt E S | Q:commit",
    ),
    (
        "Describe of a missing statement ahead of a Parse",
        "P:s1:R1 DS:s1 S | CS:s1 S | DS:s2 P:s1:R1 S | CS:s1 S",
    ),
    (
        "unnamed statement bound after a simple query, then parsed",
        "P:_:U1:t B:_:I0 E S | Q:R2:0 | B:_:I0 E P:_:R1 S",
    ),
    (
        "Bind behind a Close of its statement still in flight",
        "P:_:R2:t S | CS:_ S + B:_:I1:b E S | P:s1:R1:t S | B:s1:I0 E S | CS:s1 S + B:s1:I0 E S",
    ),
    (
        "Close and Parse of one name in flight",
        "P:s1:R1:t B:s1:I0 E S | CS:s1 S + P:s1:R2:t B:s1:I0 E S | CS:s1 S",
    ),
    // The smallest script of each divergence a generated script found.
    (
        "synthesized Parse answers a Describe of another statement",
        "DS:s2 P:s1:R1 S | P:_:R1 E B:_:i0:b DP E B:_:i0:bt>p1 DP>p1 E>p1 S | DS:_ S",
    ),
    (
        "origin keeps an unnamed statement a cached simple query dropped",
        "P:_:R4:t B:_:I0 DP E S + B:_:I0:bb DP E P:s2:R2 S + Q:R2:0 | B:_:x:b>p1 E>p1 B:_:i1 E:1 P:_:U1:t CS:_ S | CS:s2 S",
    ),
    (
        "two result format codes for one column, named statement",
        "P:s2:R2:t S | B:s2:I1:bb DP E B:s2:I1:b E S | CS:s2 S",
    ),
    (
        "three result format codes for two columns",
        "P:_:R1:t | B:_:I1:bbb DP E B:_:i0>p1 E>p1 S",
    ),
    (
        "Bind behind a Parse origin then skips",
        "E P:_:U1 S + B:_:i1:bb>p1 S | P:_:R2 E S",
    ),
    (
        "row limit on a named statement",
        "P:s1:R2 B:s1:i0 E:1 S | CS:s1 S",
    ),
    (
        "row limit, then the whole result",
        "P:_:R3:t B:_:n1 E:1 B:_:n0 E S",
    ),
    (
        "row limit on a named portal",
        "P:_:R3 B:_:n0:b>p1 DP>p1 E:1>p1 B:_:n0 E S",
    ),
    (
        "row limit behind a pipelined begin",
        "Q:begin + P:_:R4:t B:_:I0>p1 E:2>p1 S | E:2>p1 S | Q:commit",
    ),
    (
        "Parse of one statement, Bind of another origin lacks",
        "P:_:R4 E>p1 S | P:s2:R3:t DS:_ B:_:i1:b E S | CS:s1 CS:s2 S",
    ),
    (
        "Bind behind a Close of the unnamed statement",
        "P:_:R2:t S | CS:_ S + B:_:I1:b E S",
    ),
    (
        "Parse and Describe behind a begin still in flight",
        "Q:begin + P:s2:R2:t DS:s2 S | Q:rollback | CS:s2 S",
    ),
    (
        "portal run again in a block after the cache served it, statement kept",
        "Q:begin + P:s2:R1:t S | B:s2:i0:bt E S | E S | Q:rollback | CS:s1 CS:s2 S",
    ),
    (
        "portal run again after its statement is closed",
        "Q:begin + P:s2:R1:t S | B:s2:i0:bt E S | CS:s2 S | E S | Q:rollback",
    ),
    (
        "named portal the cache served, bound again in a block",
        "Q:begin | P:s1:R1:t S | B:s1:I0>p1 E>p1 S | B:s1:I0>p1 E>p1 S | Q:rollback | CS:s1 S",
    ),
    (
        "portal the cache served, described and run again after its statement changed",
        "Q:begin | P:_:R1:t S | B:_:I0>p1 E>p1 S | P:_:R2:t S | DP>p1 E>p1 S | Q:rollback",
    ),
    (
        "Bind with more result format codes than columns",
        "P:s1:R2:t S | B:s1:I1:bb E S | CS:s1 S",
    ),
    // Captured from pgjdbc 42.7.15 and node-postgres with pg-cursor.
    (
        "pgjdbc, unnamed until the prepare threshold, then named",
        "P:_:R1:t B:_:I0 DP E S | P:_:R1:t B:_:I0 DP E S | P:s1:R1:t B:s1:I0 DP E S | B:s1:I0 E S | B:s1:I1 E S | CS:s1 S",
    ),
    (
        "pgjdbc with binary transfer",
        "P:s1:R1:t DS:s1 S | B:s1:I0:bt E S | B:s1:I1:bt E S | CS:s1 S",
    ),
    (
        "pgjdbc with autocommit off",
        "Q:begin + P:_:R1:t B:_:I0 DP E S | P:_:R1:t B:_:I0 DP E S | P:s1:T1 B:s1:- E:1 S | Q:begin + P:_:R2:t B:_:I0 DP E S | B:s1:- E:1 S | CS:s1 S",
    ),
    (
        "pgjdbc with a fetch size in a block",
        "Q:begin + P:_:R4:t B:_:I0>p1 DP>p1 E:2>p1 S | E:2>p1 S | CP>p1 P:s1:T1 B:s1:- E:1 S | CS:s1 S",
    ),
    (
        "pgjdbc, statement metadata asked for before the first execution",
        "P:_:R1:t DS:_ S | P:s1:R1:t DS:s1 S | CS:s1 P:_:R1:t B:_:I0 DP E S",
    ),
    (
        "pgjdbc batch of writes",
        "P:s1:W1:t B:s1:I0 DP E:1 B:s1:I1 DP E:1 B:s1:I0 DP E:1 S | CS:s1 S",
    ),
    (
        "node-postgres cursor read in pages",
        "P:_:R4 B:_:i0:t>p1 DP>p1 H | E:2>p1 H | E:2>p1 H | CP>p1 S",
    ),
    (
        "node-postgres cursor, first page asked for with the Bind",
        "P:_:R4 B:_:i0:t>p1 DP>p1 H + E:2>p1 H | E:2>p1 H | CP>p1 S",
    ),
    (
        "node-postgres, named statement",
        "P:s1:R1 B:s1:i0:t DP E S | B:s1:i0:t DP E S | CS:s1 S",
    ),
    (
        "asyncpg fetchrow and fetchval",
        "P:s1:R4 DS:s1 H | B:s1:I0:b E:1 S | B:s1:I1:b E:1 S | B:s1:I0:b E:1 S | CS:s1 S",
    ),
    (
        "pgjdbc with a row limit and autocommit on",
        "P:_:R4:t B:_:I0 DP E:2 S | P:_:R4:t B:_:I0 DP E:2 S | P:_:R4:t B:_:I0 DP E:3 S",
    ),
    // Found in review.
    (
        "named portal forwarded on a miss, run again after a simple read the cache served",
        "Q:begin | P:s1:R1:t S | B:s1:I1>p1 E>p1 S | Q:R1:0 | E>p1 S | Q:rollback | CS:s1 S",
    ),
    (
        "unnamed portal bound twice in a block, a hit then a miss, then used again",
        "Q:begin | P:_:R1:t S | B:_:I0 E B:_:I1 E S | DP E S | Q:rollback",
    ),
    (
        "portal Describe of a portal the unit does not bind",
        "P:_:R1:t S | B:_:I0 DP>p1 E S",
    ),
    (
        "portal Describe of another portal that exists",
        "Q:begin | P:s1:R4:t B:s1:I0>p1 E:1>p1 S | P:_:R1:t B:_:I0 DP>p1 E S | Q:rollback | CS:s1 S",
    ),
    (
        "portal Describe ahead of the Bind",
        "P:_:R1:t S | DP B:_:I0 E S",
    ),
    (
        "portal Describe between an Execute and the next Bind",
        "P:_:R1:t S | B:_:I0 E DP B:_:I1 E S",
    ),
    (
        "portal the cache served, described ahead of the unit's own Bind",
        "Q:begin | P:_:R1:t S | B:_:I0 E S | DP B:_:I1 E S | DP E S | Q:rollback",
    ),
    (
        "portal the cache served, run again ahead of the unit's own Bind",
        "Q:begin | P:_:R1:t S | B:_:I0 E S | E B:_:I0 E S | Q:rollback",
    ),
    // Found by a generated script with the read-after-write gate on.
    (
        "settings probe behind a group that fails its block",
        "Q:begin + P:_:W1 E S | DS:_ S | Q:rollback",
    ),
    // A setting changed inside a block has the proxy probe there.
    (
        "unnamed portal read in parts around a settings change in a block",
        "Q:begin | P:_:R4:t B:_:I0 E:1 S | P:s1:G1:t B:s1:I0>p1 E>p1 S | E:1 S | E S | Q:commit | CS:s1 S",
    ),
    (
        "unnamed statement described after a settings change and a failure in a block",
        "Q:begin | P:_:W1 S | P:s1:G1:t B:s1:I0>p1 E>p1 S | P:s2:X1 S | DS:_ S | Q:rollback | CS:s1 S",
    ),
    (
        "named portal read in parts around a settings change in a block",
        "Q:begin | P:s1:R4:t B:s1:I0>p1 E:1>p1 S | Q:G1:0 | E:1>p1 S | E>p1 S | Q:commit | CS:s1 S",
    ),
    (
        "settings change with reads pipelined behind it in a block",
        "Q:begin + Q:G1:0 + Q:R1:0 + P:_:R2:t B:_:I1 E S | Q:R1:0 | Q:commit",
    ),
    // Found by a generated script: a statement the proxy prepares again in
    // a group whose first frame fails, used by the group pipelined behind.
    (
        "unnamed statement used behind a group that fails ahead of its use",
        "P:s1:R1:t S | P:_:R4 E S | B:s1:-:bt E B:_:i0:b>p1 E>p1 B:s1:i1 E S + B:_:I0:bb S | CS:s1 S",
    ),
    (
        "statement the cache answered, used behind a group that fails ahead of its use",
        "P:s2:R2:t S | P:s1:R1:t B:s1:I0 E S | B:s2:-:bt E B:s1:I0 E S + B:s1:I1:bbb E S | CS:s1 CS:s2 S",
    ), // The same, with the failing frame flushed ahead: the group is already
    // being skipped when the proxy's Parse is written.
    (
        "unnamed statement used behind a group that failed before its use was written",
        "P:s1:R1:t S | P:_:R4 E S | B:s1:-:bt E H + B:_:i0:b>p1 E>p1 S + B:_:I0:bb S | CS:s1 S",
    ),
    (
        "statement the cache answered, used behind a group that failed before its use was written",
        "P:s2:R2:t S | P:s1:R1:t B:s1:I0 E S | B:s2:-:bt E H + B:s1:I0 E S + B:s1:I1:bbb E S | CS:s1 CS:s2 S",
    ),
    // A simple Query of several statements.
    (
        "settings sent as one Query, reads behind it",
        "Q:batch:set | Q:R1:0 | P:_:R2:t B:_:I0 E S | Q:batch:set + Q:R1:0",
    ),
    (
        "block opened by a Query that also sets, reads in it",
        "Q:batch:begin | Q:R1:0 | P:_:R2:t B:_:I0 E S | Q:commit | Q:R1:0",
    ),
    (
        "block opened by a Query that also sets, reads pipelined behind it",
        "Q:batch:begin + Q:R1:0 + P:_:R2:t B:_:I0 E S | Q:rollback | Q:R1:0",
    ),
    (
        "write sent in one Query with another statement, read behind it",
        "Q:batch:touch:0 | Q:R2:0 | Q:batch:touch:0 + Q:R2:0 + P:_:R1:t B:_:I1 E S",
    ),
    (
        "whole block in one Query, inside a block and outside one",
        "Q:batch:block | Q:R1:0 | Q:begin | Q:R1:0 | Q:batch:block | Q:R1:0 | Q:batch:block + Q:R2:0",
    ),
    // Transaction control behind a setting in one request (PGC-697).
    (
        "setting ahead of BEGIN in one Query, reads in the block",
        "Q:batch:setbegin | Q:R1:0 | P:_:R2:t B:_:I0 E S | Q:rollback | Q:R1:0",
    ),
    (
        "setting ahead of BEGIN in one Query, reads pipelined behind it",
        "Q:batch:setbegin + Q:R1:0 + P:_:R2:t B:_:I0 E S | Q:commit | Q:R1:0",
    ),
    (
        "setting ahead of ROLLBACK in one Query, outside a block and inside one",
        "Q:batch:setrollback | Q:R1:0 | Q:begin | Q:R1:0 | Q:batch:setrollback + Q:R1:0",
    ),
    (
        "setting and BEGIN in one group, reads in the block",
        "P:_:G1:t B:_:I0 E P:_:T0 B:_:- E S | Q:R1:0 | P:_:R2:t B:_:I0 E S | Q:commit | Q:R1:0",
    ),
    (
        "setting, Flush and BEGIN in one group, reads pipelined behind it",
        "P:_:G1:t B:_:I0 E H + P:_:T0 B:_:- E S + Q:R1:0 | Q:rollback | Q:R1:0",
    ),
    (
        "setting and COMMIT in one group, outside a block and inside one",
        "P:_:G1:t B:_:I0 E P:_:T1 B:_:- E S | Q:R1:0 | Q:begin | P:_:G1:t B:_:I0 E P:_:T1 B:_:- E S + Q:R1:0",
    ),
    (
        "second BEGIN in one group, behind a setting",
        "P:_:T0 B:_:- E P:_:G1:t B:_:I0 E P:_:T0 B:_:- E S | Q:R1:0 | P:_:R2:t B:_:I0 E S | Q:rollback | Q:R1:0",
    ),
    (
        "BEGIN sent into the block a Query opened behind a setting",
        "Q:batch:setbegin | Q:begin | Q:R1:0 | P:_:R2:t B:_:I0 E S | Q:commit | Q:R1:0",
    ),
    (
        "setting ahead of BEGIN in one Query, behind a COMMIT not yet answered",
        "Q:begin | Q:R1:0 | Q:commit + Q:batch:setbegin + Q:R1:0 | P:_:R2:t B:_:I0 E S | Q:rollback | Q:R1:0",
    ),
    (
        "setting and BEGIN in one group, behind a COMMIT not yet answered",
        "Q:begin | Q:commit + P:_:G1:t B:_:I0 E P:_:T0 B:_:- E S + Q:R1:0 | Q:commit | Q:R1:0",
    ),
    // A portal read in pages inside a block, which the cache stores and
    // answers the later pages of.
    (
        "stored portal read a row at a time past its end",
        "Q:begin | P:s1:R4:t B:s1:I0>p1 E:1>p1 S | E:1>p1 S | E:1>p1 S | E:1>p1 S | Q:commit | CS:s1 S",
    ),
    (
        "stored portal described, then read to its end, in one group",
        "Q:begin | P:s1:R4:t B:s1:I0>p1 E:1>p1 S | DP>p1 E:1>p1 E>p1 S | Q:commit | CS:s1 S",
    ),
    (
        "stored portal read behind a write in one group",
        "Q:begin | P:s1:R4:t B:s1:I0>p1 E:1>p1 S | P:_:W1:t B:_:I0 E E:1>p1 S | Q:rollback | CS:s1 S",
    ),
    (
        "stored portal read behind a statement origin refuses",
        "Q:begin | P:s1:R4:t B:s1:I0>p1 E:1>p1 S | P:_:X1:t B:_:I0 E E:1>p1 S | Q:rollback | CS:s1 S",
    ),
    (
        "stored portal read behind a Parse in one group",
        "Q:begin | P:s1:R4:t B:s1:I0>p1 E:1>p1 S | P:s2:R1 E:1>p1 S | Q:commit | CS:s1 CS:s2 S",
    ),
    (
        "stored portal read over a Flush",
        "Q:begin | P:s1:R4:t B:s1:I0>p1 E:1>p1 S | E:1>p1 H | E>p1 S | Q:commit | CS:s1 S",
    ),
    (
        "stored portal closed, then run",
        "Q:begin | P:s1:R4:t B:s1:I0>p1 E:1>p1 S | CP>p1 S | E>p1 S | Q:rollback | CS:s1 S",
    ),
    (
        "stored portal bound again by name",
        "Q:begin | P:s1:R4:t B:s1:I0>p1 E:1>p1 S | B:s1:I0>p1 E>p1 S | Q:rollback | CS:s1 S",
    ),
    (
        "two stored portals read in turn",
        "Q:begin | P:s1:R4:t B:s1:I0>p1 E:1>p1 B:s1:I0 E:1 S | E:1>p1 E:1 E>p1 E S | Q:commit | CS:s1 S",
    ),
    (
        "stored portal fetched with SQL, then run",
        "Q:begin | P:s1:R4:t B:s1:I0>p1 E:1>p1 S | Q:fetch:p1 | E>p1 S | Q:rollback | CS:s1 S",
    ),
    (
        "stored portal closed with SQL",
        "Q:begin | P:s1:R4:t B:s1:I0>p1 E:1>p1 S | Q:close:p1 | E>p1 S | Q:rollback | CS:s1 S",
    ),
    (
        "stored portal used in a failed block",
        "Q:begin | P:s1:R4:t B:s1:I0>p1 E:1>p1 S | Q:X1:0 | E>p1 S | Q:rollback | CS:s1 S",
    ),
    // A portal bound in a round trip of its own, which the cache stores at
    // the Bind and answers the pages of.
    (
        "cursor read in pages outside a block, stored at its Bind",
        "P:_:R4 B:_:i0:t>p1 DP>p1 H | E:2>p1 H | E:2>p1 H | E:2>p1 H | CP>p1 S",
    ),
    (
        "cursor read in pages inside a block, described between pages",
        "Q:begin | P:_:R4 B:_:i0:t>p1 DP>p1 H | E:2>p1 H | DP>p1 E>p1 H | CP>p1 S | Q:commit",
    ),
    (
        "portal bound behind its own Sync in a block, read in pages",
        "Q:begin | P:s1:R4:t S | B:s1:I0>p1 S | E:2>p1 S | E:2>p1 S | E:2>p1 S | CP>p1 S | Q:commit | CS:s1 S",
    ),
    (
        "cursor stored at its Bind, ended by a Sync, then run",
        "P:_:R4 B:_:i0:t>p1 DP>p1 H | E:1>p1 H | S | E>p1 S",
    ),
    (
        "portal stored at its Bind in a block, fetched with SQL before any Execute",
        "Q:begin | P:s1:R4:t S | B:s1:I0>p1 S | Q:fetch:p1 | E>p1 S | Q:rollback | CS:s1 S",
    ),
];

/// How a shape's flights are replayed.
pub(crate) const SHAPE_HEADERS: &[&str] = &["cold x1", "warm x1", "cold x3", "warm x3"];

/// SplitMix64: small, seedable and the same on every platform, so a seed
/// names one script.
pub(crate) struct Rng(u64);

impl Rng {
    pub(crate) fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }

    /// An index into something `len` long.
    fn index(&mut self, len: usize) -> usize {
        usize::try_from(self.below(len.max(1) as u64)).unwrap_or(0)
    }

    /// A count below `bound`.
    fn small(&mut self, bound: u8) -> u8 {
        u8::try_from(self.below(u64::from(bound.max(1)))).unwrap_or(0)
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }

    /// One of `choices`, each weighted by its count.
    fn weighted<T: Copy>(&mut self, choices: &[(u64, T)]) -> T {
        let total: u64 = choices.iter().map(|(weight, _)| weight).sum();
        let mut pick = self.below(total);
        for (weight, choice) in choices {
            if pick < *weight {
                return *choice;
            }
            pick -= weight;
        }
        choices[0].1
    }
}

/// A script under construction, with what the client believes each name
/// holds, so most Binds target a statement that exists.
struct Builder<'a> {
    rng: &'a mut Rng,
    statements: HashMap<Name, Sql>,
    flights: Vec<Flight>,
    current: Flight,
    /// The client believes a transaction block is open.
    in_block: bool,
    /// The script opened a block at some point.
    began: bool,
}

impl Builder<'_> {
    fn name_any(&mut self) -> Name {
        self.rng
            .weighted(&[(50, Name::Unnamed), (25, Name::S1), (25, Name::S2)])
    }

    /// A name the client has parsed, most of the time.
    fn name_known(&mut self) -> Name {
        let mut known: Vec<Name> = self.statements.keys().copied().collect();
        known.sort_by_key(|name| name.as_str());
        if known.is_empty() || self.rng.chance(10) {
            return self.name_any();
        }
        known[self.rng.index(known.len())]
    }

    fn slot(&mut self) -> u8 {
        self.rng.small(SLOTS)
    }

    fn portal(&mut self) -> Portal {
        self.rng
            .weighted(&[(85, Portal::Unnamed), (15, Portal::P1)])
    }

    fn max_rows(&mut self) -> u32 {
        self.rng.weighted(&[(88, 0), (8, 1), (4, 2)])
    }

    fn parse_push(&mut self) {
        let name = self.name_any();
        let sql = self.rng.weighted(&[
            (28, Sql::NameById),
            (20, Sql::QuantityById),
            (15, Sql::IdByName),
            (10, Sql::IdsFrom),
            (10, Sql::Arithmetic),
            (9, Sql::Touch),
            (8, Sql::Invalid),
            (4, Sql::Setting),
        ]);
        self.statements.insert(name, sql);
        self.current.messages.push(Message::Parse {
            name,
            sql,
            typed: self.rng.chance(50),
        });
    }

    fn bind_push(&mut self) {
        let name = self.name_known();
        let sql = self.statements.get(&name).copied();
        let slot = self.slot();
        let parameter = match sql {
            _ if self.rng.chance(4) => Parameter::None,
            _ if self.rng.chance(3) => Parameter::Invalid,
            Some(Sql::IdByName) => Parameter::Name(slot),
            _ if self.rng.chance(50) => Parameter::IntBinary(slot),
            _ => Parameter::IntText(slot),
        };
        let columns = sql.map_or(1, Sql::column_count);
        let result_formats = match self.rng.below(100) {
            0..40 => Vec::new(),
            40..60 => vec![1],
            60..70 => vec![0],
            70..95 => (0..columns)
                .map(|column| i16::from(column % 2 == 0))
                .collect(),
            // One code too many: origin refuses the Bind.
            _ => vec![1; columns + 1],
        };
        let portal = self.portal();
        self.current.messages.push(Message::Bind {
            name,
            portal,
            parameter,
            result_formats,
        });
        // A Describe of the portal just bound, or now and then of the other.
        let described = match (self.rng.below(100), portal) {
            (0..22, portal) => Some(portal),
            (22..25, Portal::Unnamed) => Some(Portal::P1),
            (22..25, Portal::P1) => Some(Portal::Unnamed),
            _ => None,
        };
        if let Some(described) = described {
            self.current
                .messages
                .push(Message::DescribePortal(described));
        }
        if self.rng.chance(95) {
            let max_rows = self.max_rows();
            self.current
                .messages
                .push(Message::Execute { portal, max_rows });
        }
    }

    /// End the write here; the next one is pipelined some of the time.
    fn flight_end(&mut self) {
        let pipelined = self.rng.chance(30);
        let ended = std::mem::replace(
            &mut self.current,
            Flight {
                pipelined,
                messages: Vec::new(),
            },
        );
        self.flights.push(ended);
    }

    fn query_push(&mut self) {
        let query = match self.rng.below(100) {
            0..27 => SimpleQuery::One,
            27..35 => SimpleQuery::Batch(self.batch()),
            35..80 => {
                let sql = self.rng.weighted(&[
                    (4, Sql::NameById),
                    (4, Sql::QuantityById),
                    (2, Sql::Touch),
                    (1, Sql::Invalid),
                    (1, Sql::Setting),
                ]);
                SimpleQuery::Statement(sql, self.slot())
            }
            80..90 => {
                self.in_block = false;
                SimpleQuery::Commit
            }
            _ => {
                self.in_block = false;
                SimpleQuery::Rollback
            }
        };
        self.current.messages.push(Message::Query(query));
        self.flight_end();
    }

    /// A simple Query of several statements.
    fn batch(&mut self) -> Batch {
        match self.rng.below(100) {
            0..30 => Batch::Setting,
            30..50 => {
                self.in_block = true;
                self.began = true;
                Batch::BeginSetting
            }
            50..62 => {
                self.in_block = false;
                Batch::Block
            }
            62..74 => {
                self.in_block = true;
                self.began = true;
                Batch::SettingBegin
            }
            74..84 => {
                self.in_block = false;
                Batch::SettingRollback
            }
            _ => Batch::Touch(self.slot()),
        }
    }

    /// A named statement the client has parsed, most of the time.
    fn name_named(&mut self) -> Name {
        match self.name_known() {
            Name::Unnamed => self.rng.weighted(&[(60, Name::S1), (40, Name::S2)]),
            name @ (Name::S1 | Name::S2 | Name::S3) => name,
        }
    }

    /// SQL that names a statement or a portal, where a message would.
    fn session_sql_push(&mut self) {
        let sql = match self.rng.below(100) {
            0..25 => {
                let name = self.name_named();
                self.statements.remove(&name);
                SessionSql::Deallocate(name)
            }
            25..35 => {
                self.statements.retain(|name, _| *name == Name::Unnamed);
                SessionSql::DeallocateAll
            }
            35..43 => {
                self.statements.retain(|name, _| *name == Name::Unnamed);
                SessionSql::DiscardAll
            }
            43..63 => SessionSql::Execute(self.name_named(), self.slot()),
            63..73 => SessionSql::Prepare(self.name_named()),
            73..83 => SessionSql::Fetch,
            83..93 => SessionSql::ClosePortal,
            _ => SessionSql::CloseAll,
        };
        self.current
            .messages
            .push(Message::Query(SimpleQuery::Session(sql)));
        self.flight_end();
    }

    /// One group of messages up to its Sync, perhaps flushed or split across
    /// writes on the way; or one simple Query.
    fn group_push(&mut self) {
        if !self.in_block && self.rng.chance(8) {
            self.in_block = true;
            self.began = true;
            self.current
                .messages
                .push(Message::Query(SimpleQuery::Begin));
            self.flight_end();
            return;
        }
        if self.in_block && self.rng.chance(25) {
            let query = if self.rng.chance(60) {
                SimpleQuery::Commit
            } else {
                SimpleQuery::Rollback
            };
            self.in_block = false;
            self.current.messages.push(Message::Query(query));
            self.flight_end();
            return;
        }
        if self.rng.chance(10) {
            self.query_push();
            return;
        }
        if self.rng.chance(7) {
            self.session_sql_push();
            return;
        }
        for _ in 0..1 + self.rng.below(4) {
            match self.rng.below(100) {
                0..30 => self.parse_push(),
                30..43 => {
                    let name = self.name_known();
                    self.current.messages.push(Message::DescribeStatement(name));
                }
                // A portal Describe on its own: of whatever the name holds.
                43..45 => {
                    let portal = self.portal();
                    self.current.messages.push(Message::DescribePortal(portal));
                }
                45..80 => self.bind_push(),
                80..85 => {
                    let (portal, max_rows) = (self.portal(), self.max_rows());
                    self.current
                        .messages
                        .push(Message::Execute { portal, max_rows });
                }
                85..90 => {
                    let name = self.name_known();
                    self.statements.remove(&name);
                    self.current.messages.push(Message::CloseStatement(name));
                }
                90..92 => {
                    let portal = self.portal();
                    self.current.messages.push(Message::ClosePortal(portal));
                }
                92..97 => {
                    self.current.messages.push(Message::Flush);
                    self.flight_end();
                }
                _ => self.flight_end(),
            }
        }
        self.current.messages.push(Message::Sync);
        self.flight_end();
    }
}

/// What every generated script ends with: each name described and bound with
/// no Parse, so a name the proxy and origin disagree about shows; then any
/// block ended and the named statements closed, so the next pass starts
/// afresh.
fn epilogue_flights(began: bool) -> Vec<Flight> {
    let mut flights = Vec::new();
    for name in [Name::Unnamed, Name::S1, Name::S2] {
        flights.push(Flight {
            pipelined: false,
            messages: vec![Message::DescribeStatement(name), Message::Sync],
        });
        flights.push(Flight {
            pipelined: false,
            messages: vec![
                Message::Bind {
                    name,
                    portal: Portal::Unnamed,
                    parameter: Parameter::IntText(0),
                    result_formats: Vec::new(),
                },
                Message::execute(),
                Message::Sync,
            ],
        });
    }
    if began {
        flights.push(Flight {
            pipelined: false,
            messages: vec![Message::Query(SimpleQuery::Rollback)],
        });
    }
    flights.push(Flight {
        pipelined: false,
        messages: vec![
            Message::CloseStatement(Name::S1),
            Message::CloseStatement(Name::S2),
            Message::Sync,
        ],
    });
    flights
}

/// The script `seed` names.
pub(crate) fn script_generate(seed: u64) -> Script {
    let mut rng = Rng::new(seed);
    let warm = rng.chance(35);
    let passes = 1 + rng.small(3);
    let groups = 1 + rng.below(5);
    let mut builder = Builder {
        rng: &mut rng,
        statements: HashMap::new(),
        flights: Vec::new(),
        current: Flight {
            pipelined: false,
            messages: Vec::new(),
        },
        in_block: false,
        began: false,
    };
    for _ in 0..groups {
        builder.group_push();
    }
    let began = builder.began;
    let mut flights = builder.flights;
    flights.extend(epilogue_flights(began));
    Script {
        warm,
        passes,
        flights,
    }
    .normalized()
}

#[test]
fn test_client_shapes_parse() {
    for (label, flights) in CLIENT_SHAPES {
        for header in SHAPE_HEADERS {
            let text = format!("{header}: {flights}");
            let script: Script = text
                .parse()
                .unwrap_or_else(|error| panic!("{label}: {error}"));
            assert_eq!(script.to_string(), text, "{label}");
        }
    }
}

#[test]
fn test_a_seed_names_one_script() {
    for seed in 0..200 {
        let script = script_generate(seed);
        assert_eq!(script, script_generate(seed));
        let text = script.to_string();
        assert_eq!(text.parse::<Script>().as_ref(), Ok(&script), "{text}");
    }
}
