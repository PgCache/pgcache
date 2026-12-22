# Extended-protocol unit walkthrough

Traces one read, prepared in one write and executed in the next, through the exchange queue, the session and the unit plan: first cold, then warm. Mirrored by `test_unnamed_statement_described_before_a_flush_hits` in `tests/unnamed_statement_test.rs`.

Decision behind the structure: ADR-075.

## Vocabulary

- **Flush point**: a Flush, a Sync or a simple Query. Origin owes no reply to an extended-protocol frame until one arrives.
- **Unit**: the frames a client sends between two flush points (`proxy/connection/unit.rs`). Planned once, at its end.
- **Group**: the units up to and including a Sync. Origin's ReadyForQuery ends it.
- **Exchange**: one write to origin and the replies it is owed, in wire order (`proxy/exchange.rs`). Each expected reply has an audience, the client or the proxy, and an effect applied when it arrives.
- **At rest**: no exchange holds part of an open group on origin.
- **Session**: the statements and portals that exist (`proxy/connection/session.rs`). A statement is `Received` (Parse read, unanswered), `Proposed` (Parse on the wire), `Present` (origin holds it) or `Absent` (accepted, not on origin).
- **Plan**: the ordered rules in `proxy/connection/plan.rs`. First match wins.

## The client

Bun SQL, postgres.js and asyncpg send a parameterized read on the unnamed statement in two writes when they need the statement described first:

```
write 1:  Parse("", "select id, name from items where id = $1")  Describe(S, "")  Flush
          (waits for ParseComplete, ParameterDescription, RowDescription)
write 2:  Bind("", "", [1])  Execute("", 0)  Sync
```

That is two units in one group. `items` is cacheable and nothing about the read is cached yet.

## Cold: unit 1, `Parse Describe Flush`

Frames accumulate in the unit untouched until the Flush arrives. Then:

1. Rule 1, failed group: no.
2. Rule 2, a name waiting on origin: no exchange is outstanding, so nothing can be waiting.
3. Rule 3, a portal whose result the cache stored: the session holds none.
4. The unit is read against the session. The Parse proposes statement **A**, state `Received`. The name `""` still resolves to whatever it did before. The Describe is recorded against A.
5. Rule 4, origin holds part of the group: no, origin is at rest.
6. Rule 5, answer locally: the Parse is of a cacheable read and the Describe is of A, but the describe cache has nothing for this SQL. No.
7. Rule 7, statements only at a Flush: yes. The frames go to origin followed by a Sync the proxy adds in place of the client's Flush.

The write pushes one exchange:

```
frames, ended by the proxy's Sync
  ParseComplete          audience client   effect: A answered
  StatementDescription   audience client   effect: describe A, store the description
  ReadyForQuery          swallowed
```

A becomes `Proposed`. The connection stops reading the client until this exchange is answered: a unit arriving now could name `""`, and what that name means is origin's to decide.

Origin replies `1 t T Z`. Each message is matched to the head exchange by position. `1` is relayed and applies its effect: A is `Present`, and `""` now resolves to A. `t T` are relayed, kept on A, and stored in the describe cache under the SQL and the declared parameter types. `Z` belongs to the proxy's Sync and is dropped. The exchange queue is empty and origin is at rest, with its group closed. The client's group is still open: it has not sent a Sync.

Had the Flush been forwarded as it was, origin would be holding an open group, and rule 4 would send unit 2 after it. That was the defect: the Execute never reached the cache.

## Cold: unit 2, `Bind Execute Sync`

1. Rules 1 to 3: no.
2. Read against the session: the Bind creates portal `""` on A with its parameter values and keeps the Bind frame. The Execute is sealed as an entry with a cache candidate: A is a cacheable read, the entry binds the portal it runs, and there is no row limit.
3. Rule 4: origin is at rest. Rule 5: there is an Execute, so no.
4. Rule 6, cache batch at a Sync: every Execute is certain. A is `Present`, not `Proposed`, so the statement the candidate was built from is the one origin has. One cache slot is reserved in the egress queue.

The cache has no entry: it registers the read and answers Forward. The unit goes to origin as `Bind Execute Sync`. A is `Present`, so no Parse is sent ahead. The exchange expects `BindComplete`, `ExecuteResult` and the ReadyForQuery, all for the client. Origin's `2 D C Z` is relayed. The idle `Z` clears the portal.

Origin saw: `P D S`, then `B E S`. The client saw exactly what origin sends for `P D H`, `B E S`.

## Warm: unit 1 again

The client sends the same two writes. The cache entry is now populated.

1. Read against the session: the Parse proposes statement **B**, `Received`. `""` still resolves to A.
2. Rule 5, answer locally: the describe cache has this SQL. The connection is outside a transaction block and no reply on its way can change the status. Yes.

The proxy queues `1 t T` as a synthesized slot, copies the stored description onto B, and records the Parse as accepted locally: B is `Absent`, and `""` resolves to B instead of A. Nothing is written to origin. Origin's unnamed slot still holds A, which the session records separately from what the client's name means.

## Warm: unit 2 again

1. Read against the session: portal `""` on B, one entry with a candidate.
2. Rule 6: B is `Absent`, which is settled; only `Proposed` is not. Cache batch.

The cache has the entry and serves it: BindComplete, the rows, CommandComplete and ReadyForQuery go to the client from the cache. The portal is marked as one only the proxy has run. The idle ReadyForQuery clears it.

Origin saw nothing for either unit.

## What would change the plan

- **The entry is invalidated before unit 2.** The cache answers Forward. B is `Absent`, so the Parse frame kept on B is sent ahead of the Bind on the proxy's account, its ParseComplete swallowed, and B becomes `Present`.
- **The client pipelines unit 2 behind unit 1 on the cold path.** Unit 2 names `""` while A's Parse is unanswered. Rule 2 holds the unit until origin answers, then plans it as above.
- **The connection is inside a transaction block.** Rule 5 does not apply, since a statement parsed in a block resolves against the block's snapshot. Unit 1 goes to origin under rule 7 each time; unit 2 is still offered to the cache.
- **The Execute carries a row limit.** Rule 6 still applies. Outside a block the Sync ends the portal: the cache reads at most that many rows and ends with PortalSuspended when it sends that many, as origin does. Inside a block the portal outlives the Sync: the cache also stores the rest of the result, the session keeps the portal as one the cache stored, and its later Executes are answered from the stored rows under rule 3 (ADR-076).
- **Unit 1 also carries the Bind** (`Parse Bind Describe Flush`, then `Execute Sync`). Rule 7 does not apply, because a Sync would destroy the portal. Rule 6 does: no frame of the unit runs the portal, so the cache stores the whole result at the Bind and answers the Parse, the Bind and the portal Describe, and the session keeps the portal as one the cache stored. Unit 2's Execute is answered from the stored rows under rule 3 (ADR-076). Only cursor and stream APIs send this, with a row limit.
