# ADR-075: Extended protocol as exchanges, a session and one plan per unit

## Status
Accepted. Amends ADR-005 (connection state and lifecycle) and ADR-055 (where a probe's position is recorded).

## Context
ADR-005 handled the extended protocol frame by frame. Each Parse, Bind, Describe, Execute and Close updated the connection's statement and portal maps and nudged a buffer as it arrived, and the decision to answer locally, ask the cache or forward was spread across those handlers. Origin's replies were matched to requests by per-batch counters and by what the connection happened to be waiting for.

Three kinds of defect kept coming out of that shape. Replies reached the wrong request when a client pipelined (a prepare receiving an earlier batch's descriptions). The proxy's idea of what statements exist ran ahead of origin's: a name was rebound when its Parse arrived, so a Parse origin later refused, or skipped behind an error, left the proxy serving a statement origin did not have. And a batch split across a Flush lost its place: the frames before the Flush went to origin, the Execute after it could not be offered to the cache, and reads sent that way by Bun, postgres.js and asyncpg never hit.

Fixing these one at a time added a special case each. A differential harness that replays scripts against origin and through the proxy showed the cases were not independent: 14 of 420 scripts still diverged after the individual fixes.

## Decision
Extended-protocol handling rests on three components, each owning one question.

- **Exchange queue: what is on origin's socket, and who each reply is for.** Every write to origin that expects a reply pushes an exchange in wire order: a run of extended frames with one expected reply per frame, a stream that runs to its ReadyForQuery, or a probe. An expected reply records its audience, the client or the proxy, and what it changes when it arrives. Origin messages are matched to the oldest exchange by position. After an ErrorResponse the queue voids what origin will skip. Probes take their position here; the egress queue keeps only the order of client-bound responses.
- **Session: what exists.** A statement is an object, not a name. A Parse proposes one, and the name moves to it only when the Parse is answered, by origin's ParseComplete or by the proxy from a stored description. Each statement records whether origin holds it, so one that origin lacks is sent just ahead of the first frame that needs it: if origin refuses it, the client's error falls where origin would have raised it. A portal records its Bind and whether only the proxy has it.
- **Unit plan: what to do with what the client sent.** Origin owes nothing until a Flush or a Sync, so the proxy decides nothing until then either. Frames between two flush points are one unit, read against the session and planned once by an ordered rule list: discard a failed group; wait when the unit names a statement whose Parse or Close is unanswered, the client's or a Parse the proxy sent for a statement origin lacked, which origin skips if the group it went in fails, or uses a portal only the proxy holds while origin owes a reply; follow origin when it already holds part of the group; answer locally; serve from the cache at a Sync, or store the result of a Bind no frame runs (ADR-076); send statement-only frames at a Flush with a Sync of the proxy's own, so origin is at rest for the next unit; otherwise forward.

A simple Query ends a unit as a Sync does; when it is forwarded it is a stream exchange.

The proxy ends a group with its own ReadyForQuery only when no reply still on its way can change the transaction status it would report.

A portal the cache ran is unknown to origin. When a later frame uses it, the proxy first binds and runs it at origin under a private statement name and discards the replies. Such a portal lasts as long as origin's transaction would keep it, and only origin's reply says whether that ended: a unit that uses one is read once the replies on their way have arrived.

SQL names the same statements and portals as the protocol, so a statement's classification carries what it names. `DEALLOCATE` and `DISCARD ALL` are a Close that a CommandComplete answers: the name is unsettled while one is on the wire and goes when origin has run it. `CLOSE` drops a portal when it is read, as the protocol's Close does. A statement or portal SQL names that origin lacks is brought there first; ahead of a simple Query this takes a group of the proxy's own, whose failure is not the client's. A name `PREPARE` may have taken is origin's to answer for until origin shows it free.

## Rationale
- **Position, not timing.** Origin answers in the order it was written to. Recording each write's place and audience makes reply routing exact under any pipelining depth, and lets the proxy put frames of its own on the wire without the client seeing their replies.
- **The session can only claim what has been answered.** Deferring a name's rebinding to the answer removes the window in which the proxy and origin disagree about what a name means. Where the answer is still on its way, the plan waits for it instead of guessing.
- **Flush points are the only places origin commits to anything.** Planning at them, with the whole unit in hand, replaces per-frame decisions that had to be revised when a later frame arrived.
- **Ending origin's group at a Flush keeps the cache reachable.** With origin at rest after a prepare, the Bind and Execute that follow are a unit of their own and can be served.
- **SQL closes as the protocol closes.** Reading `DEALLOCATE` as a Close by another route reuses the wait a unit already makes behind an unanswered Close, and leaves the session exact when origin refuses the statement.
- **Origin's behaviour is the specification.** The harness compares every reply byte for byte against origin for fixed client shapes and generated scripts, so a rule is kept only if origin agrees with it.

## Consequences

### Positive
- The harness reports no divergence over 284 client-shape scripts and 4,000 generated ones.
- Reads prepared and executed across a Flush are served from the cache.
- Pipelined clients get each reply on the request that asked for it.
- A row-limited Execute whose group ends at a Sync outside a transaction block is answered by the cache, its first rows then PortalSuspended as origin sends them: the Sync ends the portal. Inside a block the cache also stores the rest and answers the portal's later Executes (ADR-076). Behind a Flush it goes to origin, as do a portal used twice and a wrong result-format count.
- Read-only throughput and CPU per transaction are unchanged; the write mixes are within measurement noise.

### Negative
- While a unit waits on an unanswered Parse or Close, on the replies ahead of a portal the cache ran, or a Sync the proxy added is unanswered, the connection stops reading the client until origin answers.
- Reusing a portal the cache served costs one extra execution at origin.
- A value the cache accepts in a Bind and origin would refuse is still served; the harness's invalid-value shapes bound this gap but do not close it.
- Bringing a statement to origin for a `DEALLOCATE` costs a Parse there, and if origin can no longer prepare it the `DEALLOCATE` is refused.
- SQL that names a portal the cache ran, sent as Parse, Bind and Execute behind an unanswered statement, is answered by origin without the portal.
- A cursor `DECLARE` opens, and a statement or portal closed inside a function, a `DO` block or a multi-statement Query, are not reflected in the session.

## Implementation Notes
`proxy/exchange.rs` is the exchange queue; `proxy/connection/session.rs` the session; `proxy/connection/unit.rs` and `plan.rs` the unit and its rules; `proxy/connection/origin.rs` every origin write and reply; `proxy/connection/session_sql.rs` what SQL names. The harness is `tests/protocol_differential/`; set `PGCACHE_DIFFERENTIAL_COUNT` to widen the generated run. Worked example: [docs/walkthroughs/extended-protocol-unit.md](../docs/walkthroughs/extended-protocol-unit.md).

A Bind sent ahead of a Flush with its Execute after it is stored by the cache at the Bind, and the Executes after it are answered from the stored rows (ADR-076). Captures of pgjdbc and node-postgres, and the send paths of eleven other drivers, show only cursor and stream APIs sending that shape, always with a row limit.
