# ADR-077: The first rows of a portal the cache holds part of, the rest from origin

## Status
Accepted. Amends ADR-076 (results the cache holds part of, or over the row cap) and ADR-060 (the rows a kept read loads).

## Context
ADR-076 stores the whole result of a portal that outlives its Sync, which needs the whole result in the cache. A query first read by a cursor would have to be loaded whole to answer a client that usually reads a few pages and closes the portal, and a result over `portal_snapshot_max_rows` is not answered from the cache at all. A cursor must never fail because of how much the cache holds, so holding less needs somewhere else to read the rest from.

Origin is that place: it can hold a portal over the same query for as long as the block lasts. Two things stand in the way. The rows the cache kept and the rows origin's portal gives must be one result, and the cache reads at a different moment than origin binds. And a query whose order leaves rows tied can return them in another order on origin, so "the first N rows" would not name the same rows on both sides.

A whole snapshot has one source and needs nothing of origin. Kept rows have two, which must be shown to be one result before the client reads a row, and that can be shown only while origin is quiet around its Bind. The two are therefore not alternatives for the same result: kept rows are for what the cache cannot store whole.

Reading a further range into the snapshot table on demand was weighed and dropped: each range is another read of the cache at a later state, the fault ADR-076 rejected OFFSET paging for. Keeping the cache-database portal open was rejected in ADR-076 and nothing has changed there.

## Decision
The snapshot keeps what the cache holds, and origin's portal covers only what it does not. A result the cache holds whole, within the row cap, is stored whole as ADR-076 has it. Of a result the entry holds only the first rows of, or one that outgrew the row cap, a kept read of a totally ordered query inside a block stores the first rows, and origin holds a portal for the rest.

- **Which requests.** A request ADR-076 keeps, dispatched inside a block as the only cache slot of its unit, over a query whose order is total: a plain projection whose ORDER BY names every primary-key column of every table it reads. And an entry that cannot give the result whole: it was loaded only as far as the rows kept, or it carries ADR-076's over-cap mark, whose reads this route answers where they were forwarded. A read served from the query's materialized view, a slot in a batch of several, and a kept read outside a block store the whole result as ADR-076 has it.
- **How many rows.** Four pages of the first Execute's row limit, or 1,000 rows for a Bind no frame runs, and never more than `portal_snapshot_max_rows`.
- **The serve** writes one row more than it keeps. No more than the kept rows came back: the result is whole, and ADR-076 applies unchanged. One more did: nothing is sent to the client, and the stored record goes back to the proxy with the unit's frames.
- **The proxy binds the portal on origin.** The unit's frames up to its Bind go to origin between two probes: origin's snapshot before the Bind and its WAL insert position after it. The unit's Execute is held as a unit of its own, and every unit waits until both probes are answered. A Bind origin refuses answers the unit with origin's error, and the held Execute is skipped like any frame behind an error.
- **The first page needs proof.** Before it reads, the serve stamps the versions of the query's relations and the position of the last commit the CDC stream delivered. The kept rows are the first rows of origin's portal when the cache has applied the stream through origin's position after the Bind, no stamped relation has changed since the stamp, and origin's snapshot before the Bind sees every commit delivered by the stamp.
- **A stream short of origin's position is asked once.** With changes delivered and not yet applied, origin answers at once: how long the cache takes is not origin's to say. Otherwise the first page asks origin's sender for a keepalive and decides when the writer has handled the answer: everything the sender had is applied by then, so a page still short of origin's position waits on WAL origin has not flushed, which nothing here hurries.
- **A failed proof sends the portal to origin** from its first row, and the stored rows are dropped. A later page that cannot be read, with nothing of it sent, goes to origin from the portal's position.
- **Pages within the kept rows** are answered as ADR-076's. An Execute that would end past them, a Close, and SQL `FETCH` or `CLOSE` go to origin, behind an Execute of the proxy's own that skips the rows the client has read. From then on the portal is origin's alone.
- **Population.** A kept read of a totally ordered query needs the kept rows and one more, so ADR-060's cap applies to it; any other kept read still needs the whole result.
- **Growth.** An entry counts its kept reads that origin answered for want of proof, and those that read past the kept rows. At `admission_threshold` of them the next kept read asks for the result whole, up to the row cap and one more, and an entry short of that is repopulated. A result within the cap is then held whole and stored whole. One over it stays on this route, loaded as far as the cap allows.

## Rationale
- **One result.** The proof holds or the cache answers nothing: every row the client reads is a row of origin's portal, whichever side sent it. Only the first page needs it, since the stored rows and origin's portal are both fixed once bound.
- **A cursor cannot fail on the cache's account.** Whatever the cache did not keep, could not prove or lost in a restart, origin has the portal and answers.
- **A total order makes "the first N rows" mean one thing.** Requiring the primary key in the ORDER BY needs no knowledge of collations or plans, and it is what keyset-paging clients write.
- **Both halves of the proof come from the CDC stream**, which already orders the cache against origin (ADR-035). The relation versions are the memo's change brackets and the watermark is the one read-after-write clears on, so the writer gains one record per commit and no new lock.
- **Four pages** covers the client that reads a page or two and stops, and keeps what is written for nothing small when the client stops at once.
- **Never worse than ADR-076 once warm.** Kept rows answer only where a whole snapshot could not, so they add cache answers and take none away. An entry that keeps failing its proof, or whose clients read on, ends as a whole one: the cost of loading it is paid on the evidence that admits a query, and under the setting that says how much evidence that is.
- **The sender's answer in place of a time limit.** Whether origin's position is WAL the sender has yet to report or WAL origin has yet to flush is a fact the sender knows. Asking takes a round trip, bounds the wait by what it waits for, and uses the nudge the population merge gate already sends.
- **Per relation and a fixed size first.** Tracking changes per query would fail fewer proofs under writes to other rows of the same table, and the kept size could be learned from how far clients read; both wait on the counters showing the need.

## Consequences

### Positive
- A query first read by a cursor in a block loads the kept rows, not the result, until its reads show the rest is wanted; a result over `portal_snapshot_max_rows` is answered from the cache for its first pages.
- A result the cache holds whole is answered as before this ADR, with no origin round trip and no proof to fail.
- A portal origin holds survives a cache restart and a failed page read.
- A first page is never held for the stream: it is answered by the cache or handed to origin within a round trip of the sender.

### Negative
- A result stored in part costs one origin round trip (two probes and the Bind) before its first page, and an origin portal for the life of the cursor.
- A change to any row of the query's tables between the serve's read and origin's Bind fails the proof, though the result may be untouched. So does WAL origin has not flushed at the Bind, a transaction still running or an asynchronous commit, and a cache with changes still to apply. Beside steady writes a good share of first pages go to origin; within the row cap each one counts towards loading the entry whole, over it they stay origin's.
- At the default `admission_threshold` of 1, one such read loads the result up to the row cap. A whole entry writes its whole result for every cursor, and its portal does not survive a cache restart, as under ADR-076.
- The keepalive taken for the sender's answer may be one already on its way, which decides a page for origin that a later one would have proved.
- Queries without a total order, reads outside a block, batches of several cacheable reads and view-served reads keep ADR-076's whole-result behaviour, cap and all.
- A savepoint rolled back past the Bind drops origin's portal while the proxy still answers kept rows, as ADR-076 notes for portals only the proxy holds; the read past them then fails on origin.

## Implementation Notes
The stamp and verdict are `cache/portal_proof.rs` over `cache/recent_commits.rs`; the writer records a commit before it brackets the relations the commit touches, which is what lets a stamp name a position. `cache/keepalive_exchange.rs` pairs a first page's request with the keepalive mark the writer handles for it. The route is chosen in dispatch from what the entry's serving holds, and growth is the existing limit bump. `portal_snapshot.partial` counts results stored in part, `portal_snapshot.handovers` portals origin took over, and the forward reasons `unproven` and `unsettled` first pages left to origin. `tests/stored_portal_test.rs` holds the cases, among them a read beside transfers that must sum alike on every read. Worked example: [long-portal walkthrough](../docs/walkthroughs/long-portal.md).
