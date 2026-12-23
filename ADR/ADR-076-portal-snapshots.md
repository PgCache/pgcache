# ADR-076: Portal snapshots in the cache database

## Status
Accepted. Amends ADR-075 (row-limited Executes). Results the cache holds part of, or over the row cap, amended by ADR-077.

## Context
An Execute with a row limit returns at most that many rows and leaves its portal open with the rest. Outside a transaction block the Sync ends the portal, so the cache answers the first rows and nothing more is ever asked for. Inside a block the portal outlives the Sync, and the client comes back for the next rows in later messages: pgjdbc with a fetch size, asyncpg cursors. A cursor may also bind its portal in a round trip of its own, ahead of a Flush (node-postgres) or of its own Sync in a block (tokio-postgres `bind`), so origin answers the Bind before any Execute exists. Those Executes go to origin, because a cache serve runs the query on a pooled cache-database connection, relays it and returns the connection: nothing is left to give the rest from.

Every page of one portal must come from one result, and each page is formatted when it is fetched: PostgreSQL renders text values under the settings current then (DateStyle, TimeZone, extra_float_digits, bytea_output, client_encoding). Three ways to give the rest were weighed. Keeping the cache-database portal open between client messages holds a pooled connection for as long as the client thinks, and a long transaction on the cache database. Running the query again with OFFSET for each page reads a different state each time, so rows repeat or go missing. Keeping the rest as wire bytes in the proxy is formatted once, at the first page, so a settings change between pages would need an error origin never gives.

## Decision
The rest of a row-limited result that may outlive its Sync is stored in the cache database, and each later page is read from there.

- **Which requests.** A row-limited Execute the cache serves while the session is in a block when the request reaches the worker; outside a block ADR-075's first-rows answer stands. And a Bind of a cacheable read that no frame of its unit runs, at the client's Flush, in or out of a block, or at a Sync inside one. A Bind ended by a Flush of the proxy's own, which splits a unit ahead of a stored portal's frame, goes to origin. These requests skip the response memo and request coalescing.
- **One table per result row type**, `pgcache_mv.p_<key>`, the key a hash of the result's column types and type modifiers: unlogged, a portal id, a row number and the columns by position, indexed on the portal id and row number. Queries of every shape with the same row type share a table. Created on first use by one serve worker; another worker that needs it meanwhile, or a result whose key collides with another row type's, sends its Execute to origin. Tables live until the cache database is recreated.
- **First Execute.** The serve reads the query for one row more than the limit, holding up to 1 MiB of rows back. If no more than the limit came back, they are the whole answer and nothing is stored. Otherwise the result is written to the table with its row numbers (from the source rows, or from the query's materialized view when that serves it) and the first page is read from the table, in one pipeline. Nothing reaches the client before the write's row count is known, so a result over the row cap goes to origin.
- **A Bind** reads the query for no rows, which describes the result and fails a parameter value origin would refuse before anything is sent. The whole result is then written to the table, and the unit's Parse, Bind and Describe are answered once the write has committed. The record starts at row 0.
- **Results over the cap are remembered.** When a stored result outgrows `portal_snapshot_max_rows`, the query's cache entry is marked, and dispatch sends its next 64 kept requests to origin without a write; the one after tries to store again. Repopulating the query clears the mark. Queries that differ only in LIMIT share an entry, so a request whose own LIMIT is within the cap ignores it.
- **Later pages** are a range read of the table on any pooled connection, under the session's current settings and the portal's result formats. The proxy keeps the portal's id, its row count, its position and its RowDescription. A run of Executes, portal Describes and portal Closes of stored portals becomes one page request; the proxy works out each Execute's rows and its PortalSuspended or CommandComplete from the counts, answers a Describe from the stored RowDescription and a Close itself, and synthesizes an Execute past the end.
- **End of a portal.** Whatever already ends a portal in the session (Close, a Bind of its name, a Sync outside a block, the end of the block, the connection closing) drops its record, and the drop queues the id for a batched delete; a page already queued holds the rows until it is read. A cache restart recreates the database, so a portal from before it fails its next page.
- **Answering in order.** Frames of a stored portal at the head of a unit are answered from the cache once origin owes nothing for the group. One behind a frame for origin splits the unit: the frames before it go to origin ending in a Flush of the proxy's own, and the rest is planned when their replies are in, so an error there skips the stored portal's frames as origin would skip them. In a failed block a stored portal is brought to origin like any portal only the proxy holds, origin's refusal answers it, and the record stays for a rollback to a savepoint. SQL `FETCH` or `CLOSE` of a stored portal brings it to origin, run there past the rows the client has.

## Rationale
- **One result, formatted per page.** The table holds typed values from one read, and each page renders them under the settings in force when it is fetched, which is what origin does. No column type and no setting needs special treatment.
- **No connection held between messages.** A page is a short indexed read on whichever pooled connection is free.
- **Nothing is sent until the result is safe.** The write and the first page are complete before the first byte goes out, so every failure before that falls back to origin, as every cache serve does.
- **Small results stay off disk.** Most paged results fit in the first page; reading one row past the limit finds that out without a write.
- **A Bind's result is read at the Bind.** Origin starts a portal, and takes its snapshot, when it answers the Bind; reading at the first Execute instead would show writes committed in between. Origin also refuses a bad parameter value at the Bind, so the cache's read has to run before the BindComplete is sent either way.
- **Remembering a result over the cap** keeps a cursor over a large table from writing a cap's worth of rows on every open only to send it to origin. The mark sits on the cache entry because it is a fact about that query, lives as long as the entry does, and is read by dispatch before a cache connection is taken. The count is needed because changes to a single-table query are applied in place: a result can shrink without the query ever being repopulated.
- **Few tables.** Keying tables on the row type rather than the query shape keeps their number to the distinct row types paged, and the catalog churn to one creation each. A row type is also what the stored values must match, so a view-served and a source-served read of one shape share a table. Recreating the database on every cache restart clears what a crash leaves behind.

## Consequences

### Positive
- Fetch-size reads in a block (pgjdbc), asyncpg cursors, node-postgres cursors in and out of a block, and tokio-postgres portals are served from the cache.
- A settings change between pages renders as origin renders it.
- Stored rows count toward `pgcache_total_size` and the disk reserve, since the tables sit in `pgcache_mv`.

### Negative
- A result longer than its first page is written in full and deleted later, where origin reads lazily; deletes leave dead tuples for autovacuum. A Bind's result is written in full even when the client reads one page and closes the portal.
- A query marked over the cap goes to origin for up to 64 more kept requests after its result has shrunk, and one that stays over the cap writes a cap's worth of rows once every 65.
- Tables are not dropped before the cache database is recreated, so their number grows with the row types ever paged; a gauge counts them, and dropping idle empty ones waits until it shows the need.
- A page read that fails cannot fall back to origin, which never had the portal: the client gets an error and the connection closes, as for a serve that fails mid-response in a block.
- An expression in the select list is evaluated when the result is stored, so text it computes under a setting (`ts::text`) keeps the setting of the first page.
- Row order relies on the executor numbering rows in the order the stored query sorts them.
- Several row-limited Executes of one portal in the group that binds it still go to origin, and so does a Bind outside a block at a Sync, which ends the portal.
- A stored portal brought to origin by SQL `FETCH` is run there again, so its later rows come from a newer state than the stored ones under READ COMMITTED.
- A portal created inside a savepoint that is rolled back is dropped by origin but kept by the proxy, which goes on answering it; this holds for every portal only the proxy holds, and no client is known to use a portal after rolling back its savepoint.

## Implementation Notes
A request's run kind (`PortalRun`: to the end, a row limit, or `Store` for a Bind) travels from the proxy's cache candidate to the serve. Requests the cache sends to origin instead of storing are counted by reason (`disabled`, `over_cap`, `table_pending`, `table_failed`), stored portals and page requests by counters, and snapshot tables by a gauge. `portal_snapshot_max_rows` caps a stored result and 0 turns storing off. Portal ids come from a process-wide counter, so an id is never reused across cache restarts. `tests/stored_portal_test.rs` replays each case against origin; the differential harness carries the client shapes.
