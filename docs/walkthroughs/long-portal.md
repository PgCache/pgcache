# Long portal walkthrough

Traces one paged read of ten rows inside a transaction block, two rows a page, over a query the cache holds nine rows of: the cache stores the first eight rows, origin binds a portal over the same query, the cache answers four pages and origin the fifth. Mirrored by the case "pages through the kept rows and past them" of `test_long_portal_is_answered_from_kept_rows_then_by_origin` in `tests/stored_portal_test.rs`.

Decisions behind the structure: ADR-076 (stored portals), ADR-077 (kept rows). The vocabulary of units, exchanges and plan rules is in [extended-protocol-unit.md](extended-protocol-unit.md).

## The client

```
Query("begin")
write 1:  Parse("s1", "select id from sp_items where id >= $1 order by id")
          Bind("p1", "s1", [1])  Execute("p1", 2)  Sync
write 2…: Execute("p1", 2)  Sync          (five more times)
Query("commit")
```

`sp_items` holds ids 1 to 10 and `id` is its primary key. The query's order is total: the ORDER BY names the table's whole primary key.

The query was first read by a cursor like this one, so the cache loaded nine rows of it: the eight a serve keeps and one more. The portal row cap is eight (`--portal_snapshot_max_rows 8`), so the entry holds all the cap allows.

## Write 1: the cache stores a prefix

1. Plan rule 6: one Execute, a cacheable read, at a Sync. It becomes one cache slot whose run is `Limit(2)`, and since it is the whole batch the slot says origin may hold the rest.
2. The slot is dispatched once `begin` is answered, so the session is in a block: the request is one the serve keeps (ADR-076), and origin can hold a portal past the proxy's Sync.
3. Dispatch finds the entry Ready with a total order, holding nine rows of a result it was not loaded to the end of: it cannot give the result whole. Rows kept: four pages of two, eight. Rows needed: nine, which the entry covers.
4. The serve stamps the version of `sp_items` and the position of the last commit the stream delivered, then writes the first nine rows of the result to the snapshot table. Nine is more than eight: the result is longer than what is kept. Nothing is sent to the client. The reply is `Prefix`: a record of eight rows at position 0, with the stamp.

Had the write stored eight rows or fewer, the result would be whole, and the rest of this walkthrough would be ADR-076's: no origin, no proof. So it would be had the entry held all ten rows under a row cap of ten or more: dispatch keeps the whole of a result the cache holds, and step 4 writes all of it with no stamp (`test_long_portal_the_cache_holds_whole_is_answered_by_the_cache`).

## Write 1, continued: origin binds the portal

The proxy turns the cache slot into an origin slot and writes three exchanges:

```
snapshot probe   select pg_current_snapshot()        proxy's own P/B/E/S
Parse  Bind  + the proxy's Sync                       audience client
position probe   select pg_current_wal_insert_lsn()  proxy's own P/B/E/S
```

- The session's portal `p1` now has two holders: the stored record, and origin.
- The client's `Execute("p1", 2)` is put back as a unit of its own, with the client's Sync held as its end.
- Every unit waits while a probe is unanswered.

Origin replies. ParseComplete and BindComplete are relayed, the proxy's ReadyForQuery is dropped, and the two probe answers are recorded on the portal: origin's snapshot before the Bind, its WAL position after.

## Write 1, continued: the first page

The held unit is planned again.

1. Plan rule 3: the unit uses a stored portal. Its Execute ends at row 2, within the eight kept, and origin's read is known, so the stored rows can answer it.
2. The page request carries the proof: the stamp and origin's read. Dispatch checks it:
   - the cache has applied the stream through origin's position after the Bind;
   - `sp_items` has the version the stamp saw;
   - origin's snapshot before the Bind sees every commit delivered by the stamp.
3. All three hold: the page is read from the snapshot table, `D D s`, and the portal is marked proven. The held Sync is answered by the proxy, since origin is at rest: `Z`.

The client has read `1 2 D D s Z`, as origin answers.

Had the proof failed, the unit's Execute would go to origin, whose portal is at row 0, and the stored rows would be dropped.

Had the cache not yet applied the stream through origin's position, the first check, the page would not wait on a clock. With changes delivered and still to apply, origin answers at once. Otherwise dispatch asks origin's sender for a keepalive and looks again when the writer has handled the answer: at origin's position now, the page is read; still short of it, origin holds WAL it has not flushed, and origin answers.

## Writes 2 to 4: pages within the kept rows

Each `Execute("p1", 2)` ends at row 4, 6 and 8: within the kept rows, and the portal is proven. Rule 3 answers each from the snapshot table, with no word to origin.

## Write 5: past the kept rows

`Execute("p1", 2)` would end at row 10, past the eight kept. Rule 3 does not take it. The unit goes to origin as any unit on a portal there, behind one frame of the proxy's own:

```
Execute("p1", 8)     proxy's own, replies swallowed: skips the rows the client has
Execute("p1", 2)  Sync
```

Origin answers `D D s Z` with rows 9 and 10. The stored record is dropped and its rows queued for deletion: `p1` is origin's alone from here, and write 6 gets its `C Z` from origin.

The read past the kept rows is counted against the entry, as a first page left to origin for want of proof is. Here the entry already holds all the row cap allows, and nothing changes. Under a larger cap the count reaching `admission_threshold` has the next cursor ask for the result whole: that read goes to origin while the entry is loaded again, and the cursors after it are ADR-076's (`test_long_portal_read_past_the_kept_rows_loads_the_result_whole`).
