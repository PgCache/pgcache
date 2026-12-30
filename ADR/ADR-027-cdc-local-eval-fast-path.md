# ADR-027: CDC Local Eval Fast Path

## Status
Accepted

## Context
Every CDC row event (INSERT / UPDATE) dispatches an `INSERT … WHERE EXISTS (<per-query predicate>) ON CONFLICT DO UPDATE` statement against the cache DB for each registered update query on that table. Queries are fired in concurrent batches of `pool_size` and processing short-circuits on the first match. For tables with M registered queries:

- Match case: up to `pool_size` DB round-trips (the whole winning batch is awaited before we know which query matched).
- No-match case: M DB round-trips — every query evaluated on the PG side just to learn the row is irrelevant.

For simple single-table queries the WHERE predicate is decidable against a single CDC row in Rust. Doing that evaluation in-process trades M PG round-trips for zero in the no-match case, and at most one upsert round-trip in the match case.

## Decision
Classify each update query once at registration as `LocalEval` or `PgEval`, stored on `UpdateQuery.eval_strategy`. A LocalEval query's WHERE is compiled at registration into a `CompiledPredicate`, evaluated in Rust per CDC row. A row any query matches is upserted once, unconditionally; PgEval queries are decided by the cache database (ADR-039).

### Classification (`update_eval_strategy_classify`)
A query is LocalEval when all hold:
- Source is `FromClause` (Subquery / OuterJoin* sources have cross-row semantics that single-row eval can't capture)
- Resolved body is a single-table `SELECT`
- No `GROUP BY` / `HAVING` (row-level match semantics differ from post-aggregation filtering)
- WHERE is absent, or `where_expr_supported` holds — i.e. the Rust evaluator can decide it: AND / OR / NOT over comparisons of a column with a literal the typed comparator reads, IS [NOT] NULL / TRUE / FALSE, a bare boolean column, a boolean literal

Anything else (IN lists, LIKE, subqueries, functions, joins) stays PgEval.

### Dispatch (`update_queries_execute_batch`)
The row's candidate queries come from the constraint index (ADR-037).
1. **LocalEval**: evaluate every LocalEval candidate's compiled predicate in Rust. All are evaluated, not only the first to match, because each match also marks its query's materialized view dirty.
2. **PgEval**: the remaining candidates are decided by the cache database, batched where the shape allows (ADR-039).
3. **Upsert**: if any query matched, one `INSERT … ON CONFLICT DO UPDATE` with no predicate.

## Rationale
- **Classify once, look up at hit time**: the WHERE shape doesn't change over a query's lifetime; paying classification cost on every CDC event is wasteful.
- **LocalEval first, not interleaved**: Rust evaluation is free (no DB I/O); checking every LocalEval query up front costs nothing, and a match spares the PgEval queries that only decide the upsert.
- **Unconditional upsert on local match**: the row is stored per-table, not per-query. Any matching query justifies the same upsert payload, so one write is correct for the whole match set.
- **Conservative classifier**: anything the Rust evaluator might mis-decide falls to PgEval, preserving PG as the correctness oracle. Expanding LocalEval coverage is a deliberate, testable change.
- **Existing PG path untouched for unsupported shapes**: no behavior change for multi-table, aggregated, or complex-predicate queries.

### Typed comparison (PGC-478, amendment)
A `column op literal` comparison is decided by parsing both sides as the column's type (`query/typed_compare.rs`): integers and decimals as numbers, `date`, `timestamp` and `timestamptz` as values, text families as bytes. `comparison_is_simple` keeps a comparison local only when the literal parses as the type, so a spelling the parser does not handle (a month name, a zone-less `timestamptz` literal without a known session zone) falls to PgEval rather than to a byte comparison. Row text is parsed under the ISO `DateStyle` the replication session is pinned to (ADR-056).

### Verdict (PGC-712, PGC-713, amendment)
The classifier sees a query, not the rows that will arrive, so it cannot keep every undecidable comparison off LocalEval: a row's text may be one the typed comparator does not read (a year past 9999). The evaluator therefore answers with the set of SQL values the predicate may have for the row: true, false or NULL where it reads the row, all three where it does not. `AND`, `OR` and `NOT` combine the sets by SQL's truth tables, and a row is dropped when true is not possible. A row that may match is upserted, and the cache database decides it when the query is served. A shape the compiler does not model compiles to all three values, so a classifier that lets one through costs cached rows, never a missing one.

NULL is carried as its own value because it does not survive being folded into false: `NOT` would turn it into a match, and every row with a NULL under a negation would be cached and dirty its query's materialized view.

## Consequences

### Positive
- **No-match case** (common — unrelated writes to a busy table) drops from M DB round-trips to zero.
- **Match case** for all-LocalEval query sets drops from up to `pool_size` round-trips to exactly one.
- **Latency**: no waiting on a batch of PG statements to know that none matched.
- **Rust evaluator is live**: CDC exercises it against real traffic, building confidence for future uses.

### Negative
- **Semantic drift risk**: where the Rust evaluator decides, it must agree with PG. The typed comparator reads values by PostgreSQL's input rules for the types it names and leaves the rest undecided, so the risk sits in those parsers.
- **Two descriptions of the supported shapes** to maintain: `where_expr_supported` and `CompiledPredicate::compile`. A shape the first accepts and the second does not model is undecided for every row, so the query stays correct but caches every row written to its table; the reverse falls to PgEval.
- **Undecided rows are stored**: a row no query is known to match can sit in the cache table. Serving re-runs the predicate, so it is never returned by a query it does not match.
- **Stale classification** across registrations: existing cached queries keep their original strategy if the evaluator grows new capability. Acceptable — classification is upgraded on eviction and readmission.

## Implementation Notes
- Enum and field: `UpdateEvalStrategy`, `UpdateQuery.eval_strategy` in `src/cache/update_query.rs`
- Support predicate: `where_expr_supported` in `src/query/evaluate.rs`
- Classifier: `update_eval_strategy_classify` in `src/cache/admission/update_classify.rs`
- Evaluator: `CompiledPredicate` and `Verdict` in `src/query/compiled_predicate.rs`; comparisons in `src/query/typed_compare.rs`
- Dispatch: `update_queries_execute_batch` and `local_eval_match` in `src/cache/writer/cdc/membership.rs`
- Metrics: `pgcache.cache.cdc_local_eval_hits`, `pgcache.cache.cdc_pg_eval_hits` in `src/metrics.rs`
