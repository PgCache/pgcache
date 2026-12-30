# Architecture Decision Records

This directory records the significant architectural decisions behind pgcache. Each ADR captures the **context, decision, and consequences** of one choice — the *why*, where the code only shows the *how*. Start here to find which ADR covers a subsystem, then read that ADR before changing it.

Conventions: files are `ADR-XXX-brief-title.md` with the next sequential number; status is `Proposed | Accepted | Deprecated | Superseded`. New ADRs follow the `adr` skill template (Status / Context / Decision / Rationale / Consequences). All ADRs below are **Accepted** unless noted. (ADR-007 is unassigned.)

## Runtime & threading
- [ADR-001](ADR-001-multi-threaded-architecture.md) — Multi-threaded architecture with scoped threading *(runtime topology largely superseded by ADR-033)*
- [ADR-033](ADR-033-unified-serving-runtime.md) — Unified serving runtime: collapse multi-executor design onto one shared tokio runtime
- [ADR-034](ADR-034-cache-restart-supervisor.md) — Cache restart supervisor: generation-based auto-restart with backoff *(depends on ADR-033)*
- [ADR-004](ADR-004-tokio-select-connection-multiplexing.md) — `tokio::select!` for client/origin/cache I/O multiplexing
- [ADR-028](ADR-028-dynamic-runtime-configuration.md) — Dynamic vs static settings; lock-free `ArcSwap` readers, HTTP-mutable subset

## Proxy & PostgreSQL protocol
- [ADR-005](ADR-005-extended-query-protocol-support.md) — Extended query protocol (Parse/Bind/Execute) with parse-time cacheability *(connection state and lifecycle amended by ADR-075)*
- [ADR-006](ADR-006-search-path-support.md) — Per-connection `search_path` tracking for schema resolution *(acquisition superseded by ADR-056; keying stands)*
- [ADR-008](ADR-008-origin-tls-support.md) — Origin TLS (rustls + SSLRequest negotiation)
- [ADR-009](ADR-009-client-tls-support.md) — Client TLS (shared `ServerConnection` across threads)
- [ADR-025](ADR-025-cache-connection-hot-path.md) — CacheConnection hot path: zero-copy frame forwarding, no `tokio_postgres` *(amended: Unix socket transport)*
- [ADR-042](ADR-042-hot-path-allocation-elimination.md) — Hot-path allocation elimination across serve encoding + CDC apply *(extends ADR-025)*
- [ADR-048](ADR-048-per-connection-read-after-write.md) — Per-connection read-after-write: forwarded-write log + post-commit LSN probe, forward-not-wait
- [ADR-049](ADR-049-predicate-disjointness-update-delete.md) — Predicate-disjointness for UPDATE/DELETE read-after-write (one `ranges_disjoint` primitive across all write kinds) *(extends ADR-048)*
- [ADR-051](ADR-051-raw-tier-merge-newest.md) — RaW tier saturation folds into the newest tier; depth cap 8 *(amends ADR-048's tier queues)*
- [ADR-054](ADR-054-in-transaction-cache-serving.md) — In-transaction cache serving at READ COMMITTED: per-slot transaction gate, isolation discovery (probe + statement tracking), ReadyForQuery status plumbing *(extends ADR-048; probe injection amended by ADR-055)*
- [ADR-055](ADR-055-probes-as-ordered-egress-slots.md) — Probe replies as ordered egress slots: position in origin's reply order replaces intercept + quiescence for all three probes *(amends ADR-006, ADR-048, ADR-054; probe position moved to the exchange queue by ADR-075)*
- [ADR-056](ADR-056-per-connection-session-settings.md) — Per-connection session settings: one tracked-GUC state, one analyzer effect, one batched probe scoped by its status byte *(supersedes ADR-006's acquisition; amends ADR-054)*
- [ADR-075](ADR-075-extended-protocol-exchange-session-plan.md) — Extended protocol as an exchange queue (who each origin reply is for), a session (what statements and portals exist, and where) and one plan per unit at its flush point *(amends ADR-005, ADR-055; row-limited Executes in a block and Binds before a Flush amended by ADR-076)*
- [ADR-076](ADR-076-portal-snapshots.md) — Portal snapshots: the rest of a row-limited result in a block, or the whole result of a Bind no frame runs, stored in a cache-database table per row type, later pages read from it; idle tables dropped under disk pressure; a unit split ahead of a stored portal's frames *(amends ADR-075; results held in part or over the row cap amended by ADR-077)*
- [ADR-077](ADR-077-portal-kept-rows.md) — Kept rows: a result the cache holds whole is stored whole; of a totally ordered result in a block that it holds part of, or that is over the row cap, the cache stores the first rows and origin holds a portal for the rest; the first page is answered only once the CDC stream proves the stored rows are origin's, and an entry whose kept reads go to origin is loaded whole *(amends ADR-076, ADR-060)*

## Query parsing, analysis & transformation
- [ADR-002](ADR-002-resolved-ast.md) — Resolved AST: fully schema-qualified query form for analysis *(superseded by ADR-057)*
- [ADR-003](ADR-003-constant-propagation.md) — Constant propagation through column equivalences for constraint analysis *(superseded by ADR-059)*
- [ADR-011](ADR-011-set-operation-support.md) — Set operations (UNION/INTERSECT/EXCEPT): per-branch populate, whole-query invalidate
- [ADR-059](ADR-059-per-reference-predicate-model.md) — Per-reference predicate model: conjuncts with reach and reduction; per-reference filters, exactness, link columns and outer-join role; one update query per table reference *(supersedes ADR-003; amends ADR-024, ADR-037)*
- [ADR-012](ADR-012-predicate-pushdown.md) — Predicate pushdown into FROM subqueries
- [ADR-013](ADR-013-ecostring-identifier-types.md) — EcoString for resolved-AST identifiers *(amended by ADR-032)*
- [ADR-032](ADR-032-ecostring-by-default.md) — EcoString as the default for owned strings *(amends ADR-013)*
- [ADR-014](ADR-014-exists-not-exists-decorrelation.md) — EXISTS/NOT EXISTS decorrelation (semi/anti-join)
- [ADR-015](ADR-015-scalar-subquery-decorrelation.md) — Scalar correlated subquery decorrelation (LEFT JOIN + GROUP BY)
- [ADR-016](ADR-016-in-any-decorrelation.md) — IN/ANY decorrelation (reuses EXISTS infrastructure)
- [ADR-017](ADR-017-not-in-all-decorrelation.md) — NOT IN/ALL decorrelation (reuses NOT EXISTS infrastructure)
- [ADR-024](ADR-024-predicate-subsumption.md) — Predicate subsumption: skip population when a cached query contains a new one *(amended by ADR-059)*
- [ADR-029](ADR-029-subsumption-complex-bucket-index.md) — Subsumption complex-bucket per-column index
- [ADR-030](ADR-030-subsumption-two-sided-range-index.md) — Subsumption two-sided (BETWEEN-style) range index
- [ADR-037](ADR-037-constraint-containment-index.md) — Generalized constraint-containment index *(generalizes ADR-024/029/030; shared with the CDC matcher; amended by ADR-059)*
- [ADR-057](ADR-057-query-tree-with-side-table-bindings.md) — One immutable query tree with resolution as a side table keyed by pre-order `NodeId`; structural results of resolution as annotations; arena as the named second round *(supersedes ADR-002's parallel hierarchy)*
- [ADR-064](ADR-064-opaque-scalar-operators.md) — Opaque scalar operators: one two-child `Operator` kind over arithmetic and the json operator family, never a constraint, volatility per operator under the stable-function rule *(extends ADR-057, ADR-059; amends ADR-056 part C)*
- [ADR-065](ADR-065-function-catalog-and-admission.md) — Function catalog, resolution and admission: one shared `pg_proc` catalog, a proxy verdict by builtins and a writer verdict on the search_path, admission of what the cache database can run, eviction and reload on the function signal *(extends ADR-058)*
- [ADR-066](ADR-066-session-term-expression-keying.md) — Session terms in client queries by expression keying: the proxy folds each fragment over `current_setting`/`current_user` to a literal under the session's values and keys the read on the literals, the writer substitutes them by position; a tracked `set_config` is no write *(extends ADR-062, ADR-056)*
- [ADR-067](ADR-067-sql-function-body-inlining.md) — SQL function body inlining: a STABLE or IMMUTABLE `LANGUAGE sql` function's body replaces its call before the verdict, at the proxy for client queries and at the writer for policies, so `auth.uid()` folds to the claim; a bare call inlines the one function of the name in the catalog and the writer checks the session's path resolves to it; the inlined oids travel with the query for eviction and `EXECUTE` *(extends ADR-065, ADR-066)*

## Caching tiers & serving
- [ADR-010](ADR-010-population-worker-pool.md) — Persistent population worker pool *(amended by ADR-050)*
- [ADR-050](ADR-050-elastic-population-pool.md) — Elastic population pool: shared queue + Little's-law BBR-lite sizing *(amends ADR-010; controller superseded by ADR-052)*
- [ADR-052](ADR-052-probe-and-verify-population-controller.md) — Probe-and-verify population controller: measured growth, utilization shrink *(amends ADR-050; controller shared with ADR-053)*
- [ADR-053](ADR-053-elastic-serve-pool.md) — Elastic cache serve pool: shared probe-and-verify controller sizes the cache-PG connections *(amends ADR-052)*
- [ADR-020](ADR-020-table-allowlist.md) — Optional table allowlist restricting what is cached *(writer check and runtime eviction added by ADR-073)*
- [ADR-073](ADR-073-excluded-tables.md) — `excluded_tables` blocklist: one `TableFilter` for both lists; checked at dispatch on written names (erring toward forwarding) and at the writer on resolved names, so a policy's or a pinned query's table is refused too; a runtime filter change evicts *(counterpart of ADR-020, whose allowlist it gives the same checks)*
- [ADR-023](ADR-023-pinned-queries.md) — Pinned queries: pre-populate and protect from eviction
- [ADR-026](ADR-026-request-coalescing.md) — Request coalescing for Loading-state queries
- [ADR-031](ADR-031-materialized-query-results.md) — Materialized query results (MV tier) *(amended: off-thread builds)*
- [ADR-047](ADR-047-mv-rebuild-discard-backoff.md) — MV rebuild discard-backoff (stop rebuilding thrashing MVs) *(extends ADR-031)*
- [ADR-036](ADR-036-response-memoization.md) — In-process response memoization (third tier; serves client-ready wire bytes)
- [ADR-040](ADR-040-shape-keyed-serving.md) — Shape-keyed prepared-statement serving (collapse per-literal plan churn)
- [ADR-060](ADR-060-limit-capped-population.md) — LIMIT-capped population: the cache holds a superset of a capped query's top N; root-only, ordered capped read; CDC keeps the superset
- [ADR-061](ADR-061-hit-path-privilege-verdicts.md) — Hit-path privilege verdicts: per-(role, object) read privileges asked of origin by role name, cached in the state view, gated at the hit and the coalesce drain, flushed by every DDL signal *(amended: role changes observed by a catalog poll)*
- [ADR-062](ADR-062-rls-policy-inlining.md) — Row-level security by policy inlining: the writer ANDs the role's applicable policies onto the bound query at resolution; the proxy keys the read on role, `row_security` and the custom settings the policies read *(amended by ADR-066: terms in a client's own query)*
- [ADR-074](ADR-074-remembered-read-refusals.md) — Remembered read refusals: a table that cannot be cached, or a role's uninlinable policy on one, is stored under the name the read wrote, its search_path and the role; dispatch forwards on it without a writer resolve; only refusals are stored, and DDL, policy and role signals forget them *(extends ADR-006, ADR-062)*

## CDC & cache consistency
- [ADR-018](ADR-018-dynamic-publication-management.md) — Dynamic publication management (filter CDC at source via ALTER PUBLICATION)
- [ADR-027](ADR-027-cdc-local-eval-fast-path.md) — CDC local-eval fast path (LocalEval in Rust vs PgEval)
- [ADR-035](ADR-035-population-cdc-merge-consistency.md) — Population/CDC merge consistency (staging, merge watermark gate, deleted-key set)
- [ADR-039](ADR-039-cdc-apply-batching.md) — CDC apply batching + prepared membership-eval *(amended: batches per table reference, ADR-059)*
- [ADR-045](ADR-045-candidate-narrowed-cdc-bookkeeping.md) — Candidate-narrowed CDC invalidation + memo eviction *(extends ADR-037's shared probe to the invalidation/memo passes)*
- [ADR-058](ADR-058-schema-change-signal-via-event-triggers.md) — Origin schema-change signal: event triggers emit DDL/drops as transactional logical messages; writer evicts and forgets the relation *(amends ADR-018's never-removed metadata; supersedes the PGC-233 control table)*
- [ADR-070](ADR-070-leaf-identity-partition-cdc.md) — Leaf-identity CDC for partitions: publish without `publish_via_partition_root`, route a leaf's rows to every cached table holding it; inheritance parents and `ONLY` forwarded *(amends ADR-058's partition handling)*

## Resource governance
- [ADR-038](ADR-038-memory-pressure-governance.md) — Memory-pressure governance: count cap from measured marginal cost
- [ADR-043](ADR-043-disk-pressure-governance.md) — Disk-pressure governance: statvfs + escalating reclaim ladder
- [ADR-041](ADR-041-registration-admission-control.md) — Adaptive registration admission control (BBR-lite backpressure)
- [ADR-063](ADR-063-box-cpu-pressure-feedback.md) — Box-level CPU pressure feedback: Linux PSI on a two-window rule backs admission off before the writer and the fold bgworker starve; pool shedding withdrawn after A/B *(amends ADR-041)*
- [ADR-044](ADR-044-generation-tracking-garbage-collection.md) — Generation tracking as garbage collection (not visibility); eviction by lowest active generation

## Observability & operations
- [ADR-021](ADR-021-observability-admin-api.md) — Observability admin API (health/readiness/metrics/status HTTP endpoints)
- [ADR-022](ADR-022-per-query-metrics.md) — Per-query metrics (hit/miss/invalidation/latency)
- [ADR-046](ADR-046-cache-side-explain-pseudo-function.md) — Cache-side EXPLAIN via an intercepted `pgcache_explain(...)` pseudo-function (no stamping, no new unsafe)
- [ADR-068](ADR-068-cache-locale-mirroring-and-glibc-host.md) — Cache database created under origin's locale, a fail-closed text-ordering probe at startup, and a Debian (glibc) Docker image in place of Alpine *(extends ADR-056's locale gate)*
- [ADR-069](ADR-069-amazon-linux-2-cache-postgresql-flavour.md) — A second cache PostgreSQL built on Amazon Linux 2's glibc, selected at startup so RDS and Aurora origins pass the ordering probe *(extends ADR-068)*
- [ADR-071](ADR-071-per-column-text-order.md) — Per-column text order (`Bytes`/`Linguistic`/`Nondeterministic`) in the catalog: local comparison, subsumption and index placement order text only where bytes are the collation's order; cache columns created under the declared collation *(builds on ADR-068; lifts PGC-446's blanket refusal for byte-ordered columns)*
- [ADR-072](ADR-072-typed-constraint-values.md) — Constraints and ranges hold each literal parsed once as its column's value (`ConstraintValue`: typed, opaque or raw), so subsumption, the constraint index and read-after-write compare values, never spellings; the separate index-key ranges are removed *(replaces ADR-071's literal forms)*
- [ADR-019](ADR-019-anonymous-telemetry.md) — Anonymous telemetry *(Proposed)*

## Cross-cutting notes
- **Runtime evolution:** ADR-001 → ADR-033 (single shared runtime) → ADR-034 (supervised restart).
- **Subsumption / constraint index:** ADR-024 → ADR-029/030 → ADR-037 generalizes the index and shares it with the CDC matcher (ADR-039) and memo eviction (ADR-036).
- **Owned strings:** ADR-013 → ADR-032 (EcoString by default).
- **Resource governance** (ADR-038 memory, ADR-043 disk, ADR-041 admission) was split from a single bundled decision; the three controllers are independent but cooperate through shared dispatch throttles.
- **Reclamation:** ADR-044 (generation = GC, eviction by lowest active generation) underpins the row-level reclamation that ADR-038's count-cap eviction drives.
