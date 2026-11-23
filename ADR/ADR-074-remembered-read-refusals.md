# ADR-074: Remembered Read Refusals

## Status
Accepted

## Context
A read whose session key has no alias is resolved by the writer, and the alias is recorded only when the resolve succeeds (ADR-006). A read the writer refuses leaves nothing behind, so every later read of it is resolved again. The refusals that matter cost an origin catalog lookup each: a table without a primary key, a view, a secured table whose policy cannot be inlined (ADR-062). The single writer thread then bounds such reads at one origin round trip apiece, well below what origin serves without a proxy, whatever the client count.

The session key is the wrong thing to remember a refusal under. It hashes the read's literals and, for a secured table, the session values its policies fold, so a refusal recorded per key answers only an exact repeat, and the set of keys grows with the workload. The refusals above depend on none of that: they are facts about a table, or about a role's policies on it.

Alternatives considered: a refused alias per session key (does not cover a new literal or tenant, and needs its own bound); memoizing the origin lookups inside the writer (every refused read still crosses the writer); storing positive answers too and skipping the resolve for cacheable reads (removes the per-resolve check that a policy is current while its change signal is in flight).

## Decision
- **The question is separated from the session key.** A refusal is stored under what the proxy knows before anything is resolved: the table name as the read wrote it, the search_path it resolves on (left out for a schema-qualified name) and, for a policy verdict, the session's role.
- **One entry per table, not per query.** A read is refused when any table it names is. Entries grow with the tables refused, not with the combinations queries name.
- **Only refusals are stored.** A read with no refusal resolves at the writer as before.
- **Remembered:** a table with no primary key, a relation that is not a table, an inheritance parent, a partition whose identity lacks the key; and per role, pgcache's own role unable to bypass row security, a policy that cannot be inlined, no permissive policy applying.
- **Not remembered:** a name that resolves to nothing, a function missing on the cache database, a collation the cache database lacks, a table-filter refusal, and anything a session value or a literal decides.
- **Dispatch consults the store on an alias miss** and forwards on a refusal, counting it under the reason the writer counts.
- **Signals forget.** Any DDL signal clears the whole store; a policy signal, a policy reparse and a role change clear the role entries, at the one point that already forgets the aliases keyed with an RLS context.

## Rationale
- **A stale refusal is safe.** It can only forward a read, which is always correct, so the store needs no version check and can be cleared wholesale.
- **Positive answers stay with the resolve**, which reads the role's applicable policies from origin each time and so sees a policy change before its signal arrives.
- **Grows with what is refused.** Keys are recorded only for relations that exist on origin, so the store grows with origin's refused tables times the search_paths and roles clients send, not with the workload's queries.
- **Written names, not relation oids.** The proxy resolves no name; an oid key would forward a cacheable read because a same-named table in another schema is refused.
- **Nothing unsignalled is remembered.** A function installed on the cache database signals nothing, so its absence is asked again at each read, as before.

## Consequences

### Positive
- A refused read costs what a pass-through costs: the writer sees one resolve per table, not one per read.
- New literals and new tenants on a refused table need no resolve.
- The writer is free for registrations and CDC apply while refused reads run.
- A table with no primary key and a view are told apart from a missing table in the writer's log.

### Negative
- A refusal decided by the read's structure or values (a resolver error, a rejected policy fold) still resolves per session key.
- A cacheable read on a secured table still pays an origin lookup for each new session key.
- Every DDL signal on origin clears the store: each refused table costs one more resolve afterwards.
- With the role poll disabled, a role's refusal outlives a membership change until the next DDL or policy signal.
- The search_path and role in a key come from the client, and the store has no cap or sweep.

## Implementation Notes
`ReadRefusals` (`cache/refusals.rs`) lives in `CacheStateView` beside the privilege verdicts (ADR-061), keyed by a hash of the question. The writer records where it examines a component: the per-table step of ensuring a query's cache tables, and the per-reference loop of policy inlining. `CacheError::UnknownTable` is split into `PrimaryKeyMissing` and `RelationNotTable` for the cases that are remembered.
