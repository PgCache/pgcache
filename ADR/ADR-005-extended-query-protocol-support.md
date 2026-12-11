# ADR-005: Extended Query Protocol Support

## Status
Accepted. Connection state tracking and lifecycle (Decision 1 and 5, State Cleanup) are amended by ADR-075: statements and portals live in a session whose changes follow origin's answers, and a batch is planned once at its flush point. Parse-time analysis and parameter replacement stand.

## Context

PostgreSQL supports two wire protocol modes for executing queries:

**Simple Query Protocol**: Single message contains complete SQL text with literal values embedded. Client sends Query message, server responds with results. No support for parameterized queries.

**Extended Query Protocol**: Multi-phase protocol (Parse → Bind → Execute) that separates SQL template from parameter values. Supports prepared statements, parameterized queries, and statement reuse across executions.

pgcache initially only supported simple query protocol. To cache parameterized queries from modern PostgreSQL clients (psycopg3, tokio-postgres, JDBC, etc.), extended protocol support was required.

## Decision

Implement full extended query protocol support with the following approach:

1. **Connection-scoped state tracking**: Add `prepared_statements` and `portals` HashMaps to `ConnectionState` to track Parse/Bind lifecycle per connection
2. **Cacheability analysis at Parse time**: Analyze SQL template during Parse message handling, store result in `PreparedStatement`
3. **Tree-based parameter replacement**: A `$n` is a `Placeholder` node of the query tree, holding its number and no value. Substitution builds a tree with each one replaced by the literal its Bind value decodes to
4. **Replacement on a miss**: A read is keyed on its placeholder tree and bind values (ADR-057), so a hit substitutes nothing. The substituted tree is built when the writer must resolve or register the query, and the writer accepts no other form
5. **Lifecycle management**: Unnamed statements/portals use empty string as key and are cleaned up on transaction boundaries; named statements persist until explicitly closed

## Rationale

**Parse-Time Cacheability Analysis**: SQL template structure determines cacheability, not parameter values. Analyzing once during Parse and storing the result in PreparedStatement avoids re-parsing on each Execute.

**Tree-Based Parameter Replacement**: Using a tree transformation instead of string substitution provides type safety and preserves query structure. Works naturally with existing tree-based query processing.

**A Placeholder Is Not a Literal**: A literal is a value; a placeholder is where one goes. Keeping them apart means code that runs after substitution has no placeholder case to carry, and "no placeholder is left" is a property of a type instead of a convention.

**The Writer Receives Substituted Queries Only**: The fingerprint is the hash of the substituted query's serve text, so simple and extended protocol reads of the same values share one cached query. A read whose placeholder no value binds is origin's to refuse and is forwarded without reaching the writer.

**Connection-Scoped State**: Extended protocol is inherently stateful per connection. Tracking in `ConnectionState` provides clear ownership and lifecycle management.

## Consequences

### Positive
- Modern PostgreSQL clients can connect and execute parameterized queries through the cache
- Cacheability determined once per prepared statement, not per execution
- Prepared statements properly cached with parameter values incorporated into cache keys
- Clean separation between protocol state management (ConnectionState) and cache logic (QueryCache)

### Negative
- Increased memory per connection (HashMaps for statements/portals)
- Additional complexity in message handling and state lifecycle management
- Text format parameters only initially (binary format deferred to future work)

### Implementation Notes

**State Cleanup**: On ReadyForQuery with status 'I' (idle, not in transaction), unnamed portals are cleaned up via `self.portals.retain(|name, _| !name.is_empty())`. Named statements/portals persist until explicit Close message.

**Parameter Replacement**: `query_tree_parameters_replace()` in `query/transform/substitute.rs` builds the substituted tree; `ParameterNumber` (`query/ast/types.rs`) is a placeholder's number. `SubstitutedQuery` (`cache/query/substituted.rs`) is what the writer's resolve and register commands take: its constructors check the finished tree for a placeholder, and a pinned query passes through the same check at startup.

**Writes**: A write's `WHERE` comparisons hold `ConstraintValue::Placeholder` and its `INSERT` cells and `SET` values `WriteValue::Placeholder` until Execute binds them for the read-after-write gate (ADR-048); a bind that fails degrades the write to table-level.

**Cache Integration**: Execute message checks if portal's associated statement is cacheable. If yes, sends `CacheMessage::QueryParameterized` to cache subsystem, which carries the query as classified and the bind values.
