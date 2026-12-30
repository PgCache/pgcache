# ADR-025: CacheConnection Hot Path

## Status
Accepted

## Context
The cache worker thread serves cached query results to clients — the hot path that determines cache-hit latency. Originally this used `tokio_postgres::Client` to query the cache database, which deserializes every row into Rust types and then re-serializes back to wire format for the client. For a caching proxy that simply forwards result frames, this round-trip through a typed representation is pure overhead.

The alternative considered was optimizing within `tokio_postgres` (custom row handlers, etc.), but the client library's architecture fundamentally requires decoding rows before they can be accessed. The only way to achieve zero-copy forwarding is to operate at the protocol frame level.

## Decision
Replace `tokio_postgres::Client` on the worker hot path with `CacheConnection` — a lightweight wrapper around a raw `TcpStream` with a PostgreSQL protocol codec. Key design choices:

- **Zero-copy frame forwarding**: Read framed protocol messages from the cache DB and write them directly to the client socket without deserializing row data
- **`tokio::select!` streaming**: Concurrently read frames from cache DB and flush to the client — the client receives data while the worker is still reading the next frame
- **Channel-based connection pool**: Bounded `mpsc::channel<CacheConnection>` sized at `num_workers * 2` (min 4), pre-filled at startup. No custom pool data structure needed
- **ConnectionGuard with poisoning**: RAII guard returns connections to the pool on success. On error, the connection is marked poisoned and discarded on drop to prevent stale response data from corrupting the next query
- **Buffer recycling**: Each connection carries a persistent 64KB read buffer that is reused across queries, avoiding per-query allocation
- **Early connection return**: Connection is returned to the pool immediately after the last frame is read from cache DB — before the final flush to a potentially slow client
- **Two protocol paths**: Text (simple query) and binary (extended query with binary format), both combining the `SET mem.query_generation` and `SELECT` into a single pipelined write

`tokio_postgres` is retained for non-hot-path operations: cache database reset at startup and writer thread operations where ergonomics matter more than per-row overhead.

## Rationale
- **Frame-level forwarding** is the only way to eliminate deserialize/re-serialize overhead — optimizing within a client library can't achieve this
- **Channel as pool** gives bounded capacity, async synchronization, and FIFO ordering with zero custom code
- **Poisoning** prevents a class of subtle bugs where a broken connection's partial response bleeds into the next query
- **Buffer recycling** keeps the hot path allocation-free after warmup — the read buffer grows to fit the largest response and stays there

## Consequences

### Positive
- Cache-hit latency dominated by network I/O rather than per-row processing
- No memory allocation per row on the hot path
- Write pipelining via `select!` reduces end-to-end latency for large result sets
- Connection pool is simple and deadlock-free

### Negative
- Hand-rolled protocol state machine is more fragile than a client library — protocol bugs could cause subtle issues
- Trust authentication only (acceptable since pgcache controls the cache DB)
- Under sustained errors, poisoning can drain the pool; recovered on cache restart

## Implementation Notes
`CacheConnection` in `src/pg/cache_connection.rs` over a `CacheStream` (`src/pg/cache_stream.rs`). The serve hot path is `src/cache/serve.rs` with the frame relay in `src/cache/serve/relay.rs`. `ConnectionGuard` and pool creation are in `src/cache/runtime/serve_pool.rs`; the pool's size is no longer fixed (ADR-053).

## Amendment: Unix socket transport

### Status
Accepted

### Context
Every cache hit that the memo (ADR-036) does not answer is a round trip to the cache PostgreSQL, which runs on the same host. Over loopback TCP that round trip crosses the whole TCP stack twice, and any netfilter rules on the host with it.

### Decision
The stream under a `CacheConnection` is a `CacheStream`: TCP, or a Unix socket when `cache.host` is a socket directory (a path starting with `/`, as libpq reads it; the socket is `<host>/.s.PGSQL.<port>`). There is no separate setting. `tokio_postgres` applies the same rule to the same host value, so the writer, reset and population connections move with the serve pool.

### Rationale
- **One setting, libpq's meaning.** Operators already know a `/`-prefixed host from `psql`, and a second setting could leave the serve pool and the `tokio_postgres` connections on different transports.
- **Measured, small, never worse.** A `SELECT 1` round trip to the cache PostgreSQL costs 31 µs over loopback TCP and 25 µs over the socket on Linux (m6g.large, kernel 6.18), about 21 µs and 10 µs on macOS. With conntrack and NAT modules loaded, as on a host that runs Docker, loopback TCP rises to 41 µs and the socket stays at 26 µs.

### Consequences
- A cached read is far more than its round trip, so the end-to-end gain is modest: within run-to-run noise (under 3%) on the dba benchmark on Linux, 9–28% on macOS where loopback TCP is slow. The gain grows with the share of small results served from the cache PostgreSQL and with netfilter on the host.
- Same host only, and the cache PostgreSQL needs a `local` line in `pg_hba.conf` in place of the `host` line.
- TCP stays the default where the cache host is a hostname; nothing changes for a remote cache PostgreSQL.
