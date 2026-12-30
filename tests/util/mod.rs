#![allow(dead_code)]
#![allow(unused_imports)]

mod assertions;
mod cluster;
mod context;
mod http;
mod metrics;
mod pgproto;
mod process;
mod replay;
mod wire;

use std::io::Error;

use postgres_types::ToSql;
use tokio_postgres::{Client, Row, SimpleQueryMessage, ToStatement};

// --- Re-exports: keep the `crate::util::Foo` import paths stable ---

pub(crate) use assertions::{
    CachedRowsCase, assert_limit_order_decides, assert_proxy_rows_match_origin, assert_row_at,
    assert_row_fields, cached_rows_case_run, extract_row, result_rows, rows_of,
};
pub(crate) use cluster::TestCluster;
pub(crate) use context::{TestContext, cache_settle_at, cdc_startup_wait, lsn_parse};
pub(crate) use http::{http_get, http_post, http_put};
pub(crate) use metrics::{
    MetricsSnapshot, assert_cache_hit, assert_cache_miss, assert_not_subsumed, assert_subsume_hit,
    metrics_after_outcomes, metrics_delta, metrics_http_get, origin_change_applied_in_place,
    origin_change_invalidates, query_warm, role_change_wait,
};
pub(crate) use pgproto::pgproto_run;
pub(crate) use process::{
    PgCacheProcess, TempDBs, connect_cache_db, connect_pgcache, connect_pgcache_allowlist,
    connect_pgcache_args, connect_pgcache_clock, connect_pgcache_pinned,
    connect_pgcache_pinned_fault, connect_pgcache_pinned_small_cache, connect_pgcache_small_cache,
    connect_pgcache_tls, find_available_port, pgcache_client_connect, pgcache_run_to_exit,
    proxy_wait_for_ready, start_databases, test_db_connect,
};
pub(crate) use replay::{
    Request, Step, query_step_build, response_render, steps_answer_assert, steps_replay, steps_run,
};
pub(crate) use wire::{
    WireClient, WireMessage, WireResponse, bind_message_build, bind_portal_message_build,
    close_message_build, describe_message_build, execute_message_build,
    execute_portal_message_build, flush_message_build, parse_message_build,
    query_bytes_message_build, query_message_build, sync_message_build,
};

// --- Standalone helpers that don't belong to a specific submodule ---

pub(crate) async fn query<T>(
    _pgcache: &mut PgCacheProcess,
    client: &Client,
    statement: &T,
    params: &[&(dyn ToSql + Sync)],
) -> Result<Vec<Row>, Error>
where
    T: ?Sized + ToStatement,
{
    client.query(statement, params).await.map_err(Error::other)
}

pub(crate) async fn simple_query(
    _pgcache: &mut PgCacheProcess,
    client: &Client,
    query: &str,
) -> Result<Vec<SimpleQueryMessage>, Error> {
    client.simple_query(query).await.map_err(Error::other)
}
