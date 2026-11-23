//! Remembered refusals (ADR-074). A read naming a table that cannot be
//! cached costs the writer one Resolve; the refusal is remembered under the
//! name the read wrote, and later reads naming it forward without asking,
//! whatever their literals. A schema change on origin forgets it. The policy
//! refusals are in `rls_test`.

use std::io::Error;
use std::time::Duration;

use tokio_postgres::Client;

use crate::util::{MetricsSnapshot, TestContext, metrics_delta, query_warm, result_rows};

mod util;

/// The metrics once the writer has handled `resolves` Resolve commands
/// since `before`: the count is recorded after the reply the read waits on.
async fn resolves_wait(
    ctx: &mut TestContext,
    before: &MetricsSnapshot,
    resolves: u64,
) -> Result<MetricsSnapshot, Error> {
    for _ in 0..40 {
        let after = ctx.metrics().await?;
        if metrics_delta(before, &after).cache_writer_resolves >= resolves {
            return Ok(after);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Err(Error::other(format!(
        "the writer never handled {resolves} resolves"
    )))
}

/// The first of `reads` is refused by the writer; the rest forward on the
/// remembered refusal. Every read answers as origin does.
async fn refusal_remembered_assert(ctx: &mut TestContext, reads: &[&str]) -> Result<(), Error> {
    let Some((first, rest)) = reads.split_first() else {
        return Err(Error::other("no reads given"));
    };
    let before = ctx.metrics().await?;
    let (proxied, origin) = ctx.proxy_and_origin_rows(first).await?;
    assert_eq!(proxied, origin, "the refused read: {first}");
    let refused = resolves_wait(ctx, &before, 1).await?;

    for sql in rest {
        let (proxied, origin) = ctx.proxy_and_origin_rows(sql).await?;
        assert_eq!(proxied, origin, "a read on the remembered refusal: {sql}");
    }
    let after = ctx
        .metrics_after_outcomes(&refused, rest.len() as u64)
        .await?;
    let delta = metrics_delta(&before, &after);
    assert_eq!(
        delta.queries_cache_miss,
        reads.len() as u64,
        "every read forwards"
    );
    assert_eq!(delta.queries_cache_hit, 0, "nothing is served from cache");
    assert_eq!(
        delta.cache_writer_resolves, 1,
        "only the first read reaches the writer"
    );
    Ok(())
}

/// A table without a primary key is refused once and remembered for every
/// literal; adding the key forgets the refusal and the read is cached.
#[tokio::test]
async fn test_keyless_table_refusal_is_remembered_until_the_key_is_added() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    for sql in [
        "CREATE TABLE keyless_docs (id int NOT NULL, body text)",
        "INSERT INTO keyless_docs VALUES (1, 'a'), (2, 'b')",
    ] {
        ctx.origin_query(sql, &[]).await?;
    }
    ctx.cdc_apply_settle().await?;

    refusal_remembered_assert(
        &mut ctx,
        &[
            "SELECT id, body FROM keyless_docs WHERE id = 1",
            "SELECT id, body FROM keyless_docs WHERE id = 2",
            "SELECT body FROM keyless_docs ORDER BY id",
            "SELECT id, body FROM keyless_docs WHERE id = 1",
        ],
    )
    .await?;

    ctx.origin_query("ALTER TABLE keyless_docs ADD PRIMARY KEY (id)", &[])
        .await?;
    ctx.cdc_apply_settle().await?;
    query_warm(&mut ctx, "SELECT id, body FROM keyless_docs WHERE id = 1").await?;
    Ok(())
}

/// A view is refused once under each name a read writes it by, while the
/// table under it is cached as before.
#[tokio::test]
async fn test_view_refusal_is_remembered() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    for sql in [
        "CREATE TABLE viewed_docs (id int primary key, body text)",
        "INSERT INTO viewed_docs VALUES (1, 'a'), (2, 'b')",
        "CREATE VIEW docs_view AS SELECT id, body FROM viewed_docs",
    ] {
        ctx.origin_query(sql, &[]).await?;
    }
    ctx.cdc_apply_settle().await?;

    refusal_remembered_assert(
        &mut ctx,
        &[
            "SELECT id, body FROM docs_view WHERE id = 1",
            "SELECT id, body FROM docs_view WHERE id = 2",
        ],
    )
    .await?;
    refusal_remembered_assert(
        &mut ctx,
        &[
            "SELECT id, body FROM public.docs_view WHERE id = 1",
            "SELECT id, body FROM public.docs_view WHERE id = 2",
        ],
    )
    .await?;

    query_warm(&mut ctx, "SELECT id, body FROM viewed_docs WHERE id = 1").await?;
    Ok(())
}

/// A name that resolves to nothing is not remembered: each read asks the
/// writer again, and the table is cached once it exists.
#[tokio::test]
async fn test_missing_table_is_asked_again() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    let sql = "SELECT id, body FROM absent_docs WHERE id = 1";

    let before = ctx.metrics().await?;
    for _ in 0..2 {
        assert!(
            ctx.simple_query(sql).await.is_err(),
            "origin has no such table"
        );
    }
    resolves_wait(&mut ctx, &before, 2).await?;

    for sql in [
        "CREATE TABLE absent_docs (id int primary key, body text)",
        "INSERT INTO absent_docs VALUES (1, 'a')",
    ] {
        ctx.origin_query(sql, &[]).await?;
    }
    ctx.cdc_apply_settle().await?;
    query_warm(&mut ctx, sql).await?;
    Ok(())
}

/// A bare name is refused on the search_path it was resolved on: the same
/// name on a path that resolves it to a cacheable table is still cached.
#[tokio::test]
async fn test_bare_name_refusal_is_scoped_to_its_search_path() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    for sql in [
        "CREATE SCHEMA tenant",
        "CREATE TABLE tenant.shared_docs (id int NOT NULL, body text)",
        "INSERT INTO tenant.shared_docs VALUES (1, 'tenant')",
        "CREATE TABLE public.shared_docs (id int primary key, body text)",
        "INSERT INTO public.shared_docs VALUES (1, 'public')",
    ] {
        ctx.origin_query(sql, &[]).await?;
    }
    ctx.cdc_apply_settle().await?;
    let sql = "SELECT id, body FROM shared_docs WHERE id = 1";

    let tenant = ctx.proxy_client_connect().await?;
    tenant
        .simple_query("SET search_path = tenant, public")
        .await
        .map_err(Error::other)?;
    let before = ctx.metrics().await?;
    for _ in 0..2 {
        let served = result_rows(&tenant.simple_query(sql).await.map_err(Error::other)?);
        assert_eq!(
            served,
            vec![vec![Some("1".to_owned()), Some("tenant".to_owned())]]
        );
    }
    let after = ctx.metrics_after_outcomes(&before, 2).await?;
    let delta = metrics_delta(&before, &after);
    assert_eq!(delta.queries_cache_hit, 0, "the keyless table forwards");
    assert_eq!(
        delta.cache_writer_resolves, 1,
        "refused once on the tenant path"
    );

    query_warm(&mut ctx, sql).await?;
    Ok(())
}

async fn client_rows(client: &Client, sql: &str) -> Result<Vec<Vec<Option<String>>>, Error> {
    Ok(result_rows(
        &client.simple_query(sql).await.map_err(Error::other)?,
    ))
}

fn doc_row(id: u32, body: &str) -> Vec<Vec<Option<String>>> {
    vec![vec![Some(id.to_string()), Some(body.to_owned())]]
}

/// A bare name is the first relation of that name on the path, as origin
/// reads it: a view in an earlier schema is refused, not passed over for the
/// table of the same name behind it.
#[tokio::test]
async fn test_view_earlier_on_the_path_shadows_a_table() -> Result<(), Error> {
    let mut ctx = TestContext::setup().await?;
    for sql in [
        "CREATE SCHEMA app",
        "CREATE TABLE public.shadowed_docs (id int primary key, body text)",
        "INSERT INTO public.shadowed_docs VALUES (1, 'a'), (2, 'b')",
        "CREATE VIEW app.shadowed_docs AS SELECT id, 'view'::text AS body FROM public.shadowed_docs",
    ] {
        ctx.origin_query(sql, &[]).await?;
    }
    ctx.cdc_apply_settle().await?;

    let app = ctx.proxy_client_connect().await?;
    app.simple_query("SET search_path = app, public")
        .await
        .map_err(Error::other)?;
    let before = ctx.metrics().await?;
    for _ in 0..2 {
        for id in [1, 2] {
            let sql = format!("SELECT id, body FROM shadowed_docs WHERE id = {id}");
            assert_eq!(client_rows(&app, &sql).await?, doc_row(id, "view"));
        }
        ctx.cache_settle().await?;
    }
    let after = ctx.metrics_after_outcomes(&before, 4).await?;
    let delta = metrics_delta(&before, &after);
    assert_eq!(delta.queries_cache_hit, 0, "the view forwards");
    assert_eq!(delta.cache_writer_resolves, 1, "refused once as a view");

    query_warm(&mut ctx, "SELECT id, body FROM shadowed_docs WHERE id = 1").await?;
    Ok(())
}
