//! Origin readiness checks behind `pgcache --check`.
//!
//! A first run usually fails on the origin side (wal_level, privileges, a
//! stale slot) or silently never caches (no primary keys, views, RLS). Each
//! check names one such cause and carries its own remediation, worded for
//! the detected hosting environment. Each check has a `*_load` that queries
//! the origin and a pure `*_evaluate` that turns the rows into a verdict, so
//! the verdict logic is unit-testable without a database.

mod connection;
mod privileges;
mod relations;
mod report;
mod server;

use std::fmt::Display;

use tokio_postgres::Client;

use crate::settings::PreflightSettings;
use privileges::RoleInfo;

pub use report::report_render;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    Pass,
    Warn,
    Fail,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckResult {
    pub name: &'static str,
    pub verdict: Verdict,
    pub finding: String,
    pub remediation: Option<String>,
}

impl CheckResult {
    pub fn pass(name: &'static str, finding: impl Into<String>) -> Self {
        Self {
            name,
            verdict: Verdict::Pass,
            finding: finding.into(),
            remediation: None,
        }
    }

    pub fn warn(
        name: &'static str,
        finding: impl Into<String>,
        remediation: impl Into<String>,
    ) -> Self {
        Self::remediated(name, Verdict::Warn, finding.into(), remediation.into())
    }

    pub fn fail(
        name: &'static str,
        finding: impl Into<String>,
        remediation: impl Into<String>,
    ) -> Self {
        Self::remediated(name, Verdict::Fail, finding.into(), remediation.into())
    }

    fn remediated(
        name: &'static str,
        verdict: Verdict,
        finding: String,
        remediation: String,
    ) -> Self {
        Self {
            name,
            verdict,
            finding,
            remediation: Some(remediation),
        }
    }

    /// A check whose query failed. The origin may still be fine, so this is
    /// a warning rather than a failure.
    pub fn skipped(name: &'static str, error: impl Display) -> Self {
        Self {
            name,
            verdict: Verdict::Warn,
            finding: format!("could not check: {error}"),
            remediation: None,
        }
    }
}

/// Hosting environment, which decides how a remediation is worded.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Environment {
    #[default]
    SelfHosted,
    Rds,
    CloudSql,
    Neon,
}

#[derive(Debug, Default)]
pub struct PreflightReport {
    /// `user@host:port/database` of the origin that was checked.
    pub target: String,
    pub results: Vec<CheckResult>,
}

impl PreflightReport {
    pub fn failed(&self) -> bool {
        self.count(Verdict::Fail) > 0
    }

    pub fn count(&self, verdict: Verdict) -> usize {
        self.results.iter().filter(|r| r.verdict == verdict).count()
    }
}

/// What the later checks need to know about the connecting role. A role
/// that could not be read is taken to hold no special rights, under the
/// user name the settings connect as.
struct RoleFacts {
    name: String,
    superuser: bool,
    bypasses_rls: bool,
    event_triggers_installable: bool,
}

impl RoleFacts {
    fn of(role: Option<&RoleInfo>, origin_user: &str) -> Self {
        match role {
            Some(role) => Self {
                name: role.name.clone(),
                superuser: role.superuser,
                bypasses_rls: role.superuser || role.bypassrls,
                event_triggers_installable: role.event_triggers_installable(),
            },
            None => Self {
                name: origin_user.to_owned(),
                superuser: false,
                bypasses_rls: false,
                event_triggers_installable: false,
            },
        }
    }
}

/// Run every check against the origin. A failed connection ends the run,
/// since nothing else can be observed without one.
pub async fn preflight_run(settings: &PreflightSettings) -> PreflightReport {
    let origin = &settings.origin;
    let mut report = PreflightReport {
        target: format!(
            "{}@{}:{}/{}",
            origin.user, origin.host, origin.port, origin.database
        ),
        results: Vec::new(),
    };

    let client = match connection::origin_connect_check(origin).await {
        Ok((result, client)) => {
            report.results.push(result);
            client
        }
        Err(result) => {
            report.results.push(result);
            return report;
        }
    };

    let environment = server::environment_detect(&client).await;
    let results = &mut report.results;
    server_checks_run(results, &client, settings, environment).await;
    let role = role_checks_run(results, &client, settings, environment).await;
    relation_checks_run(results, &client, settings, &role).await;
    results.push(server::pg_stat_statements_check(&client).await);
    report
}

async fn server_checks_run(
    results: &mut Vec<CheckResult>,
    client: &Client,
    settings: &PreflightSettings,
    environment: Environment,
) {
    results.push(server::server_version_check(client).await);
    results.push(server::wal_level_check(client, environment).await);
    results
        .push(server::replication_slots_check(client, &settings.cdc.slot_name, environment).await);
}

/// The checks on the connecting role and what it may create or connect as.
async fn role_checks_run(
    results: &mut Vec<CheckResult>,
    client: &Client,
    settings: &PreflightSettings,
    environment: Environment,
) -> RoleFacts {
    let role = privileges::role_info_load(client).await;
    let facts = RoleFacts::of(role.as_ref().ok(), &settings.origin.user);
    results.push(match &role {
        Ok(role) => privileges::role_privileges_evaluate(role, &settings.origin, environment),
        Err(e) => CheckResult::skipped("role privileges", e),
    });

    results.push(privileges::cdc_objects_check(client, &settings.cdc).await);
    results.push(
        privileges::schema_signal_check(client, facts.event_triggers_installable, environment)
            .await,
    );
    results.push(connection::replication_connect_check(&settings.replication, environment).await);
    facts
}

/// The checks on the relations pgcache would cache.
async fn relation_checks_run(
    results: &mut Vec<CheckResult>,
    client: &Client,
    settings: &PreflightSettings,
    role: &RoleFacts,
) {
    let relations = match relations::relations_load(client, &settings.table_filter).await {
        Ok(relations) => relations,
        Err(e) => {
            results.push(CheckResult::skipped("tables", e));
            return;
        }
    };
    results.push(relations::table_ownership_evaluate(
        &relations,
        role.superuser,
        &role.name,
    ));
    results.push(relations::primary_keys_evaluate(&relations));
    results.push(relations::views_evaluate(&relations));
    results.push(relations::row_level_security_evaluate(
        &relations,
        role.bypasses_rls,
        &role.name,
    ));
}
