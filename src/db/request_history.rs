mod acknowledgement;
mod activation;
mod bootstrap;
#[path = "../request_history/delivery_pool.rs"]
mod delivery_pool;
#[cfg(test)]
mod key_change_tests;
use super::*;
use crate::request_history::migration::PageOrder;

pub(super) const EVENT_SOURCE_PAGE_SQL: &str = "SELECT 'event' AS source,event_id AS request_id,tenant_id,key_id,event_at AS created_at FROM request_events WHERE event_at >= $1 AND (event_at,event_id) > ($1,$2) ORDER BY event_at,event_id LIMIT $3";

const PENDING_COUNT_SQL: &str = "SELECT (SELECT COUNT(*) FROM request_history_export) + (SELECT COUNT(*) FROM request_history_immutable_outbox i WHERE NOT EXISTS (SELECT 1 FROM request_history_export e WHERE e.revision=i.revision))";
use crate::request_history::{
    HistoryError, HistoryIdentity, HistoryScope, HistorySnapshot, HistoryStatistics,
};

const COLUMNS: &str = "source, request_id, tenant_id, key_id, created_at";

// Migration 21 backfilled both globally unique ownership tables. New sources
// claim their immutable locator in the same transaction as the source row.
// Preserve all four source namespaces, including cross-source ID collisions.
const LOCATED_SOURCES: &str = "(SELECT 'native' AS source, id AS request_id, tenant_id, key_id, created_at FROM request_record_locators
    UNION ALL SELECT 'generation', id, tenant_id, key_id, created_at FROM generation_jobs
    UNION ALL SELECT 'archive', archive_request_id, tenant_id, key_id, source_started_at FROM session_archive_unlinked_requests
    UNION ALL SELECT 'event', id, tenant_id, key_id, created_at FROM request_event_locators) located_sources";

#[derive(Clone, Copy)]
enum DependencyCapture {
    Unlocated,
    Located,
    DistinctRequests,
    ChangedEgressAndProjectedKeys,
    FreshCredentialInserts,
    ProjectedEvents,
}

struct CaptureDefinition {
    table: &'static str,
    event: &'static str,
    name: String,
    body: String,
    manifest: String,
    sql: String,
}

impl Database {
    #[cfg(test)]
    async fn install_prior_terminal_capture(&self) {
        let prior = self
            .history_capture_definitions_with_guards(true, true, true, false)
            .unwrap()
            .into_iter()
            .find(|d| d.name == "history_terminal_projection_outbox_update")
            .unwrap();
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!("CREATE OR REPLACE FUNCTION {}() RETURNS trigger LANGUAGE plpgsql VOLATILE SECURITY INVOKER AS $history${}$history$; COMMENT ON FUNCTION {}() IS '{}';",prior.name,prior.body,prior.name,prior.manifest))).execute(&self.pool).await.unwrap();
    }

    /// A selected ClickHouse reader fails closed if its endpoint is missing.
    pub(crate) async fn history_reader(
        &self,
    ) -> Result<Option<crate::request_history::ClickHouse>, HistoryError> {
        let row =
            sqlx::query("SELECT mode, verification_json FROM request_history_state WHERE id=1")
                .fetch_one(&self.pool)
                .await?;
        if row.try_get::<String, _>("mode")? != "clickhouse" {
            return Ok(None);
        }
        if std::env::var_os("MTC_REQUEST_HISTORY_URL").is_none() {
            return Err(HistoryError::Unavailable);
        }
        let report: Option<String> = row.try_get("verification_json")?;
        if report
            .as_deref()
            .map(serde_json::from_str::<Value>)
            .transpose()?
            .as_ref()
            .and_then(|v| v["read_model_version"].as_i64())
            != Some(crate::request_history::READ_MODEL_VERSION)
        {
            return Err(HistoryError::Changed);
        }
        crate::request_history::ClickHouse::reader_from_env(
            self.http_clients
                .handle(crate::http_settings::HttpPurpose::General),
        )
    }

    pub(crate) async fn history_key_scope(
        &self,
        key_id: Uuid,
    ) -> Result<HistoryScope, HistoryError> {
        let tenant: Option<String> = sqlx::query_scalar("SELECT tenant_id FROM key_records WHERE id = $1 UNION SELECT tenant_id FROM request_history_identities WHERE key_id = $1 UNION SELECT tenant_id FROM request_history_source_ids WHERE key_id = $1 LIMIT 1")
            .bind(key_id.to_string()).fetch_optional(&self.pool).await?;
        Ok(match tenant {
            Some(tenant) => HistoryScope::Key {
                tenant_id: parse_uuid(tenant)?,
                key_id,
            },
            None => HistoryScope::EmptyTenant,
        })
    }

    pub(crate) async fn history_request_list(
        &self,
        client: &crate::request_history::ClickHouse,
        scope: HistoryScope,
        filter: &RequestListFilter,
    ) -> Result<Vec<RequestView>, AppError> {
        let query = crate::request_history_api::query_from_request_filter(scope.clone(), filter)?;
        let mut snapshots = client.snapshots(&query).await?;
        snapshots.truncate(query.limit + usize::from(filter.lookahead));
        snapshots
            .into_iter()
            .map(|snapshot| {
                serde_json::from_value(
                    snapshot
                        .into_list_payload(&scope)
                        .ok_or_else(|| AppError::internal("history_payload_missing"))?,
                )
                .map_err(|_| AppError::internal("history_payload_invalid"))
            })
            .collect()
    }

    pub(crate) async fn history_archive_refs(
        &self,
        client: &crate::request_history::ClickHouse,
        scope: HistoryScope,
        request_id: Uuid,
    ) -> Result<RequestArchiveRefs, AppError> {
        use crate::request_history::{
            Comparison, Dimension, HistoryPredicate, HistoryQuery, PredicateValue,
        };
        let query = HistoryQuery {
            scope: scope.clone(),
            from_created_at: None,
            to_created_at: None,
            cursor: None,
            limit: 1,
            predicates: vec![HistoryPredicate {
                dimension: Dimension::RequestId,
                comparison: Comparison::Equals,
                value: PredicateValue::Uuid(request_id),
            }],
        };
        let snapshot = client
            .snapshots(&query)
            .await?
            .into_iter()
            .next()
            .ok_or(AppError::NotFound)?;
        let mut refs: RequestArchiveRefs =
            serde_json::from_value(snapshot.read_model["archive"].clone())
                .map_err(|_| AppError::internal("history_archive_summary_missing"))?;
        // All read surfaces use the same corrected public entity, even when the
        // locator was captured from a source's more specialized detail reader.
        refs.view = serde_json::from_value(snapshot.payload.ok_or(AppError::NotFound)?)
            .map_err(|_| AppError::internal("history_payload_invalid"))?;
        if matches!(scope, HistoryScope::Key { .. }) {
            refs.view.credential_identity = None;
        }
        self.resolve_history_snapshot_archive(&snapshot.identity, refs)
            .await
    }

    /// Scoped frozen imports retain their own authority even if their UUID
    /// happens to match a native request. Native enrichment also requires the
    /// exact persisted timestamp, not only the public request UUID.
    pub(in crate::db) async fn resolve_history_snapshot_archive(
        &self,
        identity: &HistoryIdentity,
        refs: RequestArchiveRefs,
    ) -> Result<RequestArchiveRefs, AppError> {
        if refs.view.request_id != identity.request_id {
            return Err(AppError::storage("history_archive_identity_mismatch"));
        }
        if identity.source != crate::request_history::HistorySource::Native.as_str()
            || refs.view.created_at != identity.created_at
        {
            return Ok(refs);
        }
        self.resolve_history_raw_archive_roots(identity.tenant_id, identity.key_id, refs)
            .await
    }

    pub(crate) async fn history_session_directory(
        &self,
        tenant_id: Uuid,
        filter: &LogicalSessionListFilter,
        identities: Option<&[(Uuid, String)]>,
    ) -> Result<Vec<crate::request_history::SessionDirectory>, HistoryError> {
        use futures_util::TryStreamExt;
        if matches!(identities, Some([])) {
            return Ok(Vec::new());
        }
        let key_id = filter.key_id.map(|key| key.to_string()).unwrap_or_default();
        // Keep the directory and its optional historical name search on the
        // same exact pairs. A key IN (...) and a separate session IN (...) can
        // cross credentials sharing a cluster.
        let restriction = identities.map_or_else(String::new, |ids| {
            format!(
                " AND (p.key_id,p.cluster_id) IN (VALUES {})",
                super::session_analytics::session_identity_values(ids.len(), 3)
            )
        });
        let scoped = |sql: &'static str| {
            let mut query = sqlx::query(sqlx::AssertSqlSafe(format!("{sql}{restriction}")))
                .bind(tenant_id.to_string())
                .bind(key_id.clone());
            for (key, session) in identities.unwrap_or_default() {
                query = query.bind(key.to_string()).bind(session);
            }
            query
        };
        let mut stream = scoped(
            "SELECT p.key_id,p.cluster_id,p.updated_at,COALESCE(k.alias,'__retired_credential__') AS key_alias,title.title
             FROM conversation_key_clusters p JOIN conversation_clusters c ON c.id=p.cluster_id
             LEFT JOIN key_records k ON k.id=p.key_id AND k.tenant_id=c.tenant_id
             LEFT JOIN session_generated_titles title ON title.tenant_id=c.tenant_id AND title.key_id=p.key_id AND title.session_id=p.cluster_id
             WHERE c.tenant_id=$1 AND ($2='' OR p.key_id=$2)
             AND NOT EXISTS (SELECT 1 FROM key_records wrong WHERE wrong.id=p.key_id AND wrong.tenant_id<>c.tenant_id)",
        )
        .fetch(&self.pool);
        let mut directory = Vec::new();
        while let Some(row) = stream.try_next().await? {
            directory.push(crate::request_history::SessionDirectory {
                key_id: parse_uuid(row.try_get("key_id")?)?,
                session_id: row.try_get("cluster_id")?,
                updated_at: row.try_get("updated_at")?,
                key_alias: row.try_get("key_alias")?,
                title: row.try_get("title")?,
                names: Vec::new(),
            });
        }
        drop(stream);
        // Historical observation names are search terms only. Display uses the
        // generated title above or the latest request's session context.
        if filter.query.is_none() || directory.is_empty() {
            return Ok(directory);
        }
        let indexes = directory
            .iter()
            .enumerate()
            .map(|(index, d)| ((d.key_id.to_string(), d.session_id.clone()), index))
            .collect::<std::collections::HashMap<_, _>>();
        let mut names = scoped(
            "SELECT p.key_id,p.cluster_id,p.session_name FROM conversation_observations p
             JOIN conversation_clusters c ON c.id=p.cluster_id
             WHERE c.tenant_id=$1 AND ($2='' OR p.key_id=$2) AND p.session_name IS NOT NULL",
        )
        .fetch(&self.pool);
        while let Some(row) = names.try_next().await? {
            let identity = (
                row.try_get::<String, _>("key_id")?,
                row.try_get::<String, _>("cluster_id")?,
            );
            if let Some(index) = indexes.get(&identity) {
                directory[*index].names.push(row.try_get("session_name")?);
            }
        }
        Ok(directory)
    }

    fn history_capture_definitions(&self) -> Result<Vec<CaptureDefinition>, HistoryError> {
        self.current_capture_catalog(self.can_drain_deferred_terminal_events())
    }

    fn current_capture_catalog(
        &self,
        generation_receipt_guard: bool,
    ) -> Result<Vec<CaptureDefinition>, HistoryError> {
        self.history_capture_catalog(
            true,
            true,
            generation_receipt_guard,
            true,
            DependencyCapture::ProjectedEvents,
        )
    }

    fn history_capture_definitions_with_upstream_changes(
        &self,
        projected_updates_only: bool,
    ) -> Result<Vec<CaptureDefinition>, HistoryError> {
        self.history_capture_definitions_with_change_guards(projected_updates_only, true)
    }

    fn history_capture_definitions_with_change_guards(
        &self,
        projected_updates_only: bool,
        terminal_lease_guard: bool,
    ) -> Result<Vec<CaptureDefinition>, HistoryError> {
        self.history_capture_definitions_with_guards(
            projected_updates_only,
            terminal_lease_guard,
            self.can_drain_deferred_terminal_events(),
            terminal_lease_guard,
        )
    }

    fn history_capture_definitions_with_guards(
        &self,
        projected_updates_only: bool,
        terminal_lease_guard: bool,
        generation_receipt_guard: bool,
        distinct_terminal_ids: bool,
    ) -> Result<Vec<CaptureDefinition>, HistoryError> {
        self.history_capture_catalog(
            projected_updates_only,
            terminal_lease_guard,
            generation_receipt_guard,
            distinct_terminal_ids,
            if terminal_lease_guard {
                DependencyCapture::FreshCredentialInserts
            } else {
                DependencyCapture::Located
            },
        )
    }

    fn history_capture_catalog(
        &self,
        projected_updates_only: bool,
        terminal_lease_guard: bool,
        generation_receipt_guard: bool,
        distinct_terminal_ids: bool,
        dependencies: DependencyCapture,
    ) -> Result<Vec<CaptureDefinition>, HistoryError> {
        // Keep every other function byte-identical to the preceding catalog.
        let projected_events = matches!(dependencies, DependencyCapture::ProjectedEvents)
            && matches!(self.backend, DatabaseBackend::PostgreSql);
        let fresh_credentials = matches!(
            dependencies,
            DependencyCapture::FreshCredentialInserts | DependencyCapture::ProjectedEvents
        );
        let dependencies = if fresh_credentials {
            DependencyCapture::ChangedEgressAndProjectedKeys
        } else {
            dependencies
        };
        let sources = [
            ("request_events", Some(("event", "event_id", "event_at"))),
            ("request_records", Some(("native", "id", "created_at"))),
            ("generation_jobs", Some(("generation", "id", "created_at"))),
            (
                "session_archive_unlinked_requests",
                Some(("archive", "archive_request_id", "source_started_at")),
            ),
            ("proxy_operational_terminals", None),
            ("pending_proxy_settlements", None),
            ("conversation_observations", None),
            ("request_archive_spools", None),
            ("response_archive_spools", None),
            ("request_egress_attempts", None),
            ("request_upstream_transport_diagnostics", None),
            ("generation_stats_facts", None),
            ("generation_assets", None),
            ("request_stats_facts", None),
            ("terminal_projection_outbox", None),
            ("upstream_accounts", None),
            ("session_archive_correlations", None),
            ("key_records", None),
            ("principals", None),
            ("tenants", None),
        ];
        let mut definitions = Vec::new();
        for (table, identity) in sources {
            let point = !matches!(dependencies, DependencyCapture::Unlocated)
                && matches!(self.backend, DatabaseBackend::PostgreSql)
                && matches!(
                    table,
                    "proxy_operational_terminals"
                        | "pending_proxy_settlements"
                        | "conversation_observations"
                        | "request_archive_spools"
                        | "response_archive_spools"
                        | "request_egress_attempts"
                        | "request_upstream_transport_diagnostics"
                        | "request_stats_facts"
                        | "terminal_projection_outbox"
                        | "request_records"
                );
            for event in ["INSERT", "UPDATE", "DELETE"] {
                // Older catalogs must retain their exact function body and manifest.
                let projected_key = table == "key_records"
                    && matches!(
                        dependencies,
                        DependencyCapture::ChangedEgressAndProjectedKeys
                    );
                let key_update = projected_key && event == "UPDATE";
                let record = if event == "DELETE" { "OLD" } else { "NEW" };
                let select = if let Some((source, id, created_at)) = identity {
                    format!(
                        "SELECT '{source}', {record}.{id}, {record}.tenant_id, {record}.key_id, {record}.{created_at}"
                    )
                } else {
                    let predicate = match table {
                        "session_archive_correlations" => format!(
                            "source = 'archive' AND request_id IN (SELECT archive_request_id FROM session_archive_unlinked_requests WHERE tenant_id = {record}.tenant_id AND source = {record}.source AND external_request_id = {record}.external_request_id)"
                        ),
                        "generation_stats_facts" | "generation_assets" => {
                            format!("source = 'generation' AND request_id = {record}.job_id")
                        }
                        "upstream_accounts" => format!(
                            "request_id IN (SELECT id FROM request_records WHERE upstream_account_id = {record}.id UNION ALL SELECT id FROM generation_jobs WHERE upstream_account_id = {record}.id)"
                        ),
                        "key_records" => format!("key_id = {record}.id"),
                        "principals" => format!(
                            "key_id IN (SELECT id FROM key_records WHERE principal_id = {record}.id)"
                        ),
                        "tenants" => format!("tenant_id = {record}.id"),
                        _ => format!("request_id = {record}.request_id"),
                    };
                    let source = if point {
                        LOCATED_SOURCES
                    } else {
                        "request_history_source_ids"
                    };
                    format!("SELECT {COLUMNS} FROM {source} WHERE {predicate}")
                };
                let select = format!(
                    "{select} {} (SELECT mode FROM request_history_state WHERE id = 1) != 'off'",
                    if identity.is_some() { "WHERE" } else { "AND" }
                );
                let revision = match self.backend {
                    DatabaseBackend::PostgreSql => "nextval('request_history_export_revision_seq')",
                    DatabaseBackend::Sqlite => "excluded.revision",
                };
                let mut enqueue = format!(
                    "INSERT INTO request_history_export ({COLUMNS}) {select} ON CONFLICT (source, request_id) DO UPDATE SET revision = {revision}, snapshot = NULL;"
                );
                // These rows are originals of the request, not inputs to
                // request_events_projection_sql. Native billing comes from
                // request_records; generation_stats_facts is a separate input.
                let request_only = projected_events
                    && matches!(
                        table,
                        "terminal_projection_outbox"
                            | "request_stats_facts"
                            | "request_upstream_transport_diagnostics"
                    );
                let request_sql_len = enqueue.len();
                // The view already selects events by key_id, including events
                // predating the key or lacking a parent request. On PostgreSQL
                // a second pass would scan every event partition again.
                let key_insert = projected_key
                    && event == "INSERT"
                    && matches!(self.backend, DatabaseBackend::PostgreSql);
                if !key_update
                    && !key_insert
                    && !request_only
                    && table != "request_events"
                    && table != "session_archive_unlinked_requests"
                    && table != "session_archive_correlations"
                {
                    let event_predicate = match table {
                        "request_records" | "generation_jobs" => {
                            format!("request_id = {record}.id")
                        }
                        "generation_stats_facts" | "generation_assets" => {
                            format!("request_id = {record}.job_id")
                        }
                        "key_records" => format!("key_id = {record}.id"),
                        "tenants" => format!("tenant_id = {record}.id"),
                        "principals" => format!(
                            "key_id IN (SELECT id FROM key_records WHERE principal_id = {record}.id)"
                        ),
                        "upstream_accounts" => format!(
                            "request_id IN (SELECT id FROM request_records WHERE upstream_account_id = {record}.id UNION ALL SELECT id FROM generation_jobs WHERE upstream_account_id = {record}.id)"
                        ),
                        _ => format!("request_id = {record}.request_id"),
                    };
                    let events = if point {
                        "id, tenant_id, key_id, created_at FROM request_event_locators"
                    } else {
                        "event_id, tenant_id, key_id, event_at FROM request_events"
                    };
                    enqueue.push_str(&format!("INSERT INTO request_history_export ({COLUMNS}) SELECT 'event', {events} WHERE {event_predicate} AND (SELECT mode FROM request_history_state WHERE id = 1) != 'off' ON CONFLICT (source, request_id) DO UPDATE SET revision = {revision}, snapshot = NULL;"));
                }
                if event == "UPDATE" && identity.is_none() {
                    // A correction may move a metadata row between requests.
                    // Both dependencies must get fresh canonical snapshots.
                    let old = enqueue.replace("NEW.", "OLD.");
                    if projected_events && table == "request_egress_attempts" {
                        // Events read the selected snapshot and observation time,
                        // ordered by final_response, observed_at and attempt_id.
                        // Keep the OLD pass unconditional on a request move.
                        enqueue.insert_str(request_sql_len, "IF (OLD.request_id, OLD.final_response, OLD.observed_at, OLD.attempt_id, OLD.snapshot_json) IS DISTINCT FROM (NEW.request_id, NEW.final_response, NEW.observed_at, NEW.attempt_id, NEW.snapshot_json) THEN ");
                        enqueue.push_str(" END IF;");
                    }
                    let distinct_requests = if table == "terminal_projection_outbox" {
                        distinct_terminal_ids && matches!(self.backend, DatabaseBackend::PostgreSql)
                    } else {
                        point
                            && matches!(
                                dependencies,
                                DependencyCapture::DistinctRequests
                                    | DependencyCapture::ChangedEgressAndProjectedKeys
                            )
                    };
                    if distinct_requests {
                        // Both dependency queries are keyed solely by request_id.
                        enqueue.push_str(&format!(
                            "IF OLD.request_id IS DISTINCT FROM NEW.request_id THEN {old} END IF;"
                        ));
                    } else if key_update || (projected_updates_only && table == "upstream_accounts")
                    {
                        // A rename affects one ID. Only an identity move
                        // needs both the old and new dependency sets.
                        match self.backend {
                            DatabaseBackend::PostgreSql => enqueue.push_str(&format!(
                                "IF OLD.id IS DISTINCT FROM NEW.id THEN {old} END IF;"
                            )),
                            DatabaseBackend::Sqlite => enqueue.push_str(&old.replace(
                                " != 'off' ON CONFLICT",
                                " != 'off' AND OLD.id IS NOT NEW.id ON CONFLICT",
                            )),
                        }
                    } else {
                        enqueue.push_str(&old);
                    }
                }
                let identity_guard = if event == "UPDATE" {
                    if let Some((_, id, created_at)) = identity {
                        let changed = format!(
                            "OLD.{id} <> NEW.{id} OR OLD.tenant_id <> NEW.tenant_id OR OLD.key_id <> NEW.key_id OR OLD.{created_at} <> NEW.{created_at}"
                        );
                        match self.backend {
                            DatabaseBackend::PostgreSql => format!(
                                "IF {changed} THEN RAISE EXCEPTION 'request_history_identity_changed'; END IF;"
                            ),
                            DatabaseBackend::Sqlite => format!(
                                "SELECT RAISE(ABORT, 'request_history_identity_changed') WHERE {changed};"
                            ),
                        }
                    } else {
                        String::new()
                    }
                } else {
                    String::new()
                };
                let name = format!("history_{table}_{}", event.to_lowercase());
                let upstream_update =
                    projected_updates_only && table == "upstream_accounts" && event == "UPDATE";
                let generation_event_guard =
                    generation_receipt_guard && table == "generation_jobs" && event == "UPDATE";
                // Session writers lock a tenant with a no-op UPDATE. A new upstream
                // normally has no requests, but restoring an old ID can have both
                // requests and jobs. Avoid scanning the history union in either
                // empty case, preserving the original definitions for upgrades.
                let current_pg = matches!(self.backend, DatabaseBackend::PostgreSql)
                    && !matches!(
                        dependencies,
                        DependencyCapture::Unlocated | DependencyCapture::Located
                    );
                // History joins keys by ID and tenant, then reads alias and principal.
                // Check values, not SET targets: policy edits may repeat the same alias.
                let change_guard = if fresh_credentials
                    && current_pg
                    && event == "INSERT"
                    && matches!(table, "tenants" | "principals" | "key_records")
                {
                    "IF pg_catalog.current_setting('mtc.fresh_credential', true) = (TG_TABLE_NAME::text || ':' || NEW.id) THEN PERFORM pg_catalog.set_config('mtc.fresh_credential', '', true); RETURN NULL; END IF; "
                } else if key_update {
                    "IF OLD.id IS NOT DISTINCT FROM NEW.id AND OLD.tenant_id IS NOT DISTINCT FROM NEW.tenant_id AND OLD.principal_id IS NOT DISTINCT FROM NEW.principal_id AND OLD.alias IS NOT DISTINCT FROM NEW.alias THEN RETURN NULL; END IF; "
                } else if current_pg && table == "tenants" && event == "UPDATE" {
                    "IF OLD IS NOT DISTINCT FROM NEW THEN RETURN NULL; END IF; "
                } else if current_pg && table == "upstream_accounts" && event == "INSERT" {
                    "IF NOT EXISTS (SELECT 1 FROM request_records WHERE upstream_account_id = NEW.id) AND NOT EXISTS (SELECT 1 FROM generation_jobs WHERE upstream_account_id = NEW.id) THEN RETURN NULL; END IF; "
                } else if generation_event_guard
                    && matches!(self.backend, DatabaseBackend::PostgreSql)
                {
                    "IF (to_jsonb(OLD) - 'request_event_envelope_json') IS NOT DISTINCT FROM (to_jsonb(NEW) - 'request_event_envelope_json') THEN RETURN NULL; END IF; "
                } else if upstream_update {
                    "IF OLD.id IS NOT DISTINCT FROM NEW.id AND OLD.name IS NOT DISTINCT FROM NEW.name THEN RETURN NULL; END IF; "
                } else if terminal_lease_guard
                    && event == "UPDATE"
                    && matches!(self.backend, DatabaseBackend::PostgreSql)
                {
                    // Compare every non-lease column (including future fields).
                    // An identity, settlement, archive or delivery change must
                    // still run the complete capture and identity guards.
                    match table {
                        // A retry can match the transport identity but advance
                        // none of the monotonic progress fields.
                        "request_egress_attempts"
                            if matches!(
                                dependencies,
                                DependencyCapture::ChangedEgressAndProjectedKeys
                            ) =>
                        {
                            "IF OLD IS NOT DISTINCT FROM NEW THEN RETURN NULL; END IF; "
                        }
                        "terminal_projection_outbox" => {
                            "IF (to_jsonb(OLD) - ARRAY['lease_owner','lease_expires_at','attempts']) IS NOT DISTINCT FROM (to_jsonb(NEW) - ARRAY['lease_owner','lease_expires_at','attempts']) THEN RETURN NULL; END IF; "
                        }
                        "request_records" => {
                            "IF (to_jsonb(OLD) - ARRAY['proxy_owner_token','proxy_owner_expires_at']) IS NOT DISTINCT FROM (to_jsonb(NEW) - ARRAY['proxy_owner_token','proxy_owner_expires_at']) THEN RETURN NULL; END IF; "
                        }
                        "response_archive_spools" => {
                            "IF OLD.state='capturing' AND (to_jsonb(OLD) - ARRAY['updated_at','expires_at']) IS NOT DISTINCT FROM (to_jsonb(NEW) - ARRAY['updated_at','expires_at']) THEN RETURN NULL; END IF; "
                        }
                        _ => "",
                    }
                } else {
                    ""
                };
                let body = format!(
                    "BEGIN IF (SELECT mode FROM request_history_state WHERE id=1)='off' THEN RETURN NULL; END IF; {change_guard}PERFORM id FROM request_history_state WHERE id = 1 FOR SHARE; IF (SELECT mode FROM request_history_state WHERE id=1)='off' THEN RETURN NULL; END IF; {identity_guard} {enqueue} RETURN NULL; END"
                );
                let manifest = format!(
                    "mtc-history-bootstrap-v1-{}",
                    crate::request_history::canonical_hash(&(1, table, event, &body))?
                );
                let sql = match self.backend {
                    DatabaseBackend::PostgreSql => format!(
                        "CREATE OR REPLACE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql VOLATILE SECURITY INVOKER AS $history${body}$history$;
                         DROP TRIGGER IF EXISTS {name} ON {table};
                         CREATE TRIGGER {name} AFTER {event} ON {table} FOR EACH ROW EXECUTE FUNCTION {name}();
                         ALTER FUNCTION {name}() RESET ALL;
                         COMMENT ON FUNCTION {name}() IS '{manifest}';"
                    ),
                    DatabaseBackend::Sqlite => {
                        let when = if key_update {
                            " WHEN OLD.id IS NOT NEW.id OR OLD.tenant_id IS NOT NEW.tenant_id OR OLD.principal_id IS NOT NEW.principal_id OR OLD.alias IS NOT NEW.alias"
                        } else if upstream_update {
                            " WHEN OLD.id IS NOT NEW.id OR OLD.name IS NOT NEW.name"
                        } else {
                            ""
                        };
                        // SQLite UPDATE OF responds to the statement's target list, so
                        // receipt-only writes cannot enqueue the job or its published events.
                        let event = if generation_event_guard {
                            concat!("UPDATE OF id, tenant_id, key_id, upstream_account_id, reservation_id, ",
                                "public_model, upstream_model, driver, status, request_object, upstream_job_id, ",
                                "result_json, error_code, estimated_units, billed_units, cost_micros, attempt_count, ",
                                "failure_count, next_attempt_at, lease_owner, lease_expires_at, created_at, updated_at, ",
                                "completed_at, client_idempotency_key, request_hash, model_route_id, billing_unit_snapshot, ",
                                "micros_per_unit_snapshot, submission_nonce, staged_assets_json, stats_aggregated_at, ",
                                "delivery_confirmed_at, reconciliation_deadline_at, routing_snapshot")
                        } else {
                            event
                        };
                        format!(
                            "DROP TRIGGER IF EXISTS {name}; CREATE TRIGGER {name} AFTER {event} ON {table}{when} BEGIN {identity_guard} {enqueue} END;"
                        )
                    }
                };
                definitions.push(CaptureDefinition {
                    table,
                    event,
                    name,
                    body,
                    manifest,
                    sql,
                });
            }
        }
        Ok(definitions)
    }

    fn generation_receipt_capture_definition(
        &self,
        guarded: bool,
    ) -> Result<CaptureDefinition, HistoryError> {
        self.current_capture_catalog(guarded)?
            .into_iter()
            .find(|definition| {
                definition.table == "generation_jobs" && definition.event == "UPDATE"
            })
            .ok_or(HistoryError::Mismatch)
    }

    async fn update_capture_matches(
        &self,
        tx: &mut Transaction<'_, Any>,
        definition: &CaptureDefinition,
    ) -> Result<bool, HistoryError> {
        if matches!(self.backend, DatabaseBackend::PostgreSql) {
            return definition.matches(tx).await;
        }
        let actual: Option<String> = sqlx::query_scalar(
            "SELECT sql FROM sqlite_master WHERE type='trigger' AND name=$1 AND tbl_name=$2",
        )
        .bind(&definition.name)
        .bind(definition.table)
        .fetch_optional(&mut **tx)
        .await?;
        let expected = definition
            .sql
            .split_once("; ")
            .map(|(_, create)| create.trim_end_matches(';'));
        Ok(actual.as_deref().is_some_and(|sql| Some(sql) == expected))
    }

    /// Run inside migration 174's ledger transaction before workers accept it.
    /// Only the verified old trigger can be replaced on a capturing database.
    pub(super) async fn upgrade_generation_receipt_capture(
        &self,
        tx: &mut Transaction<'_, Any>,
    ) -> Result<(), HistoryError> {
        let pg = matches!(self.backend, DatabaseBackend::PostgreSql);
        if pg {
            Self::history_bootstrap_maintenance_lock(tx).await?;
        }
        let mode: String = sqlx::query(sqlx::AssertSqlSafe(if pg {
            "SELECT mode FROM request_history_state WHERE id=1 FOR SHARE NOWAIT"
        } else {
            "SELECT mode FROM request_history_state WHERE id=1"
        }))
        .fetch_one(&mut **tx)
        .await?
        .try_get("mode")?;
        if mode == "off" {
            return Ok(());
        }
        if pg {
            self.upgrade_history_dependencies(tx).await?;
        } else {
            let key_update = |version| {
                self.history_capture_catalog(true, true, true, true, version)?
                    .into_iter()
                    .find(|d| d.name == "history_key_records_update")
                    .ok_or(HistoryError::Mismatch)
            };
            let next = key_update(DependencyCapture::ChangedEgressAndProjectedKeys)?;
            if !self.update_capture_matches(tx, &next).await? {
                let previous = key_update(DependencyCapture::Unlocated)?;
                if !self.update_capture_matches(tx, &previous).await? {
                    return Err(HistoryError::Verification(
                        "unknown key update capture trigger",
                    ));
                }
                sqlx::raw_sql(sqlx::AssertSqlSafe(next.sql.clone()))
                    .execute(&mut **tx)
                    .await?;
                if !self.update_capture_matches(tx, &next).await? {
                    return Err(HistoryError::Verification("key update capture upgrade"));
                }
            }
        }
        let next = self.generation_receipt_capture_definition(true)?;
        if !self.update_capture_matches(tx, &next).await? {
            let previous = self.generation_receipt_capture_definition(false)?;
            if !self.update_capture_matches(tx, &previous).await? {
                return Err(HistoryError::Verification(
                    "unknown generation update capture trigger",
                ));
            }
            if pg {
                sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                    "CREATE OR REPLACE FUNCTION {}() RETURNS trigger LANGUAGE plpgsql VOLATILE SECURITY INVOKER AS $history${}$history$; COMMENT ON FUNCTION {}() IS '{}';",
                    next.name, next.body, next.name, next.manifest,
                ))).execute(&mut **tx).await?;
            } else {
                sqlx::raw_sql(sqlx::AssertSqlSafe(next.sql.clone()))
                    .execute(&mut **tx)
                    .await?;
            }
            if !self.update_capture_matches(tx, &next).await? {
                return Err(HistoryError::Verification(
                    "generation update capture upgrade",
                ));
            }
        }
        Ok(())
    }

    /// A staged table alone does not prove the worker and producer can safely
    /// write generation receipts in an already capturing database.
    pub(super) async fn verify_generation_receipt_capture(&self) -> Result<(), sqlx::Error> {
        if !self.can_drain_deferred_terminal_events() {
            return Ok(());
        }
        let mut tx = self.pool.begin().await?;
        if matches!(self.backend, DatabaseBackend::PostgreSql) {
            sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                .execute(&mut *tx)
                .await?;
        }
        self.verify_generation_receipt_capture_in(&mut tx).await?;
        tx.commit().await
    }

    pub(super) async fn verify_generation_receipt_capture_in(
        &self,
        tx: &mut Transaction<'_, Any>,
    ) -> Result<(), sqlx::Error> {
        let mode: String = sqlx::query_scalar("SELECT mode FROM request_history_state WHERE id=1")
            .fetch_one(&mut **tx)
            .await?;
        if mode != "off" {
            let definition = self
                .generation_receipt_capture_definition(true)
                .map_err(|error| sqlx::Error::Protocol(error.to_string()))?;
            if !self
                .update_capture_matches(tx, &definition)
                .await
                .map_err(|error| sqlx::Error::Protocol(error.to_string()))?
            {
                return Err(sqlx::Error::Protocol(
                    "generation receipt capture trigger must be upgraded before startup".into(),
                ));
            }
        }
        Ok(())
    }

    // Call after taking the exclusive history state row lock. Producers
    // freeze their captures under its shared lock before committing a marker.
    async fn require_operational_events_drained(
        &self,
        transaction: &mut Transaction<'_, Any>,
    ) -> Result<(), HistoryError> {
        if self.can_drain_deferred_terminal_events() {
            let pending: i64 = sqlx::query_scalar(
                "SELECT CAST(CASE WHEN EXISTS (SELECT 1 FROM proxy_operational_terminals WHERE finished_event_pending=1)
                 OR EXISTS (SELECT 1 FROM request_record_locators WHERE finished_event_envelope_json IS NOT NULL)
                 OR EXISTS (SELECT 1 FROM generation_jobs WHERE request_event_envelope_json IS NOT NULL)
                 OR EXISTS (SELECT 1 FROM request_record_locators WHERE archive_event_envelope_json IS NOT NULL)
                 THEN 1 ELSE 0 END AS BIGINT)",
            )
            .fetch_one(&mut **transaction)
            .await?;
            if pending != 0 {
                return Err(HistoryError::Changed);
            }
        }
        Ok(())
    }

    pub async fn history_start(&self) -> Result<(), HistoryError> {
        let definitions = self.history_capture_definitions()?;
        let mut transaction = self.pool.begin().await?;
        if matches!(self.backend, DatabaseBackend::PostgreSql) {
            Self::history_require_unprepared(&mut transaction).await?;
            let tables = definitions
                .chunks(3)
                .map(|group| group[0].table)
                .collect::<Vec<_>>()
                .join(", ");
            sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                "LOCK TABLE {tables} IN SHARE ROW EXCLUSIVE MODE NOWAIT"
            )))
            .execute(&mut *transaction)
            .await?;
            Self::history_bootstrap_maintenance_lock(&mut transaction).await?;
        }
        for definition in definitions {
            sqlx::raw_sql(sqlx::AssertSqlSafe(definition.sql))
                .execute(&mut *transaction)
                .await?;
        }
        sqlx::query(
            "UPDATE request_history_state SET mode = 'shadow' WHERE id = 1 AND mode = 'off'",
        )
        .execute(&mut *transaction)
        .await?;
        self.require_operational_events_drained(&mut transaction)
            .await?;
        if matches!(self.backend, DatabaseBackend::PostgreSql) {
            Self::history_mark_activation(&mut transaction).await?;
        }
        transaction.commit().await?;
        Ok(())
    }

    /// Reset only source checkpoints; durable pending revisions remain intact.
    pub async fn history_refresh(&self) -> Result<(), HistoryError> {
        let mut tx = self.begin_write_transaction().await?;
        sqlx::query("UPDATE request_history_state SET mode = 'shadow', verified_revision = NULL, verification_json = NULL WHERE id = 1").execute(&mut *tx).await?;
        self.require_operational_events_drained(&mut tx).await?;
        let pending: i64 = sqlx::query_scalar(PENDING_COUNT_SQL)
            .fetch_one(&mut *tx)
            .await?;
        if pending != 0 {
            return Err(HistoryError::Changed);
        }
        if matches!(self.backend, DatabaseBackend::PostgreSql) {
            sqlx::query("UPDATE request_history_activation SET baseline_owner=NULL,baseline_epoch=NULL WHERE id=1")
                .execute(&mut *tx).await?;
        }
        sqlx::query("UPDATE request_history_backfill SET after_id = '', after_created_at = NULL, legacy_after_id = NULL, done = 0")
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn history_mode(&self) -> Result<String, HistoryError> {
        Ok(
            sqlx::query_scalar("SELECT mode FROM request_history_state WHERE id = 1")
                .fetch_one(&self.pool)
                .await?,
        )
    }

    pub(crate) async fn history_scope(
        &self,
        tenant: Option<&str>,
    ) -> Result<HistoryScope, HistoryError> {
        let Some(tenant) = tenant else {
            return Ok(HistoryScope::GlobalOperator);
        };
        let id: Option<String> =
            sqlx::query_scalar("SELECT id FROM tenants WHERE external_id = $1")
                .bind(tenant)
                .fetch_optional(&self.pool)
                .await?;
        Ok(match id {
            Some(id) => HistoryScope::Tenant(parse_uuid(id)?),
            None => HistoryScope::EmptyTenant,
        })
    }

    pub(crate) async fn history_source_event_page(
        &self,
        after: i64,
        after_id: Option<Uuid>,
        limit: i64,
    ) -> Result<Vec<HistoryIdentity>, HistoryError> {
        let rows = sqlx::query(EVENT_SOURCE_PAGE_SQL)
            .bind(after)
            .bind(after_id.map(|id| id.to_string()).unwrap_or_default())
            .bind(limit)
            .fetch_all(&self.pool)
            .await?;
        rows.iter().map(history_identity).collect()
    }

    pub async fn history_backfill_page(&self, page_size: i64) -> Result<usize, HistoryError> {
        self.history_backfill_page_after_ready(page_size, std::future::ready(Ok(())))
            .await
    }

    pub(super) async fn history_backfill_page_after_ready(
        &self,
        page_size: i64,
        ready: impl std::future::Future<Output = Result<(), HistoryError>>,
    ) -> Result<usize, HistoryError> {
        self.history_backfill_source_page_after_ready(page_size, None, None, ready)
            .await
            .map(|report| report.visited)
    }

    pub async fn history_backfill_source_page(
        &self,
        page_size: i64,
        source: Option<crate::request_history::HistorySource>,
    ) -> Result<usize, HistoryError> {
        self.history_backfill_source_page_after_ready(
            page_size,
            source,
            None,
            std::future::ready(Ok(())),
        )
        .await
        .map(|report| report.visited)
    }

    pub async fn history_backfill_expected_page(
        &self,
        page_size: i64,
        expected: &crate::request_history::HistoryBackfillCheckpoint,
    ) -> Result<crate::request_history::HistoryBackfillPageReport, HistoryError> {
        let source = match expected.source.as_str() {
            "native" => crate::request_history::HistorySource::Native,
            "event" => crate::request_history::HistorySource::Event,
            _ => {
                return Err(HistoryError::Invalid(
                    "expected checkpoint requires native or event",
                ));
            }
        };
        if !(1..=64).contains(&page_size) {
            return Err(HistoryError::Invalid(
                "expected checkpoint page size must be 1..64",
            ));
        }
        self.history_backfill_source_page_after_ready(
            page_size,
            Some(source),
            Some(expected),
            std::future::ready(Ok(())),
        )
        .await
    }

    async fn history_backfill_source_page_after_ready(
        &self,
        page_size: i64,
        source: Option<crate::request_history::HistorySource>,
        expected: Option<&crate::request_history::HistoryBackfillCheckpoint>,
        ready: impl std::future::Future<Output = Result<(), HistoryError>>,
    ) -> Result<crate::request_history::HistoryBackfillPageReport, HistoryError> {
        if expected.is_some() && self.history_mode().await? != "shadow" {
            return Err(HistoryError::Changed);
        }
        if page_size <= 0 || self.history_mode().await? == "off" {
            return Err(HistoryError::Invalid(
                "start history capture before backfill; page_size must be positive",
            ));
        }
        if expected.is_none() && !self.history_capture_horizon_ready().await? {
            return Err(HistoryError::Changed);
        }
        ready.await?;
        let mut transaction = self.pool.begin().await?;
        let work = async {
            if matches!(self.backend, DatabaseBackend::PostgreSql) {
                if expected.is_some() {
                    // Maintenance-only limits: rollback this page on contention;
                    // never change request/worker pool defaults or retry here.
                    sqlx::query("SET LOCAL lock_timeout='100ms'")
                        .execute(&mut *transaction)
                        .await?;
                    sqlx::query("SET LOCAL statement_timeout='5s'")
                        .execute(&mut *transaction)
                        .await?;
                }
                // Backfill also allocates global revisions and must participate in
                // the same commit barrier as source triggers.
                sqlx::query(if expected.is_some() {
                    "SELECT id FROM request_history_state WHERE id=1 FOR SHARE NOWAIT"
                } else {
                    "SELECT id FROM request_history_state WHERE id=1 FOR SHARE"
                })
                .execute(&mut *transaction)
                .await?;
                let covered: bool = sqlx::query_scalar(
                "SELECT phase IN ('drained','legacy') FROM request_history_activation WHERE id=1",
            )
            .fetch_one(&mut *transaction)
            .await?;
                if !covered {
                    return Err(HistoryError::Changed);
                }
            }
            let mode: String =
                sqlx::query_scalar("SELECT mode FROM request_history_state WHERE id=1")
                    .fetch_one(&mut *transaction)
                    .await?;
            if expected.is_some() && mode != "shadow" {
                return Err(HistoryError::Changed);
            }
            let epoch: i64 =
                sqlx::query_scalar("SELECT epoch FROM request_history_activation WHERE id=1")
                    .fetch_one(&mut *transaction)
                    .await?;
            let lock = if matches!(self.backend, DatabaseBackend::PostgreSql) {
                if expected.is_some() {
                    " FOR UPDATE NOWAIT"
                } else {
                    " FOR UPDATE"
                }
            } else {
                ""
            };
            let sql = format!(
                "SELECT source, after_id, after_created_at, legacy_after_id, done FROM request_history_backfill WHERE (CAST($1 AS TEXT) IS NULL OR source=$1) AND (done=0 OR $2=1) ORDER BY source LIMIT 1{lock}"
            );
            let Some(checkpoint) = sqlx::query(sqlx::AssertSqlSafe(sql))
                .bind(source.map(crate::request_history::HistorySource::as_str))
                .bind(i64::from(expected.is_some()))
                .fetch_optional(&mut *transaction)
                .await?
            else {
                if expected.is_some() {
                    return Err(HistoryError::Changed);
                }
                return Ok(crate::request_history::HistoryBackfillPageReport {
                    before: None,
                    after: None,
                    visited: 0,
                    actually_enqueued: 0,
                    covered: 0,
                    conflict: 0,
                    identities: Vec::new(),
                });
            };
            let source: String = checkpoint.try_get("source")?;
            let after: String = checkpoint.try_get("after_id")?;
            let event_after: Option<i64> = checkpoint.try_get("after_created_at")?;
            let legacy_after: Option<String> = checkpoint.try_get("legacy_after_id")?;
            let before = crate::request_history::HistoryBackfillCheckpoint {
                source: source.clone(),
                after_id: after.clone(),
                after_created_at: event_after,
                legacy_after_id: legacy_after.clone(),
                epoch,
                done: checkpoint.try_get::<i64, _>("done")? != 0,
            };
            if expected.is_some_and(|expected| expected != &before) {
                return Err(HistoryError::Changed);
            }
            let mut report = crate::request_history::HistoryBackfillPageReport {
                before: Some(before.clone()),
                after: Some(before),
                visited: 0,
                actually_enqueued: 0,
                covered: 0,
                conflict: 0,
                identities: Vec::new(),
            };
            if expected.is_some()
                && report
                    .before
                    .as_ref()
                    .is_some_and(|checkpoint| checkpoint.done)
            {
                return Ok(report);
            }
            let legacy_scan = source == "event"
                && (legacy_after.is_some() || (event_after.is_none() && !after.is_empty()));
            let rows = if source == "event" {
                // Event IDs need not follow event time. A legacy UUID cursor gets
                // one complete time-ordered pass; existing durable receipts below
                // preserve revisions already captured or delivered.
                sqlx::query(EVENT_SOURCE_PAGE_SQL)
                    .bind(event_after.unwrap_or(i64::MIN))
                    .bind(if event_after.is_some() {
                        after.as_str()
                    } else {
                        ""
                    })
                    .bind(page_size)
                    .fetch_all(&mut *transaction)
                    .await?
            } else {
                let sql = format!(
                    "SELECT {COLUMNS} FROM request_history_source_ids WHERE source = $1 AND request_id > $2 ORDER BY request_id LIMIT $3"
                );
                sqlx::query(sqlx::AssertSqlSafe(sql))
                    .bind(&source)
                    .bind(&after)
                    .bind(page_size)
                    .fetch_all(&mut *transaction)
                    .await?
            };
            for row in &rows {
                let inserted = sqlx::query("INSERT INTO request_history_export (source, request_id, tenant_id, key_id, created_at) SELECT $1, $2, $3, $4, $5 WHERE $6 = 0 OR NOT EXISTS (SELECT 1 FROM request_history_identities i WHERE i.source=$1 AND i.request_id=$2 AND i.tenant_id=$3 AND i.key_id=$4 AND i.created_at=$5 AND ((i.acknowledged_revision=i.head_revision AND i.acknowledged_hash IS NOT NULL AND LENGTH(i.acknowledged_hash)=64) OR EXISTS (SELECT 1 FROM request_history_immutable_outbox o WHERE o.revision=i.head_revision AND o.source=i.source AND o.request_id=i.request_id AND o.tenant_id=i.tenant_id AND o.key_id=i.key_id AND o.created_at=i.created_at))) ON CONFLICT (source, request_id) DO NOTHING")
                .bind(&source).bind(row.try_get::<String, _>("request_id")?)
                .bind(row.try_get::<String, _>("tenant_id")?).bind(row.try_get::<String, _>("key_id")?)
                .bind(row.try_get::<i64, _>("created_at")?).bind(i64::from(legacy_scan)).execute(&mut *transaction).await?;
                if expected.is_none() {
                    continue;
                }
                let id: String = row.try_get("request_id")?;
                let tenant: String = row.try_get("tenant_id")?;
                let key: String = row.try_get("key_id")?;
                let created: i64 = row.try_get("created_at")?;
                let journal = sqlx::query("SELECT revision,tenant_id,key_id,created_at FROM request_history_export WHERE source=$1 AND request_id=$2")
                .bind(&source).bind(&id).fetch_optional(&mut *transaction).await?;
                let receipt = sqlx::query("SELECT head_revision,acknowledged_revision,acknowledged_hash FROM request_history_identities WHERE source=$1 AND request_id=$2 AND tenant_id=$3 AND key_id=$4 AND created_at=$5")
                .bind(&source).bind(&id).bind(&tenant).bind(&key).bind(created).fetch_optional(&mut *transaction).await?;
                let journal_exists = journal.is_some();
                let mut revision = None;
                let mut acknowledged_revision = None;
                let mut acknowledged_hash = None;
                let mut immutable_present = false;
                if let Some(journal) = journal {
                    if journal.try_get::<String, _>("tenant_id")? != tenant
                        || journal.try_get::<String, _>("key_id")? != key
                        || journal.try_get::<i64, _>("created_at")? != created
                    {
                        return Err(HistoryError::Changed);
                    }
                    revision = Some(journal.try_get::<i64, _>("revision")?);
                }
                if let Some(receipt) = receipt {
                    let head: i64 = receipt.try_get("head_revision")?;
                    let ack: Option<i64> = receipt.try_get("acknowledged_revision")?;
                    let hash: Option<String> = receipt.try_get("acknowledged_hash")?;
                    if let (Some(ack), Some(hash)) = (ack, hash)
                        && hash.len() == 64
                        && hash.bytes().all(|byte| byte.is_ascii_hexdigit())
                    {
                        acknowledged_revision = Some(ack);
                        acknowledged_hash = Some(hash);
                    }
                    if !journal_exists {
                        if acknowledged_revision == Some(head) {
                            revision = Some(head);
                        } else {
                            immutable_present=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM request_history_immutable_outbox WHERE revision=$1 AND source=$2 AND request_id=$3 AND tenant_id=$4 AND key_id=$5 AND created_at=$6)")
                            .bind(head).bind(&source).bind(&id).bind(&tenant).bind(&key).bind(created).fetch_one(&mut *transaction).await?;
                            if immutable_present {
                                revision = Some(head);
                            }
                        }
                    }
                }
                // A source key collision is not coverage. Never advance past an
                // identity unless this transaction sees its exact durable duty.
                let revision = revision.ok_or(HistoryError::Changed)?;
                let acknowledged = acknowledged_revision == Some(revision);
                if inserted.rows_affected() == 1 {
                    report.actually_enqueued += 1;
                } else if acknowledged && !journal_exists {
                    report.covered += 1;
                } else {
                    report.conflict += 1;
                }
                let proof = if inserted.rows_affected() == 1 {
                    "enqueued"
                } else if acknowledged && !journal_exists {
                    "acknowledged"
                } else if journal_exists {
                    "journal_pending"
                } else if immutable_present {
                    "immutable_pending"
                } else {
                    return Err(HistoryError::Changed);
                };
                report.identities.push(serde_json::json!({"source":source,"request_id":id,"tenant_id":tenant,"key_id":key,"created_at":created,"revision":revision,"acknowledged_revision":acknowledged_revision,"acknowledged_hash":acknowledged_hash,"revision_acknowledged":acknowledged,"proof":proof}));
            }
            let after = rows
                .last()
                .map(|row| row.try_get::<String, _>("request_id"))
                .transpose()?
                .unwrap_or(after.clone());
            if source == "event" {
                let time = rows
                    .last()
                    .map(|row| row.try_get::<i64, _>("created_at"))
                    .transpose()?
                    .or(event_after);
                sqlx::query("UPDATE request_history_backfill SET legacy_after_id=CASE WHEN after_created_at IS NULL AND after_id<>'' THEN after_id ELSE legacy_after_id END,after_created_at=$1 WHERE source='event'")
                .bind(time).execute(&mut *transaction).await?;
            }
            sqlx::query(
                "UPDATE request_history_backfill SET after_id = $1, done = $2 WHERE source = $3",
            )
            .bind(&after)
            .bind(i64::from(rows.len() < page_size as usize))
            .bind(&source)
            .execute(&mut *transaction)
            .await?;
            report.visited = rows.len();
            report.after = Some(crate::request_history::HistoryBackfillCheckpoint {
                source: source.clone(),
                after_id: after,
                after_created_at: if source == "event" {
                    rows.last()
                        .map(|row| row.try_get::<i64, _>("created_at"))
                        .transpose()?
                        .or(event_after)
                } else {
                    event_after
                },
                legacy_after_id: if source == "event"
                    && event_after.is_none()
                    && !report.before.as_ref().unwrap().after_id.is_empty()
                {
                    Some(report.before.as_ref().unwrap().after_id.clone())
                } else {
                    legacy_after
                },
                epoch,
                done: rows.len() < page_size as usize,
            });
            Ok::<_, HistoryError>(report)
        };
        let report = if expected.is_some() {
            // Dropping only pre-COMMIT SQL work rolls back the open page.
            tokio::time::timeout(std::time::Duration::from_secs(8), work)
                .await
                .map_err(|_| HistoryError::Changed)??
        } else {
            work.await?
        };
        // Do not cancel a COMMIT after sending it. A connection error can have
        // an unknown result; operators must read the exact persisted cursor.
        if let Err(error) = transaction.commit().await {
            if expected.is_some() {
                tracing::warn!(diagnostic=%HistoryError::Sql(error).safe_diagnostic(),"history backfill commit outcome unknown");
                return Err(HistoryError::Verification(
                    "backfill commit outcome unknown; read exact checkpoint before retry",
                ));
            }
            return Err(error.into());
        }
        Ok(report)
    }

    pub async fn history_backfill_done(&self) -> Result<bool, HistoryError> {
        let remaining: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM request_history_backfill WHERE done = 0")
                .fetch_one(&self.pool)
                .await?;
        Ok(remaining == 0)
    }

    pub async fn history_pending(
        &self,
        page_size: i64,
    ) -> Result<Vec<HistorySnapshot>, HistoryError> {
        self.history_pending_through(page_size, None).await
    }

    pub(crate) async fn history_pending_through(
        &self,
        page_size: i64,
        ceiling: Option<i64>,
    ) -> Result<Vec<HistorySnapshot>, HistoryError> {
        self.history_pending_scoped(page_size, ceiling, None).await
    }

    pub(crate) async fn history_pending_scoped(
        &self,
        page_size: i64,
        ceiling: Option<i64>,
        scope: Option<&crate::request_history::ExactEventExport>,
    ) -> Result<Vec<HistorySnapshot>, HistoryError> {
        self.history_pending_ordered(page_size, ceiling, scope, PageOrder::Oldest)
            .await
    }

    pub(crate) async fn history_pending_ordered(
        &self,
        page_size: i64,
        ceiling: Option<i64>,
        scope: Option<&crate::request_history::ExactEventExport>,
        order: PageOrder,
    ) -> Result<Vec<HistorySnapshot>, HistoryError> {
        let started = std::time::Instant::now();
        let captured = self
            .history_capture_pending_scoped(page_size, ceiling, scope, order)
            .await?;
        let capture_ms = started.elapsed().as_millis() as u64;
        let phase = std::time::Instant::now();
        let reused_capture_page = captured.is_some();
        let immutable = match captured {
            Some(rows) => self.prepare_immutable_history_page(rows).await?,
            None => {
                self.history_immutable_pending_scoped(page_size, ceiling, scope, order)
                    .await?
            }
        };
        if !immutable.is_empty() {
            tracing::info!(
                rows = immutable.len(),
                reused_capture_page,
                capture_ms,
                build_envelope_ms = phase.elapsed().as_millis() as u64,
                "request history capture storage timings"
            );
        }
        if !immutable.is_empty() {
            return Ok(immutable);
        }
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!("SELECT revision, source, request_id, tenant_id, key_id, created_at, snapshot FROM request_history_export WHERE revision <= COALESCE($2,9223372036854775807) AND ($3 IS NULL OR (revision=$3 AND source=$8 AND request_id=$4 AND tenant_id=$5 AND key_id=$6 AND created_at=$7 AND snapshot IS NOT NULL)) ORDER BY revision {} LIMIT $1", order.sql())))
            .bind(page_size).bind(ceiling).bind(scope.map(|s|s.revision)).bind(scope.map(|s|s.identity.request_id.to_string())).bind(scope.map(|s|s.identity.tenant_id.to_string())).bind(scope.map(|s|s.identity.key_id.to_string())).bind(scope.map(|s|s.identity.created_at)).bind(scope.map(|s|s.identity.source.as_str())).fetch_all(&self.pool).await?;
        let mut snapshots = Vec::new();
        for row in rows {
            let revision: i64 = row.try_get("revision")?;
            let frozen: Option<String> = row.try_get("snapshot")?;
            if let Some(frozen) = frozen {
                let snapshot: HistorySnapshot = serde_json::from_str(&frozen)?;
                if scope.is_some_and(|scope| !scope.matches(&snapshot)) {
                    return Err(HistoryError::Mismatch);
                }
                snapshots.push(snapshot);
                continue;
            }
            let identity = history_identity(&row)?;
            let snapshot = self.history_snapshot(identity, revision).await?;
            if scope.is_some_and(|scope| !scope.matches(&snapshot)) {
                return Err(HistoryError::Mismatch);
            }
            let frozen = serde_json::to_string(&snapshot)?;
            let stored: Option<String> = sqlx::query_scalar("UPDATE request_history_export SET snapshot = COALESCE(snapshot, $1) WHERE revision = $2 AND source=$3 AND request_id=$4 AND tenant_id=$5 AND key_id=$6 AND created_at=$7 RETURNING snapshot")
                .bind(frozen).bind(revision).bind(&snapshot.identity.source).bind(snapshot.identity.request_id.to_string()).bind(snapshot.identity.tenant_id.to_string()).bind(snapshot.identity.key_id.to_string()).bind(snapshot.identity.created_at).fetch_optional(&self.pool).await?;
            if let Some(stored) = stored {
                snapshots.push(serde_json::from_str(&stored)?);
            }
        }
        Ok(snapshots)
    }

    pub async fn history_acknowledge(
        &self,
        snapshots: &[HistorySnapshot],
    ) -> Result<(), HistoryError> {
        self.history_acknowledge_count(snapshots).await.map(|_| ())
    }

    pub(crate) async fn history_acknowledge_count(
        &self,
        snapshots: &[HistorySnapshot],
    ) -> Result<usize, HistoryError> {
        let snapshots = snapshots.iter().collect::<Vec<_>>();
        self.history_acknowledge_refs(&snapshots, None).await
    }

    pub(crate) async fn history_acknowledge_refs(
        &self,
        snapshots: &[&HistorySnapshot],
        expected_native_head: Option<i64>,
    ) -> Result<usize, HistoryError> {
        self.history_acknowledge_leased(None, snapshots, expected_native_head)
            .await
    }

    /// Commit the ACK on the same connection that owns the delivery locks.
    /// A cancelled/ambiguous COMMIT must not release them on another connection.
    pub(crate) async fn history_acknowledge_leased(
        &self,
        lease: Option<Transaction<'static, Any>>,
        snapshots: &[&HistorySnapshot],
        expected_native_head: Option<i64>,
    ) -> Result<usize, HistoryError> {
        let mut transaction = match lease {
            Some(transaction) => transaction,
            None => self.pool.begin().await?,
        };
        let acknowledged = acknowledgement::remove_deliveries(&mut transaction, snapshots).await?;
        // Keep the normal journal -> identity lock order. A source update can
        // advance the head during CH I/O; roll back both journal removals if
        // it won. Never hold the identity lock across a remote request.
        if let Some(revision) = expected_native_head {
            let [snapshot] = snapshots else {
                return Err(HistoryError::Mismatch);
            };
            let id = &snapshot.identity;
            if id.source != "native" || snapshot.revision != revision {
                return Err(HistoryError::Mismatch);
            }
            let lock = match self.backend {
                DatabaseBackend::PostgreSql => " FOR UPDATE NOWAIT",
                DatabaseBackend::Sqlite => "",
            };
            let head = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
                "SELECT head_revision FROM request_history_identities WHERE source='native'
                 AND request_id=$1 AND tenant_id=$2 AND key_id=$3 AND created_at=$4{lock}"
            )))
            .bind(id.request_id.to_string())
            .bind(id.tenant_id.to_string())
            .bind(id.key_id.to_string())
            .bind(id.created_at)
            .fetch_optional(&mut *transaction)
            .await?;
            if head != Some(revision) {
                return Err(HistoryError::Changed);
            }
        }
        acknowledgement::record_receipts(&mut transaction, acknowledged.iter().copied()).await?;
        self.allocation_history_acknowledged(&mut transaction, acknowledged.iter().copied())
            .await?;
        transaction.commit().await?;
        Ok(acknowledged.len())
    }

    pub async fn history_pending_count(&self) -> Result<i64, HistoryError> {
        Ok(sqlx::query_scalar(PENDING_COUNT_SQL)
            .fetch_one(&self.pool)
            .await?)
    }

    pub async fn history_revision(&self) -> Result<i64, HistoryError> {
        let sql = match self.backend {
            DatabaseBackend::PostgreSql => {
                "SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM request_history_export_revision_seq"
            }
            DatabaseBackend::Sqlite => {
                "SELECT COALESCE((SELECT seq FROM sqlite_sequence WHERE name = 'request_history_export'), 0)"
            }
        };
        Ok(sqlx::query_scalar(sql).fetch_one(&self.pool).await?)
    }

    pub async fn history_save_verification(
        &self,
        revision: i64,
        report: &Value,
    ) -> Result<(), HistoryError> {
        let mut transaction = self.pool.begin().await?;
        if matches!(self.backend, DatabaseBackend::PostgreSql) {
            sqlx::query("SELECT id FROM request_history_state WHERE id=1 FOR SHARE")
                .fetch_one(&mut *transaction)
                .await?;
            let proved: bool = sqlx::query_scalar(activation::ACTIVATION_PROOF_SQL)
                .fetch_one(&mut *transaction)
                .await?;
            if !proved {
                return Err(HistoryError::Changed);
            }
        }
        sqlx::query("UPDATE request_history_state SET verified_revision = $1, verification_json = $2 WHERE id = 1")
            .bind(revision).bind(serde_json::to_string(report)?).execute(&mut *transaction).await?;
        transaction.commit().await?;
        Ok(())
    }

    pub async fn history_switch(&self, clickhouse: bool) -> Result<(), HistoryError> {
        if clickhouse && matches!(self.backend, DatabaseBackend::PostgreSql) {
            let client = crate::request_history::ClickHouse::reader_from_env(
                self.http_clients
                    .handle(crate::http_settings::HttpPurpose::General),
            )?
            .ok_or(HistoryError::Unavailable)?;
            return self.history_switch_watermark(&client).await;
        }
        if clickhouse && !self.history_activation_baseline_proved().await? {
            return Err(HistoryError::Changed);
        }
        let mut transaction = self.begin_write_transaction().await?;
        if clickhouse {
            let lock = if matches!(self.backend, DatabaseBackend::PostgreSql) {
                " FOR UPDATE"
            } else {
                ""
            };
            let revision: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT verified_revision FROM request_history_state WHERE id = 1{lock}"
            )))
            .fetch_one(&mut *transaction)
            .await?;
            if matches!(self.backend, DatabaseBackend::PostgreSql) {
                let proved: bool = sqlx::query_scalar(activation::ACTIVATION_PROOF_SQL)
                    .fetch_one(&mut *transaction)
                    .await?;
                if !proved {
                    return Err(HistoryError::Changed);
                }
            }
            let report: Option<String> = sqlx::query_scalar(
                "SELECT verification_json FROM request_history_state WHERE id = 1",
            )
            .fetch_one(&mut *transaction)
            .await?;
            if report
                .as_deref()
                .map(serde_json::from_str::<Value>)
                .transpose()?
                .as_ref()
                .and_then(|v| v["read_model_version"].as_i64())
                != Some(crate::request_history::READ_MODEL_VERSION)
            {
                return Err(HistoryError::Changed);
            }
            let revision_sql = match self.backend {
                DatabaseBackend::PostgreSql => {
                    "SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM request_history_export_revision_seq"
                }
                DatabaseBackend::Sqlite => {
                    "SELECT COALESCE((SELECT seq FROM sqlite_sequence WHERE name = 'request_history_export'), 0)"
                }
            };
            let current: i64 = sqlx::query_scalar(revision_sql)
                .fetch_one(&mut *transaction)
                .await?;
            let pending: i64 = sqlx::query_scalar(PENDING_COUNT_SQL)
                .fetch_one(&mut *transaction)
                .await?;
            let backfill: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM request_history_backfill WHERE done = 0")
                    .fetch_one(&mut *transaction)
                    .await?;
            if revision != Some(current) || pending != 0 || backfill != 0 {
                return Err(HistoryError::Changed);
            }
        }
        sqlx::query("UPDATE request_history_state SET mode = $1 WHERE id = 1")
            .bind(if clickhouse { "clickhouse" } else { "shadow" })
            .execute(&mut *transaction)
            .await?;
        self.require_operational_events_drained(&mut transaction)
            .await?;
        transaction.commit().await?;
        Ok(())
    }

    pub(crate) async fn history_identity_for_view(
        &self,
        request_id: Uuid,
    ) -> Result<HistoryIdentity, HistoryError> {
        let sql = format!(
            "SELECT {COLUMNS} FROM (SELECT {COLUMNS}, 0 AS priority FROM request_history_identities WHERE request_id=$1 UNION ALL SELECT {COLUMNS}, 1 AS priority FROM request_history_source_ids WHERE request_id=$1) candidates ORDER BY priority, source DESC LIMIT 1"
        );
        let row = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(request_id.to_string())
            .fetch_one(&self.pool)
            .await?;
        history_identity(&row)
    }

    pub(crate) async fn history_snapshot(
        &self,
        identity: HistoryIdentity,
        revision: i64,
    ) -> Result<HistorySnapshot, HistoryError> {
        if identity.source == "event" {
            let payload = self
                .source_history_event(identity.request_id)
                .await?
                .map(|event| serde_json::to_value(&event))
                .transpose()?;
            let mut transaction = self.pool.begin().await?;
            let original = super::history_immutable_outbox::original_event_in_transaction(
                &mut transaction,
                &identity,
            )
            .await?;
            transaction.commit().await?;
            let read_model = crate::request_history::event_original::read_model(
                &identity,
                payload.as_ref().unwrap_or(&Value::Null),
                &original,
            )?;
            return Ok(HistorySnapshot {
                identity,
                revision,
                payload,
                filter_cost_micros: None,
                statistics: None,
                read_model,
            });
        }
        let payload = self
            .request_history_view(&identity)
            .await?
            .map(|view| serde_json::to_value(&view))
            .transpose()?;
        let filter_cost_micros = match identity.source.as_str() {
            "native" => sqlx::query_scalar::<_, Option<i64>>("SELECT CASE WHEN completed_at IS NOT NULL THEN cost_micros ELSE NULL END FROM request_records WHERE id = $1 AND created_at = $2")
                .bind(identity.request_id.to_string()).bind(identity.created_at).fetch_optional(&self.pool).await?.flatten(),
            "generation" => sqlx::query_scalar::<_, Option<i64>>("SELECT cost_micros FROM generation_stats_facts WHERE job_id = $1")
                .bind(identity.request_id.to_string()).fetch_optional(&self.pool).await?.flatten(),
            _ => None,
        };
        let statistics = if let Some(payload) = &payload {
            HistoryRead::Pool(&self.pool)
                .statistics(&identity, payload)
                .await?
        } else {
            None
        };
        let mut read_model = if let Some(payload) = &payload {
            let (mut archive, failed_unknown) = self
                .source_request_archive_refs_inner(identity.key_id, identity.request_id, true)
                .await?;
            archive.view = serde_json::from_value(payload.clone())?;
            let fact = HistoryRead::Pool(&self.pool)
                .analysis_fact(&identity)
                .await?;
            let egress_attempts = self
                .source_request_egress_attempts(identity.request_id)
                .await?;
            let transport_diagnostics = self
                .source_request_upstream_transport_diagnostics(identity.request_id)
                .await?;
            let observation = sqlx::query("SELECT * FROM conversation_observations WHERE request_id = $1 AND key_id = $2 AND cluster_id = $3")
                .bind(identity.request_id.to_string()).bind(identity.key_id.to_string()).bind(payload["session_context"]["session_id"].as_str()).fetch_optional(&self.pool).await?;
            let execution = observation
                .as_ref()
                .map(super::requests::conversations::execution_metadata_from_row)
                .transpose()?
                .flatten();
            let structure = observation
                .as_ref()
                .map(super::requests::conversations::execution_structure_from_row)
                .transpose()?
                .flatten();
            {
                let upstream_name: Option<String> = if let Some(upstream) = fact
                    .get("upstream_account_id")
                    .unwrap_or(&payload["upstream_account_id"])
                    .as_str()
                    .filter(|v| !v.is_empty())
                {
                    sqlx::query_scalar("SELECT name FROM upstream_accounts WHERE id = $1")
                        .bind(upstream)
                        .fetch_optional(&self.pool)
                        .await?
                } else {
                    None
                };
                let mut model = serde_json::json!({"archive": archive, "fact": fact, "upstream_name": upstream_name, "execution": execution, "structure": structure, "egress_attempts":egress_attempts, "transport_diagnostics":transport_diagnostics});
                if failed_unknown && identity.source == "native" {
                    model["failed_unknown"] = Value::Bool(true);
                }
                model
            }
        } else {
            Value::Null
        };
        if identity.source == "native"
            && let Some(payload) = &payload
        {
            let originals = self.history_native_business_originals(&identity).await?;
            let fidelity = crate::request_history::native_original::read_model_with_archive(
                (&identity, revision),
                payload,
                statistics.as_ref(),
                &read_model,
                &originals,
                self.archive.as_deref(),
            )
            .await?;
            read_model["native_original"] = fidelity;
        }
        Ok(HistorySnapshot {
            identity,
            revision,
            filter_cost_micros,
            payload,
            statistics,
            read_model,
        })
    }

    pub(super) fn captured_native_analysis_fact(
        identity: &HistoryIdentity,
        rows: &[AnyRow],
    ) -> Result<Value, HistoryError> {
        // Originals retain every source column; the read model must still
        // satisfy the full identity predicate of the point lookup.
        for row in rows {
            if row.try_get::<String, _>("request_id")? == identity.request_id.to_string()
                && row.try_get::<String, _>("tenant_id")? == identity.tenant_id.to_string()
                && row.try_get::<String, _>("key_id")? == identity.key_id.to_string()
                && row.try_get::<i64, _>("created_at")? == identity.created_at
            {
                return HistoryRead::decode_analysis_fact(row, true);
            }
        }
        Ok(Value::Null)
    }

    pub(crate) async fn history_analysis_fact_in_transaction(
        transaction: &mut Transaction<'_, Any>,
        identity: &HistoryIdentity,
    ) -> Result<Value, HistoryError> {
        HistoryRead::Connection(transaction)
            .analysis_fact(identity)
            .await
    }

    pub(crate) async fn history_statistics_in_transaction(
        transaction: &mut Transaction<'_, Any>,
        identity: &HistoryIdentity,
        payload: &Value,
    ) -> Result<Option<HistoryStatistics>, HistoryError> {
        HistoryRead::Connection(transaction)
            .statistics(identity, payload)
            .await
    }

    /// The request fallback is not a settled fact: keep unknown measurements
    /// nullable, and never count transcription units as tokens.
    pub(super) fn native_request_statistics(
        row: &AnyRow,
        payload: &Value,
    ) -> Result<HistoryStatistics, HistoryError> {
        let completed = row.try_get::<Option<i64>, _>("completed_at")?.is_some();
        let tokens = completed && row.try_get::<String, _>("protocol")? != "audio-transcription";
        let token_count = |name: &str| {
            if tokens {
                row.try_get::<i64, _>(name)
            } else {
                Ok(0)
            }
        };
        let measurement = |name: &str| {
            if completed {
                row.try_get::<Option<i64>, _>(name)
            } else {
                Ok(None)
            }
        };
        Ok(HistoryStatistics {
            status: source_statistics_status(payload).into(),
            input_tokens: token_count("input_tokens")?,
            output_tokens: token_count("output_tokens")?,
            cache_known_read_tokens: measurement("cache_known_read_tokens")?,
            cache_known_input_tokens: measurement("cache_known_input_tokens")?,
            cost_micros: measurement("cost_micros")?,
            currency: row.try_get("currency")?,
        })
    }
}

fn source_statistics_status(payload: &Value) -> &'static str {
    if !payload["operational_terminal"].is_object() && payload["completed_at"].is_null() {
        "pending"
    } else if payload["status_code"]
        .as_i64()
        .is_some_and(|status| (200..400).contains(&status))
        && payload["error_code"].as_str().is_none_or(str::is_empty)
    {
        "success"
    } else {
        "error"
    }
}

#[cfg(test)]
mod history_read_tests;

enum HistoryRead<'a> {
    Pool(&'a AnyPool),
    Connection(&'a mut sqlx::AnyConnection),
}

impl HistoryRead<'_> {
    async fn row(
        &mut self,
        sql: &'static str,
        identity: &HistoryIdentity,
    ) -> Result<Option<AnyRow>, HistoryError> {
        let query = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(identity.request_id.to_string())
            .bind(identity.tenant_id.to_string())
            .bind(identity.key_id.to_string())
            .bind(identity.created_at);
        let row = match self {
            Self::Pool(pool) => query.fetch_optional(*pool).await?,
            Self::Connection(connection) => query.fetch_optional(&mut **connection).await?,
        };
        Ok(row)
    }

    async fn analysis_fact(&mut self, identity: &HistoryIdentity) -> Result<Value, HistoryError> {
        let sql = match identity.source.as_str() {
            "native" => {
                "SELECT model,protocol,error_code,upstream_account_id,model_route_id AS route_id,billing_unit,status_class, input_tokens, output_tokens, cached_input_tokens, cache_write_tokens, generation_units, duration_ms, cost_micros, currency, CAST(NULL AS TEXT) AS modality FROM request_stats_facts WHERE request_id = $1 AND tenant_id = $2 AND key_id = $3 AND created_at = $4"
            }
            "generation" => {
                "SELECT model,CAST('generation' AS TEXT) AS protocol,error_code,upstream_account_id,model_route_id AS route_id,billing_unit,status_class, CAST(0 AS BIGINT) AS input_tokens, CAST(0 AS BIGINT) AS output_tokens, CAST(0 AS BIGINT) AS cached_input_tokens, CAST(0 AS BIGINT) AS cache_write_tokens, billed_units AS generation_units, duration_ms, cost_micros, currency, modality FROM generation_stats_facts WHERE job_id = $1 AND tenant_id = $2 AND key_id = $3 AND created_at = $4"
            }
            _ => return Ok(Value::Null),
        };
        let row = self.row(sql, identity).await?;
        let Some(row) = row else {
            return Ok(Value::Null);
        };
        Self::decode_analysis_fact(&row, false)
    }

    fn decode_analysis_fact(row: &AnyRow, native_original: bool) -> Result<Value, HistoryError> {
        let mut fact = serde_json::Map::new();
        for name in [
            "input_tokens",
            "output_tokens",
            "cached_input_tokens",
            "cache_write_tokens",
            "generation_units",
            "duration_ms",
            "cost_micros",
        ] {
            fact.insert(
                name.into(),
                serde_json::to_value(row.try_get::<Option<i64>, _>(name)?)?,
            );
        }
        for name in [
            "status_class",
            "currency",
            "modality",
            "model",
            "protocol",
            "error_code",
            "upstream_account_id",
            "route_id",
            "billing_unit",
        ] {
            let value = match (native_original, name) {
                (true, "modality") => None,
                (true, "route_id") => row.try_get("model_route_id")?,
                _ => row.try_get::<Option<String>, _>(name)?,
            };
            fact.insert(name.into(), serde_json::to_value(value)?);
        }
        fact.insert("settled_fact".into(), Value::Bool(true));
        Ok(Value::Object(fact))
    }

    async fn statistics(
        &mut self,
        identity: &HistoryIdentity,
        payload: &Value,
    ) -> Result<Option<HistoryStatistics>, HistoryError> {
        if identity.source == "native" && !payload["completed_at"].is_null() {
            let fact = self.row("SELECT f.status_class, CASE WHEN f.protocol = 'audio-transcription' THEN 0 ELSE f.input_tokens END AS input_tokens, CASE WHEN f.protocol = 'audio-transcription' THEN 0 ELSE f.output_tokens END AS output_tokens, f.cache_known_read_tokens, f.cache_known_input_tokens, f.cost_micros, f.currency FROM request_stats_facts f WHERE f.request_id = $1 AND f.tenant_id = $2 AND f.key_id = $3 AND f.created_at = $4 AND NOT EXISTS (SELECT 1 FROM pending_proxy_settlements pending WHERE pending.request_id = f.request_id AND pending.state = 'pending') AND NOT EXISTS (SELECT 1 FROM terminal_projection_outbox outbox WHERE outbox.request_id = f.request_id AND outbox.projected_at IS NULL)", identity).await?;
            if let Some(fact) = fact {
                let status: String = fact.try_get("status_class")?;
                return Ok(Some(HistoryStatistics {
                    status: if status == "success" {
                        "success".into()
                    } else {
                        "error".into()
                    },
                    input_tokens: fact.try_get("input_tokens")?,
                    output_tokens: fact.try_get("output_tokens")?,
                    cache_known_read_tokens: fact.try_get("cache_known_read_tokens")?,
                    cache_known_input_tokens: fact.try_get("cache_known_input_tokens")?,
                    cost_micros: fact.try_get("cost_micros")?,
                    currency: fact.try_get("currency")?,
                }));
            }
        }
        let sql = match identity.source.as_str() {
            "native" => {
                "SELECT completed_at, protocol, input_tokens, output_tokens, cache_known_read_tokens, cache_known_input_tokens, cost_micros, currency FROM request_records WHERE id = $1 AND tenant_id = $2 AND key_id = $3 AND created_at = $4"
            }
            "generation" => {
                "SELECT CAST(0 AS BIGINT) AS input_tokens, CAST(0 AS BIGINT) AS output_tokens, CAST(NULL AS BIGINT) AS cache_known_read_tokens, CAST(NULL AS BIGINT) AS cache_known_input_tokens, cost_micros, currency FROM generation_stats_facts WHERE job_id = $1 AND tenant_id = $2 AND key_id = $3 AND created_at = $4"
            }
            _ => return Ok(None),
        };
        let row = self.row(sql, identity).await?;
        if let Some(row) = row {
            if identity.source == "native" {
                return Database::native_request_statistics(&row, payload).map(Some);
            }
            Ok(Some(HistoryStatistics {
                status: source_statistics_status(payload).into(),
                input_tokens: row.try_get("input_tokens")?,
                output_tokens: row.try_get("output_tokens")?,
                cache_known_read_tokens: row.try_get("cache_known_read_tokens")?,
                cache_known_input_tokens: row.try_get("cache_known_input_tokens")?,
                cost_micros: row.try_get("cost_micros")?,
                currency: row.try_get("currency")?,
            }))
        } else {
            Ok(Some(HistoryStatistics {
                status: "pending".into(),
                input_tokens: 0,
                output_tokens: 0,
                cache_known_read_tokens: None,
                cache_known_input_tokens: None,
                cost_micros: None,
                currency: payload["billing"]["currency"].as_str().map(str::to_owned),
            }))
        }
    }
}

fn parse_uuid(value: String) -> Result<Uuid, HistoryError> {
    value
        .parse()
        .map_err(|_| HistoryError::Invalid("stored history identity"))
}

pub(super) fn history_identity(row: &AnyRow) -> Result<HistoryIdentity, HistoryError> {
    Ok(HistoryIdentity {
        tenant_id: parse_uuid(row.try_get("tenant_id")?)?,
        key_id: parse_uuid(row.try_get("key_id")?)?,
        created_at: row.try_get("created_at")?,
        request_id: parse_uuid(row.try_get("request_id")?)?,
        source: row.try_get("source")?,
    })
}

#[cfg(test)]
#[path = "../request_history/persistence_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "request_history/event_backfill_tests.rs"]
mod event_backfill_tests;

#[cfg(test)]
mod checkpoint_tests;
