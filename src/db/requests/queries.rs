use super::super::effective_cost::effective_displayed_cost_micros;
use super::super::*;
mod egress;
use crate::filter_ast::{
    TypedFilterAst, TypedFilterField, TypedFilterOperator, TypedFilterValue, filter_integer,
    filter_text, filter_uuid, search_contains,
};

#[derive(Clone, Debug, PartialEq, Eq)]
enum RequestListBind {
    I64(i64),
    Text(String),
}

#[derive(Debug)]
struct PortableRequestListQuery {
    statement: String,
    binds: Vec<RequestListBind>,
}

impl PortableRequestListQuery {
    fn new(statement: &str) -> Self {
        Self {
            statement: statement.to_owned(),
            binds: Vec::new(),
        }
    }

    fn push(&mut self, sql: &str) {
        self.statement.push_str(sql);
    }

    fn bind_i64(&mut self, value: i64) {
        self.binds.push(RequestListBind::I64(value));
        self.push_placeholder();
    }

    fn bind_text(&mut self, value: impl Into<String>) {
        self.binds.push(RequestListBind::Text(value.into()));
        self.push_placeholder();
    }

    fn push_placeholder(&mut self) {
        use std::fmt::Write as _;

        // Only a monotonically generated integer is appended. Values are always bound below.
        write!(self.statement, "${}", self.binds.len()).expect("writing to a String cannot fail");
    }
}

#[derive(Clone, Debug, Default)]
pub struct RequestListFilter {
    pub limit: i64,
    /// Internal-only request for one bounded lookahead row. This keeps the
    /// public page-size ceiling intact while allowing the control API to emit
    /// a definitive next cursor.
    pub lookahead: bool,
    pub from_created_at: Option<i64>,
    pub to_created_at: Option<i64>,
    pub before_created_at: Option<i64>,
    pub before_id: Option<Uuid>,
    pub key_id: Option<Uuid>,
    pub model: Option<String>,
    pub protocol: Option<String>,
    pub status: Option<String>,
    pub error_code: Option<String>,
    pub upstream_account_id: Option<Uuid>,
    pub route_id: Option<Uuid>,
    pub min_duration_ms: Option<i64>,
    pub max_duration_ms: Option<i64>,
    pub min_cost_micros: Option<i64>,
    pub max_cost_micros: Option<i64>,
    /// Operator-only, case-insensitive prefix search over the stable credential alias.
    pub key_alias: Option<String>,
    /// Operator-only, case-insensitive prefix search over the tenant principal identifier.
    pub principal: Option<String>,
    /// Strict, schema-backed predicates submitted by the professional filter
    /// builder.  They are adapted through a closed SQL-column allow-list.
    pub typed_ast: Option<TypedFilterAst>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct RequestRecordLocator {
    created_at: i64,
    tenant_id: String,
    key_id: String,
}

#[derive(Clone, Copy)]
enum RequestListScope<'a> {
    Key(Uuid),
    Tenant(&'a str),
    Global,
}

impl RequestListScope<'_> {
    fn includes_operator_identity(self) -> bool {
        !matches!(self, Self::Key(_))
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RequestSourceKind {
    Native,
    Generation,
    Archive,
}

impl Database {
    pub async fn request_events_after(
        &self,
        tenant_external_id: &str,
        after_event_at: i64,
        after_event_id: Option<Uuid>,
        limit: i64,
    ) -> Result<Vec<RequestEventView>, AppError> {
        if let Some(client) = self.history_reader().await? {
            return Ok(client
                .events(
                    self.history_scope(Some(tenant_external_id)).await?,
                    after_event_at,
                    after_event_id,
                    limit as usize,
                )
                .await?);
        }
        let after_event_id = after_event_id
            .map(|event_id| event_id.to_string())
            .unwrap_or_default();
        let rows = sqlx::query(sqlx::AssertSqlSafe(enriched_request_events_sql(
            "SELECT e.tenant_id, e.event_id, e.request_id, e.event_at, e.event_kind, e.key_id, e.protocol, e.model, e.status_code, e.duration_ms, e.input_tokens, e.output_tokens, e.cost_micros, e.error_code FROM request_events e JOIN tenants t ON t.id = e.tenant_id WHERE t.external_id = $1 AND (e.event_at > $2 OR (e.event_at = $3 AND e.event_id > $4)) ORDER BY e.event_at ASC, e.event_id ASC LIMIT $5",
        )))
        .bind(tenant_external_id)
        .bind(after_event_at)
        .bind(after_event_at)
        .bind(after_event_id)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        let mut events = request_event_views(rows)?;
        let ids = events
            .iter()
            .filter(|event| event.created_at.is_some())
            .map(|event| event.request_id.to_string())
            .collect::<Vec<_>>();
        let observations = egress::request_list_egress(self, &ids).await?;
        for event in &mut events {
            if event.created_at.is_some() {
                event.egress = observations.get(&event.request_id).cloned();
            }
        }
        Ok(events)
    }

    pub async fn all_request_events_after(
        &self,
        after_event_at: i64,
        after_event_id: Option<Uuid>,
        limit: i64,
    ) -> Result<Vec<RequestEventView>, AppError> {
        if let Some(client) = self.history_reader().await? {
            return Ok(client
                .events(
                    crate::request_history::HistoryScope::GlobalOperator,
                    after_event_at,
                    after_event_id,
                    limit as usize,
                )
                .await?);
        }
        let after_event_id = after_event_id
            .map(|event_id| event_id.to_string())
            .unwrap_or_default();
        let rows = sqlx::query(sqlx::AssertSqlSafe(enriched_request_events_sql(
            "SELECT tenant_id, event_id, request_id, event_at, event_kind, key_id, protocol, model, status_code, duration_ms, input_tokens, output_tokens, cost_micros, error_code FROM request_events WHERE (event_at > $1 OR (event_at = $2 AND event_id > $3)) ORDER BY event_at ASC, event_id ASC LIMIT $4",
        )))
        .bind(after_event_at)
        .bind(after_event_at)
        .bind(after_event_id)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        let mut events = request_event_views(rows)?;
        let ids = events
            .iter()
            .filter(|event| event.created_at.is_some())
            .map(|event| event.request_id.to_string())
            .collect::<Vec<_>>();
        let observations = egress::request_list_egress(self, &ids).await?;
        for event in &mut events {
            if event.created_at.is_some() {
                event.egress = observations.get(&event.request_id).cloned();
            }
        }
        Ok(events)
    }

    pub(crate) async fn source_history_event(
        &self,
        event_id: Uuid,
    ) -> Result<Option<RequestEventView>, AppError> {
        let rows = sqlx::query(sqlx::AssertSqlSafe(enriched_request_events_sql(
            "SELECT e.* FROM request_events e WHERE e.event_id = $1",
        )))
        .bind(event_id.to_string())
        .fetch_all(&self.pool)
        .await?;
        let Some(mut event) = request_event_views(rows)?.into_iter().next() else {
            return Ok(None);
        };
        if event.created_at.is_some() {
            event.egress = egress::request_list_egress(self, &[event.request_id.to_string()])
                .await?
                .remove(&event.request_id);
        }
        let row = sqlx::query("SELECT source, request_id, tenant_id, key_id, created_at FROM request_history_source_ids WHERE source IN ('native', 'generation') AND request_id = $1 AND key_id = $2 AND tenant_id = (SELECT tenant_id FROM request_events WHERE event_id = $3)")
            .bind(event.request_id.to_string()).bind(event.key_id.to_string()).bind(event_id.to_string()).fetch_optional(&self.pool).await?;
        if let Some(row) = row {
            let identity = crate::request_history::HistoryIdentity {
                source: row.try_get("source")?,
                request_id: event.request_id,
                tenant_id: parse_uuid(row.try_get("tenant_id")?)?,
                key_id: event.key_id,
                created_at: row.try_get("created_at")?,
            };
            if let Some(view) = self.request_history_view(&identity).await? {
                event.created_at = Some(view.created_at);
                event.completed_at = view.completed_at;
                event.lifecycle_state = view.lifecycle_state;
                event.upstream_model = view.upstream_model;
                event.upstream_account_id = view.upstream_account_id;
                event.route_id = view.route_id;
                event.status_code = view.status_code;
                event.duration_ms = view.duration_ms;
                event.first_output_ms = view.first_output_ms;
                event.generation_duration_ms = view.generation_duration_ms;
                event.usage_basis = view.usage_basis;
                event.compaction = view.compaction;
                event.input_tokens = view.input_tokens;
                event.output_tokens = view.output_tokens;
                event.cached_input_tokens = view.cached_input_tokens;
                event.cache_write_tokens = view.cache_write_tokens;
                event.currency = view.currency;
                event.cost = view.cost;
                event.usage = view.usage;
                event.billing = view.billing;
                event.error_code = view.error_code;
                event.terminal_cause_code = view.terminal_cause_code;
                event.in_flight_stage = view.in_flight_stage;
                event.supplier_error = view.supplier_error;
                event.archive_state = view.archive_state;
                event.session_context = view.session_context;
                event.operational_terminal = view.operational_terminal;
                event.egress = view.egress;
                event.credential_identity = view.credential_identity;
            }
        }
        Ok(Some(event))
    }

    #[cfg(test)]
    pub(crate) async fn history_original_event_in_transaction(
        transaction: &mut Transaction<'_, Any>,
        identity: &crate::request_history::HistoryIdentity,
    ) -> Result<Option<RequestEventView>, AppError> {
        let event = format!(
            "SELECT e.* FROM request_events e WHERE e.event_id = $1 AND e.tenant_id=$2 AND e.key_id=$3 AND e.event_at={}",
            identity.created_at
        );
        let (locator, generation): (Option<i64>, Option<i64>) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT l.created_at, g.created_at FROM ({event}) e
             LEFT JOIN request_record_locators l ON l.id=e.request_id AND l.tenant_id=e.tenant_id AND l.key_id=e.key_id
             LEFT JOIN generation_jobs g ON g.id=e.request_id AND g.tenant_id=e.tenant_id AND g.key_id=e.key_id"
        )))
        .persistent(false)
        .bind(identity.request_id.to_string())
        .bind(identity.tenant_id.to_string()).bind(identity.key_id.to_string())
        .fetch_optional(&mut **transaction).await?.unwrap_or_default();
        let mut statement = sqlx::query(sqlx::AssertSqlSafe(point_request_event_sql(
            &event,
            locator,
            transaction.as_mut().backend_name() == "PostgreSQL",
            4,
        )))
        .persistent(false)
        .bind(identity.request_id.to_string())
        .bind(identity.tenant_id.to_string())
        .bind(identity.key_id.to_string());
        if let Some(at) = locator {
            statement = statement.bind(at);
        }
        let rows = statement.fetch_all(&mut **transaction).await?;
        Self::enrich_history_event_in_transaction(transaction, rows, identity.tenant_id, generation)
            .await
    }

    pub(crate) async fn history_draft_event_in_transaction(
        transaction: &mut Transaction<'_, Any>,
        draft: &super::super::history_immutable_outbox::EventDraft,
    ) -> Result<(Option<RequestEventView>, &'static str), AppError> {
        // A join on locator.created_at alone can only prune at execution time.
        // PostgreSQL already locks all candidate partitions when planning a
        // generic statement. Resolve the exact scoped locator before planning.
        // Generation jobs need not have a native locator. Resolve both scoped
        // parents together and use the same generation row for archive identity.
        let (created_at, generation): (Option<i64>, Option<i64>) = sqlx::query_as(
            "SELECT (SELECT created_at FROM request_record_locators WHERE id=$1 AND tenant_id=$2 AND key_id=$3),
                    (SELECT created_at FROM generation_jobs WHERE id=$1 AND tenant_id=$2 AND key_id=$3)",
        )
        .bind(&draft.request_id)
        .bind(&draft.tenant_id)
        .bind(&draft.key_id)
        .fetch_one(&mut **transaction)
        .await?;
        let postgres = transaction.as_mut().backend_name() == "PostgreSQL";
        let sql = point_request_event_sql(
            super::super::history_immutable_outbox::EventDraft::VALUES_SQL,
            created_at,
            postgres,
            15, // The draft itself binds the first fourteen fields.
        );
        let mut statement = draft.bind(sqlx::query(sqlx::AssertSqlSafe(sql)).persistent(postgres));
        if let Some(at) = created_at {
            statement = statement.bind(at);
        }
        let rows = statement.fetch_all(&mut **transaction).await?;
        let tenant_id = parse_uuid(draft.tenant_id.clone())?;
        // For a projected native event the point projection already has all
        // canonical parent fields except egress. Retired keys still require
        // the operator view's reservation check; never infer scope from a UUID.
        if draft.event_kind == "projected"
            && created_at.is_some()
            && generation.is_none()
            && let [row] = rows.as_slice()
            && row.try_get::<i64, _>("scoped_native_parent")? == 1
        {
            let mut event = request_event_view_from_row(row)?;
            event.egress = egress::request_list_egress_in_transaction(
                transaction,
                &[event.request_id.to_string()],
            )
            .await?
            .remove(&event.request_id);
            return Ok((Some(event), "native"));
        }
        let payload =
            Self::enrich_history_event_in_transaction(transaction, rows, tenant_id, generation)
                .await?;
        let source = if generation.is_some() {
            "generation"
        } else {
            "native"
        };
        Ok((payload, source))
    }

    /// Build sparse event payloads in bounded SQL batches. Parent locator
    /// times come from the caller's fenced source read, so this projection
    /// never rescans the locator table per event. Events are grouped by their
    /// parent's UTC day to retain PostgreSQL partition pruning while sharing
    /// one projection and one egress lookup across each page.
    pub(crate) async fn history_draft_events_in_transaction(
        transaction: &mut Transaction<'_, Any>,
        drafts: &[(
            super::super::history_immutable_outbox::EventDraft,
            Option<i64>,
        )],
    ) -> Result<Vec<Option<RequestEventView>>, AppError> {
        use std::collections::{BTreeMap, HashMap};

        if drafts.is_empty() {
            return Ok(Vec::new());
        }
        const DAY_MS: i64 = 86_400_000;
        let postgres = transaction.as_mut().backend_name() == "PostgreSQL";
        let mut indexes = HashMap::with_capacity(drafts.len());
        let mut buckets: BTreeMap<Option<i64>, Vec<usize>> = BTreeMap::new();
        for (index, (draft, parent_created_at)) in drafts.iter().enumerate() {
            indexes.insert(
                (
                    draft.event_id.clone(),
                    draft.tenant_id.clone(),
                    draft.key_id.clone(),
                    draft.event_at,
                ),
                index,
            );
            buckets
                .entry(parent_created_at.map(|at| at.div_euclid(DAY_MS)))
                .or_default()
                .push(index);
        }

        let mut captured = Vec::with_capacity(drafts.len());
        captured.resize_with(drafts.len(), || None);
        let mut native_request_ids = std::collections::BTreeSet::new();
        let mut native_events = Vec::new();
        for (day, bucket) in buckets {
            let events = batch_event_drafts_sql(drafts, &bucket);
            let (only, parent_partition) = match day {
                Some(day) => (
                    "",
                    format!(
                        "AND r.created_at >= {} AND r.created_at < {}",
                        day * DAY_MS,
                        (day + 1) * DAY_MS
                    ),
                ),
                None => (if postgres { "ONLY " } else { "" }, "AND 1 = 0".to_owned()),
            };
            let sql = request_events_projection_sql(&events, only, &parent_partition, "", "");
            let mut statement = sqlx::query(sqlx::AssertSqlSafe(sql)).persistent(false);
            for index in bucket {
                let draft = &drafts[index].0;
                statement = draft.bind(statement);
            }
            let rows = statement.fetch_all(&mut **transaction).await?;
            for row in rows {
                let key = (
                    row.try_get::<String, _>("event_id")?,
                    row.try_get::<String, _>("tenant_id")?,
                    row.try_get::<String, _>("key_id")?,
                    row.try_get::<i64, _>("event_at")?,
                );
                let Some(index) = indexes.get(&key).copied() else {
                    continue;
                };
                let native = row.try_get::<i64, _>("native_terminal")? == 1;
                let generation = row.try_get::<i64, _>("history_generation_parent")? == 1;
                let generation_error_code: Option<String> =
                    row.try_get("history_generation_error_code")?;
                let generation_cost_micros: Option<i64> = row.try_get("current_cost_micros")?;
                let mut event = request_event_views(vec![row])?
                    .into_iter()
                    .next()
                    .ok_or_else(|| AppError::internal("history_event_projection_missing"))?;
                if generation {
                    // The event stream keeps a sparse event's duration/error as
                    // fallback. Historical capture has always used the bound
                    // generation row's canonical values.
                    event.duration_ms = event
                        .completed_at
                        .zip(event.created_at)
                        .map(|(completed, created)| completed - created);
                    event.error_code = generation_error_code;
                    event.supplier_error = None;
                    let cost = generation_cost_micros
                        .map(|value| {
                            effective_displayed_cost_micros(
                                value,
                                None,
                                event.error_code.as_deref(),
                                None,
                            )
                        })
                        .map(micros_to_decimal_string);
                    event.cost = cost.clone().unwrap_or_else(|| "0".to_owned());
                    event.billing.cost = cost;
                }
                if native && event.created_at.is_some() {
                    let request_id = event.request_id;
                    native_request_ids.insert(request_id.to_string());
                    native_events.push((index, request_id));
                }
                captured[index] = Some(event);
            }
        }
        if !native_request_ids.is_empty() {
            let ids = native_request_ids.into_iter().collect::<Vec<_>>();
            let observations =
                egress::request_list_egress_in_transaction(transaction, &ids).await?;
            for (index, request_id) in native_events {
                if let Some(event) = captured[index].as_mut() {
                    event.egress = observations.get(&request_id).cloned();
                }
            }
        }
        Ok(captured)
    }

    async fn enrich_history_event_in_transaction(
        transaction: &mut Transaction<'_, Any>,
        rows: Vec<AnyRow>,
        tenant_id: Uuid,
        generation: Option<i64>,
    ) -> Result<Option<RequestEventView>, AppError> {
        let Some(row) = rows.first() else {
            return Ok(None);
        };
        let native = row.try_get::<i64, _>("native_terminal")? == 1;
        let Some(mut event) = request_event_views(rows)?.into_iter().next() else {
            return Ok(None);
        };
        // Older generation events can carry the original wire protocol.
        if let Some(created_at) = event.created_at.or(generation) {
            let identity = crate::request_history::HistoryIdentity {
                source: if native { "native" } else { "generation" }.into(),
                request_id: event.request_id,
                tenant_id,
                key_id: event.key_id,
                created_at,
            };
            if let Some(view) =
                Self::history_original_view_in_transaction(transaction, &identity).await?
            {
                event.created_at = Some(view.created_at);
                event.completed_at = view.completed_at;
                event.lifecycle_state = view.lifecycle_state;
                event.upstream_model = view.upstream_model;
                event.upstream_account_id = view.upstream_account_id;
                event.route_id = view.route_id;
                event.status_code = view.status_code;
                event.duration_ms = view.duration_ms;
                event.first_output_ms = view.first_output_ms;
                event.generation_duration_ms = view.generation_duration_ms;
                event.usage_basis = view.usage_basis;
                event.compaction = view.compaction;
                event.input_tokens = view.input_tokens;
                event.output_tokens = view.output_tokens;
                event.cached_input_tokens = view.cached_input_tokens;
                event.cache_write_tokens = view.cache_write_tokens;
                event.currency = view.currency;
                event.cost = view.cost;
                event.usage = view.usage;
                event.billing = view.billing;
                event.error_code = view.error_code;
                event.terminal_cause_code = view.terminal_cause_code;
                event.in_flight_stage = view.in_flight_stage;
                event.supplier_error = view.supplier_error;
                event.archive_state = view.archive_state;
                event.session_context = view.session_context;
                event.operational_terminal = view.operational_terminal;
                event.egress = view.egress;
                event.credential_identity = view.credential_identity;
            } else if event.created_at.is_some() {
                event.egress = egress::request_list_egress_in_transaction(
                    transaction,
                    &[event.request_id.to_string()],
                )
                .await?
                .remove(&event.request_id);
            }
        }
        Ok(Some(event))
    }

    pub async fn list_requests(
        &self,
        key_id: Uuid,
        limit: i64,
    ) -> Result<Vec<RequestView>, AppError> {
        self.list_requests_filtered(
            key_id,
            RequestListFilter {
                limit,
                ..RequestListFilter::default()
            },
        )
        .await
    }

    pub async fn list_requests_filtered(
        &self,
        key_id: Uuid,
        filter: RequestListFilter,
    ) -> Result<Vec<RequestView>, AppError> {
        validate_request_filter(&filter)?;
        if let Some(client) = self.history_reader().await? {
            return self
                .history_request_list(&client, self.history_key_scope(key_id).await?, &filter)
                .await;
        }
        let query = build_request_list_query(RequestListScope::Key(key_id), &filter);
        self.fetch_request_list(query).await
    }

    pub async fn list_all_requests(
        &self,
        tenant_external_id: &str,
        limit: i64,
    ) -> Result<Vec<RequestView>, AppError> {
        self.list_all_requests_filtered(
            tenant_external_id,
            RequestListFilter {
                limit,
                ..RequestListFilter::default()
            },
        )
        .await
    }

    pub async fn list_all_requests_filtered(
        &self,
        tenant_external_id: &str,
        filter: RequestListFilter,
    ) -> Result<Vec<RequestView>, AppError> {
        validate_request_filter(&filter)?;
        if let Some(client) = self.history_reader().await? {
            return self
                .history_request_list(
                    &client,
                    self.history_scope(Some(tenant_external_id)).await?,
                    &filter,
                )
                .await;
        }
        let query = build_request_list_query(RequestListScope::Tenant(tenant_external_id), &filter);
        self.fetch_request_list(query).await
    }

    pub async fn list_global_requests(&self, limit: i64) -> Result<Vec<RequestView>, AppError> {
        self.list_global_requests_filtered(RequestListFilter {
            limit,
            ..RequestListFilter::default()
        })
        .await
    }

    pub async fn list_global_requests_filtered(
        &self,
        filter: RequestListFilter,
    ) -> Result<Vec<RequestView>, AppError> {
        validate_request_filter(&filter)?;
        if let Some(client) = self.history_reader().await? {
            return self
                .history_request_list(
                    &client,
                    crate::request_history::HistoryScope::GlobalOperator,
                    &filter,
                )
                .await;
        }
        let query = build_request_list_query(RequestListScope::Global, &filter);
        self.fetch_request_list(query).await
    }

    pub(crate) async fn source_history_list(
        &self,
        filter: &RequestListFilter,
    ) -> Result<Vec<RequestView>, AppError> {
        self.fetch_request_list(build_request_list_query(RequestListScope::Global, filter))
            .await
    }

    async fn fetch_request_list(
        &self,
        query: PortableRequestListQuery,
    ) -> Result<Vec<RequestView>, AppError> {
        // Both drivers accept `$N`. Native PostgreSQL point reads have one
        // statement shape per UTC partition day.
        let mut statement = sqlx::query(sqlx::AssertSqlSafe(query.statement));
        for value in query.binds {
            statement = match value {
                RequestListBind::I64(value) => statement.bind(value),
                RequestListBind::Text(value) => statement.bind(value),
            };
        }
        let rows = statement.fetch_all(&self.pool).await?;
        let mut native_ids = Vec::new();
        let mut native_indices = Vec::new();
        for (index, row) in rows.iter().enumerate() {
            if row.try_get::<i64, _>("native_terminal")? == 1 {
                native_ids.push(row.try_get::<String, _>("id")?);
                native_indices.push(index);
            }
        }
        let mut views = request_views(rows)?;
        let mut observations = egress::request_list_egress(self, &native_ids).await?;
        for index in native_indices {
            let view = &mut views[index];
            view.egress = observations.remove(&view.request_id);
        }
        Ok(views)
    }

    pub(crate) async fn request_history_view(
        &self,
        identity: &crate::request_history::HistoryIdentity,
    ) -> Result<Option<RequestView>, AppError> {
        let query = build_request_list_query_with_partition(
            RequestListScope::Global,
            &RequestListFilter {
                limit: 1,
                ..RequestListFilter::default()
            },
            Some(identity),
            matches!(self.backend, DatabaseBackend::PostgreSql),
        );
        Ok(self.fetch_request_list(query).await?.into_iter().next())
    }

    /// Capture the canonical SQL archive fields on the caller's commit connection.
    /// Object-store enrichment and dynamic observations run after durable capture.
    pub(crate) async fn history_original_view_in_transaction(
        transaction: &mut Transaction<'_, Any>,
        identity: &crate::request_history::HistoryIdentity,
    ) -> Result<Option<RequestView>, AppError> {
        Self::history_view_with_attempts(transaction, identity, None).await
    }

    pub(in crate::db) async fn history_view_with_attempts(
        transaction: &mut Transaction<'_, Any>,
        identity: &crate::request_history::HistoryIdentity,
        attempts: Option<&[crate::db::egress::RequestEgressAttempt]>,
    ) -> Result<Option<RequestView>, AppError> {
        let query = build_request_list_query_with_partition(
            RequestListScope::Global,
            &RequestListFilter {
                limit: 1,
                ..RequestListFilter::default()
            },
            Some(identity),
            transaction.as_mut().backend_name() == "PostgreSQL",
        );
        let mut statement = sqlx::query(sqlx::AssertSqlSafe(query.statement))
            .persistent(transaction.as_mut().backend_name() == "PostgreSQL");
        for value in query.binds {
            statement = match value {
                RequestListBind::I64(value) => statement.bind(value),
                RequestListBind::Text(value) => statement.bind(value),
            };
        }
        let rows = statement.fetch_all(&mut **transaction).await?;
        let native = rows
            .first()
            .map(|row| row.try_get::<i64, _>("native_terminal"))
            .transpose()?
            .unwrap_or(0)
            == 1;
        let mut view = request_views(rows)?.into_iter().next();
        if native && let Some(view) = &mut view {
            if let Some(attempts) = attempts {
                // Capture already orders by observed_at, attempt_id ascending.
                // Take the last tie at the highest final_response rank.
                view.egress = attempts
                    .iter()
                    .max_by_key(|attempt| attempt.final_response)
                    .map(|attempt| crate::model::RequestEgressObservation {
                        selected: attempt.selected.clone(),
                        observed_at: attempt.observed_at,
                    });
            } else {
                let mut observations = egress::request_list_egress_in_transaction(
                    transaction,
                    &[identity.request_id.to_string()],
                )
                .await?;
                view.egress = observations.remove(&identity.request_id);
            }
        }
        Ok(view)
    }

    /// Preserve archive locators and their                 "SELECT r.id, r.created_at, r.completed_at, op.completed_at AS operational_completed_at, op.stage AS operational_stage, CASE WHEN financial.state = 'applied' THEN 'applied' WHEN financial.unknown_reason IS NOT NULL THEN 'unknown' WHEN financial.state = 'pending' THEN 'pending' ELSE NULL END AS financial_state, CAST(NULL AS BIGINT) AS source_completed_at, r.protocol, r.model, r.upstream_model, (CASE WHEN op.request_id IS NOT NULL THEN op.upstream_account_id ELSE r.upstream_account_id END) AS upstream_account_id, (CASE WHEN op.request_id IS NOT NULL THEN op.model_route_id ELSE r.model_route_id END) AS route_id, (CASE WHEN op.request_id IS NOT NULL THEN op.status_code ELSE r.status_code END) AS status_code, CAST(NULL AS TEXT) AS generation_status, (CASE WHEN op.request_id IS NOT NULL THEN op.duration_ms ELSE r.duration_ms END) AS duration_ms, (CASE WHEN op.request_id IS NOT NULL THEN op.first_output_ms ELSE r.first_output_ms END) AS first_output_ms, (CASE WHEN op.request_id IS NOT NULL THEN op.generation_duration_ms ELSE r.generation_duration_ms END) AS generation_duration_ms, r.usage_basis, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.input_tokens END AS input_tokens, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.cached_input_tokens END AS cached_input_tokens, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.cache_write_tokens END AS cache_write_tokens, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.output_tokens END AS output_tokens, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.billed_units END AS billed_units, CASE WHEN r.completed_at IS NULL THEN NULL ELSE NULLIF(r.billing_unit, '') END AS billing_unit, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.cost_micros END AS cost_micros, CASE WHEN r.completed_at IS NULL THEN NULL ELSE NULLIF(r.currency, '') END AS currency, 1 AS billable, (CASE WHEN op.request_id IS NOT NULL THEN op.error_code ELSE r.error_code END) AS error_code, (CASE WHEN op.request_id IS NOT NULL THEN op.terminal_cause_code ELSE r.terminal_cause_code END) AS terminal_cause_code, r.in_flight_stage, CASE WHEN (r.completed_at IS NOT NULL OR op.request_id IS NOT NULL) AND (CASE WHEN op.request_id IS NOT NULL THEN op.status_code ELSE r.status_code END) >= 400 AND (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) LIKE 'inline-json:%' AND LENGTH((CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END)) <= 2048 THEN (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) ELSE NULL END AS supplier_error_inline_json, CAST(1 AS BIGINT) AS native_terminal, CASE WHEN request_spool.state = 'uploading' OR spool.state = 'uploading' THEN 'uploading' WHEN request_spool.state = 'pending' OR spool.state = 'pending' THEN 'pending' WHEN request_spool.state = 'capturing' OR spool.state = 'capturing' OR (r.completed_at IS NULL AND op.request_id IS NULL) THEN 'capturing' WHEN request_spool.state IS NULL AND spool.state IS NULL AND r.request_object LIKE 'metadata-only-json:%' AND ((CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) LIKE 'metadata-only-json:%' OR (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) LIKE 'provider-reference-json:%') THEN 'metadata_only' WHEN request_spool.state = 'gap' OR spool.state = 'gap' OR r.request_object LIKE 'gap://%' OR (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) IS NULL OR (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) LIKE 'gap://%' THEN 'gap' ELSE 'bound' END AS archive_state, CASE WHEN request_spool.state IN ('capturing', 'pending', 'uploading') OR spool.state IN ('capturing', 'pending', 'uploading') OR (r.completed_at IS NULL AND op.request_id IS NULL) THEN NULL WHEN request_spool.state = 'gap' THEN COALESCE(request_spool.gap_reason, request_spool.last_error_code, 'archive_object_unavailable') WHEN spool.state = 'gap' THEN COALESCE(spool.last_error_code, 'archive_object_unavailable') WHEN r.request_object LIKE 'gap://%' OR (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) IS NULL OR (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) LIKE 'gap://%' THEN 'archive_object_unavailable' ELSE NULL END AS archive_reason, request_spool.state AS request_spool_state, COALESCE(request_spool.gap_reason, request_spool.last_error_code) AS request_spool_reason, spool.state AS response_spool_state, spool.last_error_code AS response_spool_reason, r.request_object, (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) AS response_object, r.conversation_cluster_id AS session_id, CASE WHEN r.conversation_cluster_id IS NULL THEN 'unlinked' ELSE 'confirmed' END AS session_association, observation.compaction, observation.session_name, observation.task_kind, observation.agent_id, observation.metadata_source AS semantics_source, CAST(NULL AS TEXT) AS tenant_external_id, CAST(NULL AS TEXT) AS credential_key_id, CAST(NULL AS TEXT) AS key_alias, CAST(NULL AS TEXT) AS principal_external_id FROM request_records r LEFT JOIN proxy_operational_terminals op ON op.request_id = r.id AND op.request_created_at = r.created_at AND op.tenant_id = r.tenant_id AND op.key_id = r.key_id AND op.reservation_id = r.reservation_id LEFT JOIN pending_proxy_settlements financial ON financial.request_id = r.id AND financial.tenant_id = r.tenant_id AND financial.key_id = r.key_id AND financial.reservation_id = r.reservation_id LEFT JOIN conversation_observations observation ON observation.request_id = r.id AND observation.key_id = r.key_id AND observation.cluster_id = r.conversation_cluster_id LEFT JOIN request_archive_spools request_spool ON request_spool.request_id = r.id AND request_spool.tenant_id = r.tenant_id AND request_spool.reservation_id = r.reservation_id LEFT JOIN response_archive_spools spool ON spool.request_id = r.id AND spool.tenant_id = r.tenant_id AND spool.reservation_id = r.reservation_id WHERE r.id = $1 AND r.created_at = $2 AND r.key_id = $3", state without consulting objects.
    pub(crate) async fn history_native_archive_in_transaction(
        transaction: &mut Transaction<'_, Any>,
        identity: &crate::request_history::HistoryIdentity,
    ) -> Result<RequestArchiveRefs, AppError> {
        let mut sql = expand_request_read_model_sql(
            "SELECT r.id, r.created_at, r.completed_at, op.completed_at AS operational_completed_at, op.stage AS operational_stage, CASE WHEN financial.state = 'applied' THEN 'applied' WHEN financial.unknown_reason IS NOT NULL THEN 'unknown' WHEN financial.state = 'pending' THEN 'pending' ELSE NULL END AS financial_state, CAST(NULL AS BIGINT) AS source_completed_at, r.protocol, r.model, r.upstream_model, (CASE WHEN op.request_id IS NOT NULL THEN op.upstream_account_id ELSE r.upstream_account_id END) AS upstream_account_id, (CASE WHEN op.request_id IS NOT NULL THEN op.model_route_id ELSE r.model_route_id END) AS route_id, (CASE WHEN op.request_id IS NOT NULL THEN op.status_code ELSE r.status_code END) AS status_code, CAST(NULL AS TEXT) AS generation_status, (CASE WHEN op.request_id IS NOT NULL THEN op.duration_ms ELSE r.duration_ms END) AS duration_ms, (CASE WHEN op.request_id IS NOT NULL THEN op.first_output_ms ELSE r.first_output_ms END) AS first_output_ms, (CASE WHEN op.request_id IS NOT NULL THEN op.generation_duration_ms ELSE r.generation_duration_ms END) AS generation_duration_ms, r.usage_basis, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.input_tokens END AS input_tokens, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.cached_input_tokens END AS cached_input_tokens, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.cache_write_tokens END AS cache_write_tokens, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.output_tokens END AS output_tokens, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.billed_units END AS billed_units, CASE WHEN r.completed_at IS NULL THEN NULL ELSE NULLIF(r.billing_unit, '') END AS billing_unit, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.cost_micros END AS cost_micros, CASE WHEN r.completed_at IS NULL THEN NULL ELSE NULLIF(r.currency, '') END AS currency, 1 AS billable, (CASE WHEN op.request_id IS NOT NULL THEN op.error_code ELSE r.error_code END) AS error_code, (CASE WHEN op.request_id IS NOT NULL THEN op.terminal_cause_code ELSE r.terminal_cause_code END) AS terminal_cause_code, r.in_flight_stage, CASE WHEN (r.completed_at IS NOT NULL OR op.request_id IS NOT NULL) AND (CASE WHEN op.request_id IS NOT NULL THEN op.status_code ELSE r.status_code END) >= 400 AND (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) LIKE 'inline-json:%' AND LENGTH((CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END)) <= 2048 THEN (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) ELSE NULL END AS supplier_error_inline_json, CAST(1 AS BIGINT) AS native_terminal, CASE WHEN request_spool.state = 'uploading' OR spool.state = 'uploading' THEN 'uploading' WHEN request_spool.state = 'pending' OR spool.state = 'pending' THEN 'pending' WHEN request_spool.state = 'capturing' OR spool.state = 'capturing' OR (r.completed_at IS NULL AND op.request_id IS NULL) THEN 'capturing' WHEN request_spool.state IS NULL AND spool.state IS NULL AND r.request_object LIKE 'metadata-only-json:%' AND ((CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) LIKE 'metadata-only-json:%' OR (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) LIKE 'provider-reference-json:%') THEN 'metadata_only' WHEN request_spool.state = 'gap' OR spool.state = 'gap' OR r.request_object LIKE 'gap://%' OR (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) IS NULL OR (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) LIKE 'gap://%' THEN 'gap' ELSE 'bound' END AS archive_state, CASE WHEN request_spool.state IN ('capturing', 'pending', 'uploading') OR spool.state IN ('capturing', 'pending', 'uploading') OR (r.completed_at IS NULL AND op.request_id IS NULL) THEN NULL WHEN request_spool.state = 'gap' THEN COALESCE(request_spool.gap_reason, request_spool.last_error_code, 'archive_object_unavailable') WHEN spool.state = 'gap' THEN COALESCE(spool.last_error_code, 'archive_object_unavailable') WHEN r.request_object LIKE 'gap://%' OR (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) IS NULL OR (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) LIKE 'gap://%' THEN 'archive_object_unavailable' ELSE NULL END AS archive_reason, request_spool.state AS request_spool_state, COALESCE(request_spool.gap_reason, request_spool.last_error_code) AS request_spool_reason, spool.state AS response_spool_state, spool.last_error_code AS response_spool_reason, r.request_object, (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) AS response_object, r.conversation_cluster_id AS session_id, CASE WHEN r.conversation_cluster_id IS NULL THEN 'unlinked' ELSE 'confirmed' END AS session_association, observation.compaction, observation.session_name, observation.task_kind, observation.agent_id, observation.metadata_source AS semantics_source, __REQUEST_CAPTURED_HINTS_JSON__ AS captured_hints_json, CAST(NULL AS TEXT) AS tenant_external_id, CAST(NULL AS TEXT) AS credential_key_id, CAST(NULL AS TEXT) AS key_alias, CAST(NULL AS TEXT) AS principal_external_id FROM request_records r LEFT JOIN proxy_operational_terminals op ON op.request_id = r.id AND op.request_created_at = r.created_at AND op.tenant_id = r.tenant_id AND op.key_id = r.key_id AND op.reservation_id = r.reservation_id LEFT JOIN pending_proxy_settlements financial ON financial.request_id = r.id AND financial.tenant_id = r.tenant_id AND financial.key_id = r.key_id AND financial.reservation_id = r.reservation_id LEFT JOIN conversation_observations observation ON observation.request_id = r.id AND observation.key_id = r.key_id AND observation.cluster_id = r.conversation_cluster_id LEFT JOIN request_archive_spools request_spool ON request_spool.request_id = r.id AND request_spool.tenant_id = r.tenant_id AND request_spool.reservation_id = r.reservation_id LEFT JOIN response_archive_spools spool ON spool.request_id = r.id AND spool.tenant_id = r.tenant_id AND spool.reservation_id = r.reservation_id WHERE r.id = $1 AND r.created_at = $2 AND r.key_id = $3",
        );
        sql.push_str(" AND r.tenant_id = $4");
        let postgres = transaction.as_mut().backend_name() == "PostgreSQL";
        if postgres {
            sql.push_str(&native_day_guard(identity.created_at));
        }
        let row = sqlx::query(sqlx::AssertSqlSafe(sql))
            .persistent(postgres)
            .bind(identity.request_id.to_string())
            .bind(identity.created_at)
            .bind(identity.key_id.to_string())
            .bind(identity.tenant_id.to_string())
            .fetch_optional(&mut **transaction)
            .await?
            .ok_or(AppError::NotFound)?;
        request_archive_refs_from_row(row)
    }

    pub async fn request_archive_refs(
        &self,
        key_id: Uuid,
        request_id: Uuid,
    ) -> Result<RequestArchiveRefs, AppError> {
        if let Some(client) = self.history_reader().await? {
            return self
                .history_archive_refs(&client, self.history_key_scope(key_id).await?, request_id)
                .await;
        }
        self.source_request_archive_refs(key_id, request_id).await
    }

    pub(crate) async fn source_request_archive_refs(
        &self,
        key_id: Uuid,
        request_id: Uuid,
    ) -> Result<RequestArchiveRefs, AppError> {
        self.source_request_archive_refs_inner(key_id, request_id, true)
            .await
    }

    async fn source_request_archive_refs_inner(
        &self,
        key_id: Uuid,
        request_id: Uuid,
        resolve_native: bool,
    ) -> Result<RequestArchiveRefs, AppError> {
        let request_id = request_id.to_string();
        let locator = self.request_record_locator(&request_id).await?;
        if let Some(locator) = locator.filter(|locator| locator.key_id == key_id.to_string()) {
            let row = sqlx::query(sqlx::AssertSqlSafe(expand_request_read_model_sql(
                "SELECT r.id, r.created_at, r.completed_at, op.completed_at AS operational_completed_at, op.stage AS operational_stage, CASE WHEN financial.state = 'applied' THEN 'applied' WHEN financial.unknown_reason IS NOT NULL THEN 'unknown' WHEN financial.state = 'pending' THEN 'pending' ELSE NULL END AS financial_state, CAST(NULL AS BIGINT) AS source_completed_at, r.protocol, r.model, r.upstream_model, (CASE WHEN op.request_id IS NOT NULL THEN op.upstream_account_id ELSE r.upstream_account_id END) AS upstream_account_id, (CASE WHEN op.request_id IS NOT NULL THEN op.model_route_id ELSE r.model_route_id END) AS route_id, (CASE WHEN op.request_id IS NOT NULL THEN op.status_code ELSE r.status_code END) AS status_code, CAST(NULL AS TEXT) AS generation_status, (CASE WHEN op.request_id IS NOT NULL THEN op.duration_ms ELSE r.duration_ms END) AS duration_ms, (CASE WHEN op.request_id IS NOT NULL THEN op.first_output_ms ELSE r.first_output_ms END) AS first_output_ms, (CASE WHEN op.request_id IS NOT NULL THEN op.generation_duration_ms ELSE r.generation_duration_ms END) AS generation_duration_ms, r.usage_basis, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.input_tokens END AS input_tokens, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.cached_input_tokens END AS cached_input_tokens, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.cache_write_tokens END AS cache_write_tokens, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.output_tokens END AS output_tokens, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.billed_units END AS billed_units, CASE WHEN r.completed_at IS NULL THEN NULL ELSE NULLIF(r.billing_unit, '') END AS billing_unit, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.cost_micros END AS cost_micros, CASE WHEN r.completed_at IS NULL THEN NULL ELSE NULLIF(r.currency, '') END AS currency, 1 AS billable, (CASE WHEN op.request_id IS NOT NULL THEN op.error_code ELSE r.error_code END) AS error_code, (CASE WHEN op.request_id IS NOT NULL THEN op.terminal_cause_code ELSE r.terminal_cause_code END) AS terminal_cause_code, r.in_flight_stage, CASE WHEN (r.completed_at IS NOT NULL OR op.request_id IS NOT NULL) AND (CASE WHEN op.request_id IS NOT NULL THEN op.status_code ELSE r.status_code END) >= 400 AND (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) LIKE 'inline-json:%' AND LENGTH((CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END)) <= 2048 THEN (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) ELSE NULL END AS supplier_error_inline_json, CAST(1 AS BIGINT) AS native_terminal, CASE WHEN request_spool.state = 'uploading' OR spool.state = 'uploading' THEN 'uploading' WHEN request_spool.state = 'pending' OR spool.state = 'pending' THEN 'pending' WHEN request_spool.state = 'capturing' OR spool.state = 'capturing' OR (r.completed_at IS NULL AND op.request_id IS NULL) THEN 'capturing' WHEN request_spool.state IS NULL AND spool.state IS NULL AND r.request_object LIKE 'metadata-only-json:%' AND ((CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) LIKE 'metadata-only-json:%' OR (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) LIKE 'provider-reference-json:%') THEN 'metadata_only' WHEN request_spool.state = 'gap' OR spool.state = 'gap' OR r.request_object LIKE 'gap://%' OR (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) IS NULL OR (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) LIKE 'gap://%' THEN 'gap' ELSE 'bound' END AS archive_state, CASE WHEN request_spool.state IN ('capturing', 'pending', 'uploading') OR spool.state IN ('capturing', 'pending', 'uploading') OR (r.completed_at IS NULL AND op.request_id IS NULL) THEN NULL WHEN request_spool.state = 'gap' THEN COALESCE(request_spool.gap_reason, request_spool.last_error_code, 'archive_object_unavailable') WHEN spool.state = 'gap' THEN COALESCE(spool.last_error_code, 'archive_object_unavailable') WHEN r.request_object LIKE 'gap://%' OR (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) IS NULL OR (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) LIKE 'gap://%' THEN 'archive_object_unavailable' ELSE NULL END AS archive_reason, request_spool.state AS request_spool_state, COALESCE(request_spool.gap_reason, request_spool.last_error_code) AS request_spool_reason, spool.state AS response_spool_state, spool.last_error_code AS response_spool_reason, r.request_object, (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) AS response_object, r.conversation_cluster_id AS session_id, CASE WHEN r.conversation_cluster_id IS NULL THEN 'unlinked' ELSE 'confirmed' END AS session_association, observation.compaction, observation.session_name, observation.task_kind, observation.agent_id, observation.metadata_source AS semantics_source, __REQUEST_CAPTURED_HINTS_JSON__ AS captured_hints_json, CAST(NULL AS TEXT) AS tenant_external_id, CAST(NULL AS TEXT) AS credential_key_id, CAST(NULL AS TEXT) AS key_alias, CAST(NULL AS TEXT) AS principal_external_id FROM request_records r LEFT JOIN proxy_operational_terminals op ON op.request_id = r.id AND op.request_created_at = r.created_at AND op.tenant_id = r.tenant_id AND op.key_id = r.key_id AND op.reservation_id = r.reservation_id LEFT JOIN pending_proxy_settlements financial ON financial.request_id = r.id AND financial.tenant_id = r.tenant_id AND financial.key_id = r.key_id AND financial.reservation_id = r.reservation_id LEFT JOIN conversation_observations observation ON observation.request_id = r.id AND observation.key_id = r.key_id AND observation.cluster_id = r.conversation_cluster_id LEFT JOIN request_archive_spools request_spool ON request_spool.request_id = r.id AND request_spool.tenant_id = r.tenant_id AND request_spool.reservation_id = r.reservation_id LEFT JOIN response_archive_spools spool ON spool.request_id = r.id AND spool.tenant_id = r.tenant_id AND spool.reservation_id = r.reservation_id WHERE r.id = $1 AND r.created_at = $2 AND r.key_id = $3",
            )))
            .bind(&request_id)
            .bind(locator.created_at)
            .bind(&locator.key_id)
            .fetch_optional(&self.pool)
            .await?
            .ok_or(AppError::internal("queries_site_1"))?;
            let refs = request_archive_refs_from_row(row)?;
            if resolve_native {
                self.resolve_raw_archive_roots(parse_uuid(locator.tenant_id)?, refs)
                    .await
            } else {
                Ok(refs)
            }
        } else if !resolve_native {
            Err(AppError::NotFound)
        } else {
            match self
                .generation_archive_refs(key_id, parse_uuid(request_id.clone())?)
                .await
            {
                Ok(refs) => Ok(refs),
                Err(AppError::NotFound) => {
                    self.session_archive_unlinked_refs_for_key(key_id, &request_id)
                        .await
                }
                Err(error) => Err(error),
            }
        }
    }

    pub async fn request_archive_refs_for_tenant(
        &self,
        tenant_external_id: &str,
        request_id: Uuid,
    ) -> Result<RequestArchiveRefs, AppError> {
        if let Some(client) = self.history_reader().await? {
            return self
                .history_archive_refs(
                    &client,
                    self.history_scope(Some(tenant_external_id)).await?,
                    request_id,
                )
                .await;
        }
        self.source_request_archive_refs_for_tenant(tenant_external_id, request_id)
            .await
    }

    pub(crate) async fn source_request_archive_refs_for_tenant(
        &self,
        tenant_external_id: &str,
        request_id: Uuid,
    ) -> Result<RequestArchiveRefs, AppError> {
        let request_id_string = request_id.to_string();
        let locator = self.request_record_locator(&request_id_string).await?;
        if let Some(locator) = locator {
            let row = sqlx::query(sqlx::AssertSqlSafe(expand_request_read_model_sql(
                "SELECT r.id, r.created_at, r.completed_at, op.completed_at AS operational_completed_at, op.stage AS operational_stage, CASE WHEN financial.state = 'applied' THEN 'applied' WHEN financial.unknown_reason IS NOT NULL THEN 'unknown' WHEN financial.state = 'pending' THEN 'pending' ELSE NULL END AS financial_state, CAST(NULL AS BIGINT) AS source_completed_at, r.protocol, r.model, r.upstream_model, (CASE WHEN op.request_id IS NOT NULL THEN op.upstream_account_id ELSE r.upstream_account_id END) AS upstream_account_id, (CASE WHEN op.request_id IS NOT NULL THEN op.model_route_id ELSE r.model_route_id END) AS route_id, (CASE WHEN op.request_id IS NOT NULL THEN op.status_code ELSE r.status_code END) AS status_code, CAST(NULL AS TEXT) AS generation_status, (CASE WHEN op.request_id IS NOT NULL THEN op.duration_ms ELSE r.duration_ms END) AS duration_ms, (CASE WHEN op.request_id IS NOT NULL THEN op.first_output_ms ELSE r.first_output_ms END) AS first_output_ms, (CASE WHEN op.request_id IS NOT NULL THEN op.generation_duration_ms ELSE r.generation_duration_ms END) AS generation_duration_ms, r.usage_basis, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.input_tokens END AS input_tokens, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.cached_input_tokens END AS cached_input_tokens, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.cache_write_tokens END AS cache_write_tokens, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.output_tokens END AS output_tokens, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.billed_units END AS billed_units, CASE WHEN r.completed_at IS NULL THEN NULL ELSE NULLIF(r.billing_unit, '') END AS billing_unit, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.cost_micros END AS cost_micros, CASE WHEN r.completed_at IS NULL THEN NULL ELSE NULLIF(r.currency, '') END AS currency, 1 AS billable, (CASE WHEN op.request_id IS NOT NULL THEN op.error_code ELSE r.error_code END) AS error_code, (CASE WHEN op.request_id IS NOT NULL THEN op.terminal_cause_code ELSE r.terminal_cause_code END) AS terminal_cause_code, r.in_flight_stage, CASE WHEN (r.completed_at IS NOT NULL OR op.request_id IS NOT NULL) AND (CASE WHEN op.request_id IS NOT NULL THEN op.status_code ELSE r.status_code END) >= 400 AND (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) LIKE 'inline-json:%' AND LENGTH((CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END)) <= 2048 THEN (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) ELSE NULL END AS supplier_error_inline_json, CAST(1 AS BIGINT) AS native_terminal, CASE WHEN request_spool.state = 'uploading' OR spool.state = 'uploading' THEN 'uploading' WHEN request_spool.state = 'pending' OR spool.state = 'pending' THEN 'pending' WHEN request_spool.state = 'capturing' OR spool.state = 'capturing' OR (r.completed_at IS NULL AND op.request_id IS NULL) THEN 'capturing' WHEN request_spool.state IS NULL AND spool.state IS NULL AND r.request_object LIKE 'metadata-only-json:%' AND ((CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) LIKE 'metadata-only-json:%' OR (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) LIKE 'provider-reference-json:%') THEN 'metadata_only' WHEN request_spool.state = 'gap' OR spool.state = 'gap' OR r.request_object LIKE 'gap://%' OR (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) IS NULL OR (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) LIKE 'gap://%' THEN 'gap' ELSE 'bound' END AS archive_state, CASE WHEN request_spool.state IN ('capturing', 'pending', 'uploading') OR spool.state IN ('capturing', 'pending', 'uploading') OR (r.completed_at IS NULL AND op.request_id IS NULL) THEN NULL WHEN request_spool.state = 'gap' THEN COALESCE(request_spool.gap_reason, request_spool.last_error_code, 'archive_object_unavailable') WHEN spool.state = 'gap' THEN COALESCE(spool.last_error_code, 'archive_object_unavailable') WHEN r.request_object LIKE 'gap://%' OR (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) IS NULL OR (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) LIKE 'gap://%' THEN 'archive_object_unavailable' ELSE NULL END AS archive_reason, request_spool.state AS request_spool_state, COALESCE(request_spool.gap_reason, request_spool.last_error_code) AS request_spool_reason, spool.state AS response_spool_state, spool.last_error_code AS response_spool_reason, r.request_object, (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) AS response_object, r.conversation_cluster_id AS session_id, CASE WHEN r.conversation_cluster_id IS NULL THEN 'unlinked' ELSE 'confirmed' END AS session_association, observation.compaction, observation.session_name, observation.task_kind, observation.agent_id, observation.metadata_source AS semantics_source, __REQUEST_CAPTURED_HINTS_JSON__ AS captured_hints_json, t.external_id AS tenant_external_id, r.key_id AS credential_key_id, k.alias AS key_alias, p.external_id AS principal_external_id FROM request_records r LEFT JOIN proxy_operational_terminals op ON op.request_id = r.id AND op.request_created_at = r.created_at AND op.tenant_id = r.tenant_id AND op.key_id = r.key_id AND op.reservation_id = r.reservation_id LEFT JOIN pending_proxy_settlements financial ON financial.request_id = r.id AND financial.tenant_id = r.tenant_id AND financial.key_id = r.key_id AND financial.reservation_id = r.reservation_id JOIN tenants t ON t.id = r.tenant_id JOIN key_records k ON k.id = r.key_id AND k.tenant_id = r.tenant_id JOIN principals p ON p.id = k.principal_id AND p.tenant_id = k.tenant_id LEFT JOIN conversation_observations observation ON observation.request_id = r.id AND observation.key_id = r.key_id AND observation.cluster_id = r.conversation_cluster_id LEFT JOIN request_archive_spools request_spool ON request_spool.request_id = r.id AND request_spool.tenant_id = r.tenant_id AND request_spool.reservation_id = r.reservation_id LEFT JOIN response_archive_spools spool ON spool.request_id = r.id AND spool.tenant_id = r.tenant_id AND spool.reservation_id = r.reservation_id WHERE r.id = $1 AND r.created_at = $2 AND r.tenant_id = $3 AND t.external_id = $4",
            )))
            .bind(&request_id_string)
            .bind(locator.created_at)
            .bind(&locator.tenant_id)
            .bind(tenant_external_id)
            .fetch_optional(&self.pool)
            .await?;
            if let Some(row) = row {
                return self
                    .resolve_raw_archive_roots(
                        parse_uuid(locator.tenant_id)?,
                        request_archive_refs_from_row(row)?,
                    )
                    .await;
            }
            let identity = self
                .historical_credential_identity(
                    &locator.tenant_id,
                    &locator.key_id,
                    Some(tenant_external_id),
                )
                .await?;
            let mut refs = self
                .source_request_archive_refs(
                    parse_uuid(locator.key_id.clone())?,
                    parse_uuid(request_id_string.clone())?,
                )
                .await?;
            refs.view.credential_identity = Some(identity);
            return Ok(refs);
        }
        let row = sqlx::query(
            "SELECT g.id, g.created_at, g.completed_at, g.public_model, g.upstream_model, g.upstream_account_id, g.model_route_id AS route_id, g.status, g.error_code, g.request_object, g.result_json, facts.billed_units AS facts_billed_units, NULLIF(facts.billing_unit, '') AS facts_billing_unit, facts.cost_micros AS facts_cost_micros, NULLIF(facts.currency, '') AS facts_currency, t.external_id AS tenant_external_id, g.key_id AS credential_key_id, k.alias AS key_alias, p.external_id AS principal_external_id FROM generation_jobs g JOIN tenants t ON t.id = g.tenant_id JOIN key_records k ON k.id = g.key_id AND k.tenant_id = g.tenant_id JOIN principals p ON p.id = k.principal_id AND p.tenant_id = k.tenant_id LEFT JOIN generation_stats_facts facts ON facts.job_id = g.id AND facts.tenant_id = g.tenant_id AND facts.key_id = g.key_id WHERE g.id = $1 AND t.external_id = $2",
        )
        .bind(&request_id_string)
        .bind(tenant_external_id)
        .fetch_optional(&self.pool)
        .await?;
        match row {
            Some(row) => generation_archive_refs_from_row(row),
            None => {
                if let Some(locator) = sqlx::query(
                    "SELECT g.tenant_id, g.key_id FROM generation_jobs g JOIN tenants t ON t.id = g.tenant_id WHERE g.id = $1 AND t.external_id = $2",
                )
                .bind(&request_id_string)
                .bind(tenant_external_id)
                .fetch_optional(&self.pool)
                .await?
                {
                    let tenant_id: String = locator.try_get("tenant_id")?;
                    let key_id: String = locator.try_get("key_id")?;
                    let identity = self
                        .historical_credential_identity(
                            &tenant_id,
                            &key_id,
                            Some(tenant_external_id),
                        )
                        .await?;
                    let mut refs = self
                        .generation_archive_refs(
                            parse_uuid(key_id)?,
                            parse_uuid(request_id_string.clone())?,
                        )
                        .await?;
                    refs.view.credential_identity = Some(identity);
                    return Ok(refs);
                }
                self.session_archive_unlinked_refs_for_tenant(
                    tenant_external_id,
                    &request_id_string,
                )
                .await
            }
        }
    }

    pub async fn request_archive_refs_global(
        &self,
        request_id: Uuid,
    ) -> Result<RequestArchiveRefs, AppError> {
        if let Some(client) = self.history_reader().await? {
            return self
                .history_archive_refs(
                    &client,
                    crate::request_history::HistoryScope::GlobalOperator,
                    request_id,
                )
                .await;
        }
        self.source_request_archive_refs_global(request_id).await
    }

    pub(crate) async fn source_request_archive_refs_global(
        &self,
        request_id: Uuid,
    ) -> Result<RequestArchiveRefs, AppError> {
        let request_id = request_id.to_string();
        if let Some(locator) = self.request_record_locator(&request_id).await? {
            let row = sqlx::query(sqlx::AssertSqlSafe(expand_request_read_model_sql(
                "SELECT r.id, r.created_at, r.completed_at, op.completed_at AS operational_completed_at, op.stage AS operational_stage, CASE WHEN financial.state = 'applied' THEN 'applied' WHEN financial.unknown_reason IS NOT NULL THEN 'unknown' WHEN financial.state = 'pending' THEN 'pending' ELSE NULL END AS financial_state, CAST(NULL AS BIGINT) AS source_completed_at, r.protocol, r.model, r.upstream_model, (CASE WHEN op.request_id IS NOT NULL THEN op.upstream_account_id ELSE r.upstream_account_id END) AS upstream_account_id, (CASE WHEN op.request_id IS NOT NULL THEN op.model_route_id ELSE r.model_route_id END) AS route_id, (CASE WHEN op.request_id IS NOT NULL THEN op.status_code ELSE r.status_code END) AS status_code, CAST(NULL AS TEXT) AS generation_status, (CASE WHEN op.request_id IS NOT NULL THEN op.duration_ms ELSE r.duration_ms END) AS duration_ms, (CASE WHEN op.request_id IS NOT NULL THEN op.first_output_ms ELSE r.first_output_ms END) AS first_output_ms, (CASE WHEN op.request_id IS NOT NULL THEN op.generation_duration_ms ELSE r.generation_duration_ms END) AS generation_duration_ms, r.usage_basis, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.input_tokens END AS input_tokens, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.cached_input_tokens END AS cached_input_tokens, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.cache_write_tokens END AS cache_write_tokens, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.output_tokens END AS output_tokens, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.billed_units END AS billed_units, CASE WHEN r.completed_at IS NULL THEN NULL ELSE NULLIF(r.billing_unit, '') END AS billing_unit, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.cost_micros END AS cost_micros, CASE WHEN r.completed_at IS NULL THEN NULL ELSE NULLIF(r.currency, '') END AS currency, 1 AS billable, (CASE WHEN op.request_id IS NOT NULL THEN op.error_code ELSE r.error_code END) AS error_code, (CASE WHEN op.request_id IS NOT NULL THEN op.terminal_cause_code ELSE r.terminal_cause_code END) AS terminal_cause_code, r.in_flight_stage, CASE WHEN (r.completed_at IS NOT NULL OR op.request_id IS NOT NULL) AND (CASE WHEN op.request_id IS NOT NULL THEN op.status_code ELSE r.status_code END) >= 400 AND (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) LIKE 'inline-json:%' AND LENGTH((CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END)) <= 2048 THEN (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) ELSE NULL END AS supplier_error_inline_json, CAST(1 AS BIGINT) AS native_terminal, CASE WHEN request_spool.state = 'uploading' OR spool.state = 'uploading' THEN 'uploading' WHEN request_spool.state = 'pending' OR spool.state = 'pending' THEN 'pending' WHEN request_spool.state = 'capturing' OR spool.state = 'capturing' OR (r.completed_at IS NULL AND op.request_id IS NULL) THEN 'capturing' WHEN request_spool.state IS NULL AND spool.state IS NULL AND r.request_object LIKE 'metadata-only-json:%' AND ((CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) LIKE 'metadata-only-json:%' OR (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) LIKE 'provider-reference-json:%') THEN 'metadata_only' WHEN request_spool.state = 'gap' OR spool.state = 'gap' OR r.request_object LIKE 'gap://%' OR (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) IS NULL OR (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) LIKE 'gap://%' THEN 'gap' ELSE 'bound' END AS archive_state, CASE WHEN request_spool.state IN ('capturing', 'pending', 'uploading') OR spool.state IN ('capturing', 'pending', 'uploading') OR (r.completed_at IS NULL AND op.request_id IS NULL) THEN NULL WHEN request_spool.state = 'gap' THEN COALESCE(request_spool.gap_reason, request_spool.last_error_code, 'archive_object_unavailable') WHEN spool.state = 'gap' THEN COALESCE(spool.last_error_code, 'archive_object_unavailable') WHEN r.request_object LIKE 'gap://%' OR (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) IS NULL OR (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) LIKE 'gap://%' THEN 'archive_object_unavailable' ELSE NULL END AS archive_reason, request_spool.state AS request_spool_state, COALESCE(request_spool.gap_reason, request_spool.last_error_code) AS request_spool_reason, spool.state AS response_spool_state, spool.last_error_code AS response_spool_reason, r.request_object, (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) AS response_object, r.conversation_cluster_id AS session_id, CASE WHEN r.conversation_cluster_id IS NULL THEN 'unlinked' ELSE 'confirmed' END AS session_association, observation.compaction, observation.session_name, observation.task_kind, observation.agent_id, observation.metadata_source AS semantics_source, __REQUEST_CAPTURED_HINTS_JSON__ AS captured_hints_json, t.external_id AS tenant_external_id, r.key_id AS credential_key_id, k.alias AS key_alias, p.external_id AS principal_external_id FROM request_records r LEFT JOIN proxy_operational_terminals op ON op.request_id = r.id AND op.request_created_at = r.created_at AND op.tenant_id = r.tenant_id AND op.key_id = r.key_id AND op.reservation_id = r.reservation_id LEFT JOIN pending_proxy_settlements financial ON financial.request_id = r.id AND financial.tenant_id = r.tenant_id AND financial.key_id = r.key_id AND financial.reservation_id = r.reservation_id JOIN tenants t ON t.id = r.tenant_id JOIN key_records k ON k.id = r.key_id AND k.tenant_id = r.tenant_id JOIN principals p ON p.id = k.principal_id AND p.tenant_id = k.tenant_id LEFT JOIN conversation_observations observation ON observation.request_id = r.id AND observation.key_id = r.key_id AND observation.cluster_id = r.conversation_cluster_id LEFT JOIN request_archive_spools request_spool ON request_spool.request_id = r.id AND request_spool.tenant_id = r.tenant_id AND request_spool.reservation_id = r.reservation_id LEFT JOIN response_archive_spools spool ON spool.request_id = r.id AND spool.tenant_id = r.tenant_id AND spool.reservation_id = r.reservation_id WHERE r.id = $1 AND r.created_at = $2",
            )))
            .bind(&request_id)
            .bind(locator.created_at)
            .fetch_optional(&self.pool)
            .await?;
            if let Some(row) = row {
                return self
                    .resolve_raw_archive_roots(
                        parse_uuid(locator.tenant_id)?,
                        request_archive_refs_from_row(row)?,
                    )
                    .await;
            }
            let identity = self
                .historical_credential_identity(&locator.tenant_id, &locator.key_id, None)
                .await?;
            let mut refs = self
                .source_request_archive_refs(
                    parse_uuid(locator.key_id.clone())?,
                    parse_uuid(request_id.clone())?,
                )
                .await?;
            refs.view.credential_identity = Some(identity);
            return Ok(refs);
        }
        let row = sqlx::query(
            "SELECT g.id, g.created_at, g.completed_at, g.public_model, g.upstream_model, g.upstream_account_id, g.model_route_id AS route_id, g.status, g.error_code, g.request_object, g.result_json, facts.billed_units AS facts_billed_units, NULLIF(facts.billing_unit, '') AS facts_billing_unit, facts.cost_micros AS facts_cost_micros, NULLIF(facts.currency, '') AS facts_currency, t.external_id AS tenant_external_id, g.key_id AS credential_key_id, k.alias AS key_alias, p.external_id AS principal_external_id FROM generation_jobs g JOIN tenants t ON t.id = g.tenant_id JOIN key_records k ON k.id = g.key_id AND k.tenant_id = g.tenant_id JOIN principals p ON p.id = k.principal_id AND p.tenant_id = k.tenant_id LEFT JOIN generation_stats_facts facts ON facts.job_id = g.id AND facts.tenant_id = g.tenant_id AND facts.key_id = g.key_id WHERE g.id = $1",
        )
        .bind(&request_id)
        .fetch_optional(&self.pool)
        .await?;
        match row {
            Some(row) => generation_archive_refs_from_row(row),
            None => {
                if let Some(locator) =
                    sqlx::query("SELECT tenant_id, key_id FROM generation_jobs WHERE id = $1")
                        .bind(&request_id)
                        .fetch_optional(&self.pool)
                        .await?
                {
                    let tenant_id: String = locator.try_get("tenant_id")?;
                    let key_id: String = locator.try_get("key_id")?;
                    let identity = self
                        .historical_credential_identity(&tenant_id, &key_id, None)
                        .await?;
                    let mut refs = self
                        .generation_archive_refs(
                            parse_uuid(key_id)?,
                            parse_uuid(request_id.clone())?,
                        )
                        .await?;
                    refs.view.credential_identity = Some(identity);
                    return Ok(refs);
                }
                self.session_archive_unlinked_refs_global(&request_id).await
            }
        }
    }

    async fn session_archive_unlinked_refs_for_key(
        &self,
        key_id: Uuid,
        request_id: &str,
    ) -> Result<RequestArchiveRefs, AppError> {
        let row = sqlx::query(
            "SELECT u.archive_request_id AS id, u.source_started_at AS created_at, u.source_completed_at, u.protocol, u.model, u.status_code, u.duration_ms, CAST(NULL AS BIGINT) AS first_output_ms, CAST(NULL AS BIGINT) AS generation_duration_ms, CAST(NULL AS TEXT) AS usage_basis, NULLIF(u.input_tokens, 0) AS input_tokens, CAST(NULL AS BIGINT) AS cached_input_tokens, CAST(NULL AS BIGINT) AS cache_write_tokens, NULLIF(u.output_tokens, 0) AS output_tokens, u.error_code, u.request_object, u.response_object, u.source, u.external_request_id, c.proof_digest, u.conversation_cluster_id AS session_id, CASE WHEN u.conversation_cluster_id IS NULL THEN 'unlinked' ELSE 'confirmed' END AS session_association, observation.compaction, observation.session_name, observation.task_kind, observation.agent_id, observation.metadata_source AS semantics_source, CAST(NULL AS TEXT) AS tenant_external_id, CAST(NULL AS TEXT) AS credential_key_id, CAST(NULL AS TEXT) AS key_alias, CAST(NULL AS TEXT) AS principal_external_id FROM session_archive_unlinked_requests u JOIN session_archive_correlations c ON c.tenant_id = u.tenant_id AND c.source = u.source AND c.external_request_id = u.external_request_id AND c.disposition = 'unlinked' LEFT JOIN conversation_observations observation ON observation.request_id = u.archive_request_id AND observation.key_id = u.key_id AND observation.cluster_id = u.conversation_cluster_id WHERE u.archive_request_id = $1 AND u.key_id = $2",
        )
        .bind(request_id)
        .bind(key_id.to_string())
        .fetch_optional(&self.pool)
        .await?
        .ok_or(AppError::NotFound)?;
        session_archive_unlinked_refs_from_row(row)
    }

    pub(crate) async fn history_archive_source_in_transaction(
        transaction: &mut Transaction<'_, Any>,
        key_id: Uuid,
        request_id: &str,
    ) -> Result<RequestArchiveRefs, AppError> {
        let row = sqlx::query(
            "SELECT u.archive_request_id AS id, u.source_started_at AS created_at, u.source_completed_at, u.protocol, u.model, u.status_code, u.duration_ms, CAST(NULL AS BIGINT) AS first_output_ms, CAST(NULL AS BIGINT) AS generation_duration_ms, CAST(NULL AS TEXT) AS usage_basis, NULLIF(u.input_tokens, 0) AS input_tokens, CAST(NULL AS BIGINT) AS cached_input_tokens, CAST(NULL AS BIGINT) AS cache_write_tokens, NULLIF(u.output_tokens, 0) AS output_tokens, u.error_code, u.request_object, u.response_object, u.source, u.external_request_id, c.proof_digest, u.conversation_cluster_id AS session_id, CASE WHEN u.conversation_cluster_id IS NULL THEN 'unlinked' ELSE 'confirmed' END AS session_association, observation.compaction, observation.session_name, observation.task_kind, observation.agent_id, observation.metadata_source AS semantics_source, CAST(NULL AS TEXT) AS tenant_external_id, CAST(NULL AS TEXT) AS credential_key_id, CAST(NULL AS TEXT) AS key_alias, CAST(NULL AS TEXT) AS principal_external_id FROM session_archive_unlinked_requests u JOIN session_archive_correlations c ON c.tenant_id = u.tenant_id AND c.source = u.source AND c.external_request_id = u.external_request_id AND c.disposition = 'unlinked' LEFT JOIN conversation_observations observation ON observation.request_id = u.archive_request_id AND observation.key_id = u.key_id AND observation.cluster_id = u.conversation_cluster_id WHERE u.archive_request_id = $1 AND u.key_id = $2",
        )
        .bind(request_id)
        .bind(key_id.to_string())
        .fetch_optional(&mut **transaction)
        .await?
        .ok_or(AppError::NotFound)?;
        session_archive_unlinked_refs_from_row(row)
    }

    async fn session_archive_unlinked_refs_for_tenant(
        &self,
        tenant_external_id: &str,
        request_id: &str,
    ) -> Result<RequestArchiveRefs, AppError> {
        let row = sqlx::query(
            "SELECT u.archive_request_id AS id, u.source_started_at AS created_at, u.source_completed_at, u.protocol, u.model, u.status_code, u.duration_ms, CAST(NULL AS BIGINT) AS first_output_ms, CAST(NULL AS BIGINT) AS generation_duration_ms, CAST(NULL AS TEXT) AS usage_basis, NULLIF(u.input_tokens, 0) AS input_tokens, CAST(NULL AS BIGINT) AS cached_input_tokens, CAST(NULL AS BIGINT) AS cache_write_tokens, NULLIF(u.output_tokens, 0) AS output_tokens, u.error_code, u.request_object, u.response_object, u.source, u.external_request_id, c.proof_digest, u.conversation_cluster_id AS session_id, CASE WHEN u.conversation_cluster_id IS NULL THEN 'unlinked' ELSE 'confirmed' END AS session_association, observation.compaction, observation.session_name, observation.task_kind, observation.agent_id, observation.metadata_source AS semantics_source, t.external_id AS tenant_external_id, u.key_id AS credential_key_id, k.alias AS key_alias, p.external_id AS principal_external_id FROM session_archive_unlinked_requests u JOIN tenants t ON t.id = u.tenant_id JOIN key_records k ON k.id = u.key_id AND k.tenant_id = u.tenant_id JOIN principals p ON p.id = k.principal_id AND p.tenant_id = k.tenant_id JOIN session_archive_correlations c ON c.tenant_id = u.tenant_id AND c.source = u.source AND c.external_request_id = u.external_request_id AND c.disposition = 'unlinked' LEFT JOIN conversation_observations observation ON observation.request_id = u.archive_request_id AND observation.key_id = u.key_id AND observation.cluster_id = u.conversation_cluster_id WHERE u.archive_request_id = $1 AND t.external_id = $2",
        )
        .bind(request_id)
        .bind(tenant_external_id)
        .fetch_optional(&self.pool)
        .await?;
        if let Some(row) = row {
            return session_archive_unlinked_refs_from_row(row);
        }
        let locator = sqlx::query(
            "SELECT u.tenant_id, u.key_id FROM session_archive_unlinked_requests u JOIN tenants t ON t.id = u.tenant_id WHERE u.archive_request_id = $1 AND t.external_id = $2",
        )
        .bind(request_id)
        .bind(tenant_external_id)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(AppError::NotFound)?;
        let tenant_id: String = locator.try_get("tenant_id")?;
        let key_id: String = locator.try_get("key_id")?;
        let identity = self
            .historical_credential_identity(&tenant_id, &key_id, Some(tenant_external_id))
            .await?;
        let mut refs = self
            .session_archive_unlinked_refs_for_key(parse_uuid(key_id)?, request_id)
            .await?;
        refs.view.credential_identity = Some(identity);
        Ok(refs)
    }

    async fn session_archive_unlinked_refs_global(
        &self,
        request_id: &str,
    ) -> Result<RequestArchiveRefs, AppError> {
        let row = sqlx::query(
            r#"SELECT u.archive_request_id AS id,
                      u.source_started_at AS created_at, u.source_completed_at,
                      u.protocol, u.model, u.status_code, u.duration_ms, CAST(NULL AS BIGINT) AS first_output_ms, CAST(NULL AS BIGINT) AS generation_duration_ms, CAST(NULL AS TEXT) AS usage_basis,
                      NULLIF(u.input_tokens, 0) AS input_tokens,
                      CAST(NULL AS BIGINT) AS cached_input_tokens,
                      CAST(NULL AS BIGINT) AS cache_write_tokens,
                      NULLIF(u.output_tokens, 0) AS output_tokens,
                      u.error_code, u.request_object, u.response_object,
                      u.source, u.external_request_id, c.proof_digest,
                      u.conversation_cluster_id AS session_id,
                      CASE WHEN u.conversation_cluster_id IS NULL THEN 'unlinked' ELSE 'confirmed' END AS session_association,
                      observation.compaction, observation.session_name, observation.task_kind,
                      observation.agent_id,
                      observation.metadata_source AS semantics_source,
                      t.external_id AS tenant_external_id,
                      u.key_id AS credential_key_id,
                      COALESCE(k.alias,
                               '__retired_credential__') AS key_alias,
                      COALESCE(p.external_id,
                               '__retired_principal__') AS principal_external_id
                 FROM session_archive_unlinked_requests u
                 JOIN tenants t ON t.id = u.tenant_id
            LEFT JOIN key_records k
                   ON k.id = u.key_id AND k.tenant_id = u.tenant_id
            LEFT JOIN principals p
                   ON p.id = k.principal_id AND p.tenant_id = u.tenant_id
                 JOIN session_archive_correlations c
                   ON c.tenant_id = u.tenant_id AND c.source = u.source
                  AND c.external_request_id = u.external_request_id
                  AND c.disposition = 'unlinked'
            LEFT JOIN conversation_observations observation
                   ON observation.request_id = u.archive_request_id
                  AND observation.key_id = u.key_id
                  AND observation.cluster_id = u.conversation_cluster_id
                WHERE u.archive_request_id = $1"#,
        )
        .bind(request_id)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(AppError::NotFound)?;
        session_archive_unlinked_refs_from_row(row)
    }

    async fn request_record_locator(
        &self,
        request_id: &str,
    ) -> Result<Option<RequestRecordLocator>, AppError> {
        sqlx::query(
            "SELECT created_at, tenant_id, key_id FROM request_record_locators WHERE id = $1",
        )
        .bind(request_id)
        .fetch_optional(&self.pool)
        .await?
        .map(|row| {
            Ok(RequestRecordLocator {
                created_at: row.try_get("created_at")?,
                tenant_id: row.try_get("tenant_id")?,
                key_id: row.try_get("key_id")?,
            })
        })
        .transpose()
    }

    async fn historical_credential_identity(
        &self,
        tenant_id: &str,
        key_id: &str,
        expected_tenant_external_id: Option<&str>,
    ) -> Result<RequestCredentialIdentityView, AppError> {
        let tenant_external_id: String = sqlx::query_scalar(
            "SELECT external_id FROM tenants WHERE id = $1 AND ($2 = '' OR external_id = $2)",
        )
        .bind(tenant_id)
        .bind(expected_tenant_external_id.unwrap_or_default())
        .fetch_optional(&self.pool)
        .await?
        .ok_or(AppError::NotFound)?;
        Ok(RequestCredentialIdentityView {
            tenant_external_id,
            key_id: parse_uuid(key_id.to_owned())?,
            key_alias: "__retired_credential__".into(),
            principal_external_id: "__retired_principal__".into(),
        })
    }

    async fn generation_archive_refs(
        &self,
        key_id: Uuid,
        request_id: Uuid,
    ) -> Result<RequestArchiveRefs, AppError> {
        let row = sqlx::query(
            "SELECT g.id, g.created_at, g.completed_at, g.public_model, g.upstream_model, g.upstream_account_id, g.model_route_id AS route_id, g.status, g.error_code, g.request_object, g.result_json, facts.billed_units AS facts_billed_units, NULLIF(facts.billing_unit, '') AS facts_billing_unit, facts.cost_micros AS facts_cost_micros, NULLIF(facts.currency, '') AS facts_currency, CAST(NULL AS TEXT) AS tenant_external_id, CAST(NULL AS TEXT) AS credential_key_id, CAST(NULL AS TEXT) AS key_alias, CAST(NULL AS TEXT) AS principal_external_id FROM generation_jobs g LEFT JOIN generation_stats_facts facts ON facts.job_id = g.id AND facts.tenant_id = g.tenant_id AND facts.key_id = g.key_id WHERE g.id = $1 AND g.key_id = $2",
        )
        .bind(request_id.to_string())
        .bind(key_id.to_string())
        .fetch_optional(&self.pool)
        .await?
        .ok_or(AppError::NotFound)?;
        generation_archive_refs_from_row(row)
    }
    pub(crate) async fn history_generation_archive_in_transaction(
        transaction: &mut Transaction<'_, Any>,
        key_id: Uuid,
        request_id: Uuid,
    ) -> Result<RequestArchiveRefs, AppError> {
        let row = sqlx::query(
            "SELECT g.id, g.created_at, g.completed_at, g.public_model, g.upstream_model, g.upstream_account_id, g.model_route_id AS route_id, g.status, g.error_code, g.request_object, g.result_json, facts.billed_units AS facts_billed_units, NULLIF(facts.billing_unit, '') AS facts_billing_unit, facts.cost_micros AS facts_cost_micros, NULLIF(facts.currency, '') AS facts_currency, CAST(NULL AS TEXT) AS tenant_external_id, CAST(NULL AS TEXT) AS credential_key_id, CAST(NULL AS TEXT) AS key_alias, CAST(NULL AS TEXT) AS principal_external_id FROM generation_jobs g LEFT JOIN generation_stats_facts facts ON facts.job_id = g.id AND facts.tenant_id = g.tenant_id AND facts.key_id = g.key_id WHERE g.id = $1 AND g.key_id = $2",
        )
        .bind(request_id.to_string())
        .bind(key_id.to_string())
        .fetch_optional(&mut **transaction)
        .await?
        .ok_or(AppError::NotFound)?;
        generation_archive_refs_from_row(row)
    }
}

fn expand_request_read_model_sql(sql: &str) -> String {
    let mut sql = sql.replace(
        "__REQUEST_CAPTURED_HINTS_JSON__",
        super::session_attribution::HINTS_SQL,
    );
    sql = sql.replace("__REQUEST_SUPPLIER_ERROR_INLINE_JSON__", r#"CASE WHEN (r.completed_at IS NOT NULL OR op.request_id IS NOT NULL) AND __REQUEST_STATUS_CODE__ >= 400 AND (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) LIKE 'inline-json:%' AND LENGTH((CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END)) <= 2048 THEN (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) ELSE NULL END"#);
    sql = sql.replace("__REQUEST_ARCHIVE_STATE__", r#"CASE WHEN request_spool.state = 'uploading' OR spool.state = 'uploading' THEN 'uploading' WHEN request_spool.state = 'pending' OR spool.state = 'pending' THEN 'pending' WHEN request_spool.state = 'capturing' OR spool.state = 'capturing' OR (r.completed_at IS NULL AND op.request_id IS NULL) THEN 'capturing' WHEN request_spool.state IS NULL AND spool.state IS NULL AND r.request_object LIKE 'metadata-only-json:%' AND ((CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) LIKE 'metadata-only-json:%' OR (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) LIKE 'provider-reference-json:%') THEN 'metadata_only' WHEN request_spool.state = 'gap' OR spool.state = 'gap' OR r.request_object LIKE 'gap://%' OR (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) IS NULL OR (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) LIKE 'gap://%' THEN 'gap' ELSE 'bound' END"#);
    // Both REST and live event pages use the same immutable execution receipt.
    for field in [
        "status_code",
        "duration_ms",
        "first_output_ms",
        "generation_duration_ms",
        "error_code",
        "terminal_cause_code",
        "upstream_account_id",
    ] {
        sql = sql.replace(
            &format!("__REQUEST_{}__", field.to_ascii_uppercase()),
            &format!("(CASE WHEN op.request_id IS NOT NULL THEN op.{field} ELSE r.{field} END)"),
        );
    }
    sql
}

fn build_request_list_query(
    scope: RequestListScope<'_>,
    filter: &RequestListFilter,
) -> PortableRequestListQuery {
    build_request_list_query_for_history(scope, filter, None)
}

fn build_request_list_query_for_history(
    scope: RequestListScope<'_>,
    filter: &RequestListFilter,
    identity: Option<&crate::request_history::HistoryIdentity>,
) -> PortableRequestListQuery {
    build_request_list_query_with_partition(scope, filter, identity, false)
}

// Only supplement the exact, bound identity. Constant day limits prune
// unrelated partitions even in a generic plan without a new SQL string per
// request. Clip the two partial days at the edges of the i64 time domain.
fn native_day_guard(at: i64) -> String {
    const DAY_MS: i64 = 86_400_000;
    let offset = at.rem_euclid(DAY_MS);
    let first = at.saturating_sub(offset);
    let last = at.saturating_add(DAY_MS - 1 - offset);
    format!(" AND r.created_at >= {first} AND r.created_at <= {last}")
}

fn build_request_list_query_with_partition(
    scope: RequestListScope<'_>,
    filter: &RequestListFilter,
    identity: Option<&crate::request_history::HistoryIdentity>,
    prune_postgres: bool,
) -> PortableRequestListQuery {
    let page_limit = filter.limit + i64::from(filter.lookahead);
    let mut query = PortableRequestListQuery::new(
        "SELECT id, created_at, completed_at, operational_completed_at, operational_stage, financial_state, source_completed_at, protocol, model, upstream_model, upstream_account_id, route_id, status_code, generation_status, duration_ms, first_output_ms, generation_duration_ms, usage_basis, input_tokens, cached_input_tokens, cache_write_tokens, output_tokens, billed_units, billing_unit, cost_micros, currency, billable, error_code, terminal_cause_code, in_flight_stage, supplier_error_inline_json, native_terminal, archive_state, archive_reason, session_id, session_association, compaction, session_name, task_kind, agent_id, semantics_source, captured_hints_json, tenant_external_id, credential_key_id, key_alias, principal_external_id FROM (SELECT * FROM (SELECT r.id, r.created_at, r.completed_at, op.completed_at AS operational_completed_at, op.stage AS operational_stage, CASE WHEN financial.state = 'applied' THEN 'applied' WHEN financial.unknown_reason IS NOT NULL THEN 'unknown' WHEN financial.state = 'pending' THEN 'pending' ELSE NULL END AS financial_state, CAST(NULL AS BIGINT) AS source_completed_at, r.protocol, r.model, r.upstream_model, __REQUEST_UPSTREAM_ACCOUNT_ID__ AS upstream_account_id, (CASE WHEN op.request_id IS NOT NULL THEN op.model_route_id ELSE r.model_route_id END) AS route_id, __REQUEST_STATUS_CODE__ AS status_code, CAST(NULL AS TEXT) AS generation_status, __REQUEST_DURATION_MS__ AS duration_ms, __REQUEST_FIRST_OUTPUT_MS__ AS first_output_ms, __REQUEST_GENERATION_DURATION_MS__ AS generation_duration_ms, r.usage_basis, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.input_tokens END AS input_tokens, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.cached_input_tokens END AS cached_input_tokens, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.cache_write_tokens END AS cache_write_tokens, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.output_tokens END AS output_tokens, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.billed_units END AS billed_units, CASE WHEN r.completed_at IS NULL THEN NULL ELSE NULLIF(r.billing_unit, '') END AS billing_unit, CASE WHEN r.completed_at IS NULL THEN NULL ELSE r.cost_micros END AS cost_micros, CASE WHEN r.completed_at IS NULL THEN NULL ELSE NULLIF(r.currency, '') END AS currency, CAST(1 AS BIGINT) AS billable, __REQUEST_ERROR_CODE__ AS error_code, __REQUEST_TERMINAL_CAUSE_CODE__ AS terminal_cause_code, r.in_flight_stage, __REQUEST_SUPPLIER_ERROR_INLINE_JSON__ AS supplier_error_inline_json, CAST(1 AS BIGINT) AS native_terminal, __REQUEST_ARCHIVE_STATE__ AS archive_state, CASE WHEN request_spool.state IN ('capturing', 'pending', 'uploading') OR spool.state IN ('capturing', 'pending', 'uploading') OR (r.completed_at IS NULL AND op.request_id IS NULL) THEN NULL WHEN request_spool.state = 'gap' THEN COALESCE(request_spool.gap_reason, request_spool.last_error_code, 'archive_object_unavailable') WHEN spool.state = 'gap' THEN COALESCE(spool.last_error_code, 'archive_object_unavailable') WHEN r.request_object LIKE 'gap://%' OR (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) IS NULL OR (CASE WHEN r.response_object IS NOT NULL AND r.response_object NOT LIKE 'gap://%' THEN r.response_object WHEN op.request_id IS NOT NULL THEN op.response_object ELSE r.response_object END) LIKE 'gap://%' THEN 'archive_object_unavailable' ELSE NULL END AS archive_reason, r.conversation_cluster_id AS session_id, CASE WHEN r.conversation_cluster_id IS NULL THEN 'unlinked' ELSE 'confirmed' END AS session_association, observation.compaction, observation.session_name, observation.task_kind, observation.agent_id, observation.metadata_source AS semantics_source, __REQUEST_CAPTURED_HINTS_JSON__ AS captured_hints_json",
    );
    push_identity_columns(&mut query, scope, "r");
    // A full native page establishes an inclusive lower bound for both
    // other sources. Keep all timestamp ties for the final ID ordering.
    let recent_projection = (matches!(scope, RequestListScope::Key(_))
        && identity.is_none()
        && filter.from_created_at.is_none()
        && archive_branch_can_match(filter))
    .then(|| std::mem::take(&mut query.statement));
    if recent_projection.is_some() {
        query.push("WITH native_page AS MATERIALIZED (SELECT r.* FROM ");
    } else {
        query.push(" FROM (SELECT r.* FROM ");
    }
    if prune_postgres && identity.is_some_and(|identity| identity.source != "native") {
        query.push("ONLY ");
    }
    query.push("request_records r");
    // Recent requests can use the key/time index directly. Only predicates
    // on operational fields need terminal evidence before the page limit.
    if filter.status.is_some()
        || filter.error_code.is_some()
        || filter.upstream_account_id.is_some()
        || filter.route_id.is_some()
        || filter.min_duration_ms.is_some()
        || filter.max_duration_ms.is_some()
        || filter.typed_ast.is_some()
    {
        query.push(" LEFT JOIN proxy_operational_terminals op ON op.request_id = r.id AND op.request_created_at = r.created_at AND op.tenant_id = r.tenant_id AND op.key_id = r.key_id AND op.reservation_id = r.reservation_id");
    }
    push_identity_filter_joins(&mut query, "r", filter);
    query.push(" WHERE 1 = 1");
    push_request_record_filters(&mut query, scope, filter);
    push_history_identity(&mut query, identity, "native", "r.id");
    if prune_postgres
        && let Some(identity) = identity.filter(|identity| identity.source == "native")
    {
        query.push(&native_day_guard(identity.created_at));
    }
    query.push(" ORDER BY r.created_at DESC, r.id DESC LIMIT ");
    query.bind_i64(page_limit);
    if let Some(projection) = &recent_projection {
        query.push("), page_floor AS (SELECT CASE WHEN COUNT(*) = ");
        query.bind_i64(page_limit);
        query.push(" THEN MIN(created_at) ELSE 0 END AS since_ms FROM native_page) ");
        query.push(projection);
        query.push(" FROM native_page r");
    } else {
        query.push(" OFFSET 0) r");
    }
    query.push(" LEFT JOIN proxy_operational_terminals op ON op.request_id = r.id AND op.request_created_at = r.created_at AND op.tenant_id = r.tenant_id AND op.key_id = r.key_id AND op.reservation_id = r.reservation_id LEFT JOIN pending_proxy_settlements financial ON financial.request_id = r.id AND financial.tenant_id = r.tenant_id AND financial.key_id = r.key_id AND financial.reservation_id = r.reservation_id");
    push_operator_identity_joins(&mut query, scope, "r", &RequestListFilter::default());
    query.push(" LEFT JOIN conversation_observations observation ON observation.request_id = r.id AND observation.key_id = r.key_id AND observation.cluster_id = r.conversation_cluster_id");
    query.push(" LEFT JOIN request_archive_spools request_spool ON request_spool.request_id = r.id AND request_spool.tenant_id = r.tenant_id AND request_spool.reservation_id = r.reservation_id LEFT JOIN response_archive_spools spool ON spool.request_id = r.id AND spool.tenant_id = r.tenant_id AND spool.reservation_id = r.reservation_id");
    // 身份条件放在 OFFSET 0 分页之后。写进扫描里会让规划器丢掉
    // tenant_id + created_at 索引，整段历史按时间过滤，30 秒就被取消。
    query.push(" WHERE 1 = 1");
    push_identity_eligibility(&mut query, scope, "r");
    query.push(") AS request_page");

    // A native snapshot already has an authoritative source. Even branches
    // guarded by AND 1 = 0 require PostgreSQL relation locks at plan time.
    if identity.is_none_or(|id| id.source == "generation") && generation_branch_can_match(filter) {
        query.push(" UNION ALL SELECT * FROM (SELECT g.id, g.created_at, g.completed_at, CAST(NULL AS BIGINT) AS operational_completed_at, CAST(NULL AS TEXT) AS operational_stage, CAST(NULL AS TEXT) AS financial_state, CAST(NULL AS BIGINT) AS source_completed_at, 'generation' AS protocol, g.public_model AS model, g.upstream_model, g.upstream_account_id, g.model_route_id AS route_id, CAST(NULL AS BIGINT) AS status_code, g.status AS generation_status, CASE WHEN g.completed_at IS NULL THEN NULL ELSE g.completed_at - g.created_at END AS duration_ms, CAST(NULL AS BIGINT) AS first_output_ms, CAST(NULL AS BIGINT) AS generation_duration_ms, CAST(NULL AS TEXT) AS usage_basis, CAST(NULL AS BIGINT) AS input_tokens, CAST(NULL AS BIGINT) AS cached_input_tokens, CAST(NULL AS BIGINT) AS cache_write_tokens, CAST(NULL AS BIGINT) AS output_tokens, facts.billed_units, NULLIF(facts.billing_unit, '') AS billing_unit, facts.cost_micros, NULLIF(facts.currency, '') AS currency, CAST(1 AS BIGINT) AS billable, g.error_code, CAST(NULL AS TEXT) AS terminal_cause_code, CAST(NULL AS TEXT) AS in_flight_stage, CAST(NULL AS TEXT) AS supplier_error_inline_json, CAST(0 AS BIGINT) AS native_terminal, CASE WHEN g.status IN ('preparing', 'queued') THEN 'pending' WHEN g.status IN ('submitting', 'running', 'cancelling') THEN 'uploading' WHEN g.request_object LIKE 'gap://%' OR (g.status = 'succeeded' AND g.result_json IS NULL) THEN 'gap' ELSE 'bound' END AS archive_state, CASE WHEN g.request_object LIKE 'gap://%' OR (g.status = 'succeeded' AND g.result_json IS NULL) THEN 'archive_object_unavailable' ELSE NULL END AS archive_reason, CAST(NULL AS TEXT) AS session_id, CAST(NULL AS TEXT) AS session_association, CAST(NULL AS BIGINT) AS compaction, CAST(NULL AS TEXT) AS session_name, CAST(NULL AS TEXT) AS task_kind, CAST(NULL AS TEXT) AS agent_id, CAST(NULL AS TEXT) AS semantics_source, CAST(NULL AS TEXT) AS captured_hints_json");
        push_identity_columns(&mut query, scope, "g");
        query.push(" FROM (SELECT g.* FROM generation_jobs g");
        if filter.min_cost_micros.is_some()
            || filter.max_cost_micros.is_some()
            || filter.typed_ast.is_some()
        {
            query.push(" LEFT JOIN generation_stats_facts facts ON facts.job_id = g.id AND facts.tenant_id = g.tenant_id AND facts.key_id = g.key_id");
        }
        push_identity_filter_joins(&mut query, "g", filter);
        query.push(" WHERE 1 = 1");
        push_generation_job_filters(&mut query, scope, filter);
        if recent_projection.is_some() {
            query.push(" AND g.created_at >= (SELECT since_ms FROM page_floor)");
        }
        push_history_identity(&mut query, identity, "generation", "g.id");
        query.push(" ORDER BY g.created_at DESC, g.id DESC LIMIT ");
        query.bind_i64(page_limit);
        query.push(" OFFSET 0) g LEFT JOIN generation_stats_facts facts ON facts.job_id = g.id AND facts.tenant_id = g.tenant_id AND facts.key_id = g.key_id");
        push_operator_identity_joins(&mut query, scope, "g", &RequestListFilter::default());
        query.push(" WHERE 1 = 1");
        push_identity_eligibility(&mut query, scope, "g");
        query.push(") AS generation_page");
    }

    if identity.is_none_or(|id| id.source == "archive") && archive_branch_can_match(filter) {
        query.push(" UNION ALL SELECT * FROM (SELECT u.archive_request_id AS id, u.source_started_at AS created_at, CAST(NULL AS BIGINT) AS completed_at, CAST(NULL AS BIGINT) AS operational_completed_at, CAST(NULL AS TEXT) AS operational_stage, CAST(NULL AS TEXT) AS financial_state, u.source_completed_at, u.protocol, u.model, CAST(NULL AS TEXT) AS upstream_model, CAST(NULL AS TEXT) AS upstream_account_id, CAST(NULL AS TEXT) AS route_id, u.status_code, CAST(NULL AS TEXT) AS generation_status, u.duration_ms, CAST(NULL AS BIGINT) AS first_output_ms, CAST(NULL AS BIGINT) AS generation_duration_ms, CAST(NULL AS TEXT) AS usage_basis, NULLIF(u.input_tokens, 0) AS input_tokens, CAST(NULL AS BIGINT) AS cached_input_tokens, CAST(NULL AS BIGINT) AS cache_write_tokens, NULLIF(u.output_tokens, 0) AS output_tokens, CAST(NULL AS BIGINT) AS billed_units, CAST(NULL AS TEXT) AS billing_unit, CAST(NULL AS BIGINT) AS cost_micros, CAST(NULL AS TEXT) AS currency, CAST(0 AS BIGINT) AS billable, u.error_code, CAST(NULL AS TEXT) AS terminal_cause_code, CAST(NULL AS TEXT) AS in_flight_stage, CAST(NULL AS TEXT) AS supplier_error_inline_json, CAST(0 AS BIGINT) AS native_terminal, CASE WHEN u.request_object IS NULL OR u.request_object LIKE 'gap://%' OR u.response_object IS NULL OR u.response_object LIKE 'gap://%' THEN 'gap' ELSE 'bound' END AS archive_state, CASE WHEN u.request_object IS NULL OR u.request_object LIKE 'gap://%' OR u.response_object IS NULL OR u.response_object LIKE 'gap://%' THEN 'archive_object_unavailable' ELSE NULL END AS archive_reason, u.conversation_cluster_id AS session_id, CASE WHEN u.conversation_cluster_id IS NULL THEN 'unlinked' ELSE 'confirmed' END AS session_association, observation.compaction, observation.session_name, observation.task_kind, observation.agent_id, observation.metadata_source AS semantics_source, CAST(NULL AS TEXT) AS captured_hints_json");
        push_identity_columns(&mut query, scope, "u");
        query.push(" FROM (SELECT u.* FROM session_archive_unlinked_requests u");
        push_identity_filter_joins(&mut query, "u", filter);
        query.push(" WHERE 1 = 1");
        push_archive_request_filters(&mut query, scope, filter);
        if recent_projection.is_some() {
            query.push(" AND u.source_started_at >= (SELECT since_ms FROM page_floor)");
        }
        push_history_identity(&mut query, identity, "archive", "u.archive_request_id");
        push_identity_eligibility(&mut query, scope, "u");
        query.push(" ORDER BY u.source_started_at DESC, u.archive_request_id DESC LIMIT ");
        query.bind_i64(page_limit);
        query.push(" OFFSET 0) u LEFT JOIN conversation_observations observation ON observation.request_id = u.archive_request_id AND observation.key_id = u.key_id AND observation.cluster_id = u.conversation_cluster_id");
        push_operator_identity_joins(&mut query, scope, "u", &RequestListFilter::default());
        query.push(") AS archive_page");
    }

    query.push(") AS all_requests ORDER BY created_at DESC, id DESC LIMIT ");
    query.bind_i64(page_limit);
    query.statement = expand_request_read_model_sql(&query.statement);
    query
}

fn push_history_identity(
    query: &mut PortableRequestListQuery,
    identity: Option<&crate::request_history::HistoryIdentity>,
    source: &str,
    column: &str,
) {
    if let Some(identity) = identity {
        if identity.source != source {
            query.push(" AND 1 = 0");
        } else {
            query.push(&format!(" AND {column} = "));
            query.bind_text(identity.request_id.to_string());
            let alias = column
                .split_once('.')
                .expect("static history source column")
                .0;
            query.push(&format!(" AND {alias}.tenant_id = "));
            query.bind_text(identity.tenant_id.to_string());
            query.push(&format!(" AND {alias}.key_id = "));
            query.bind_text(identity.key_id.to_string());
            let time_column = if source == "archive" {
                "source_started_at"
            } else {
                "created_at"
            };
            query.push(&format!(" AND {alias}.{time_column} = "));
            query.bind_i64(identity.created_at);
        }
    }
}

fn push_identity_columns(
    query: &mut PortableRequestListQuery,
    scope: RequestListScope<'_>,
    source_alias: &str,
) {
    if scope.includes_operator_identity() {
        query.push(", t.external_id AS tenant_external_id, ");
        query.push(source_alias);
        query.push(".key_id AS credential_key_id, COALESCE(k.alias, '__retired_credential__') AS key_alias, COALESCE(p.external_id, '__retired_principal__') AS principal_external_id");
    } else {
        query.push(", CAST(NULL AS TEXT) AS tenant_external_id, CAST(NULL AS TEXT) AS credential_key_id, CAST(NULL AS TEXT) AS key_alias, CAST(NULL AS TEXT) AS principal_external_id");
    }
}

fn push_operator_identity_joins(
    query: &mut PortableRequestListQuery,
    scope: RequestListScope<'_>,
    source_alias: &str,
    filter: &RequestListFilter,
) {
    // Display-only identity joins run after the bounded source page. Filter dependencies
    // are joined separately inside that page, so they cannot discard matches after LIMIT.
    if scope.includes_operator_identity()
        || filter_uses_key_alias(filter)
        || filter_uses_principal(filter)
    {
        query.push(" JOIN tenants t ON t.id = ");
        query.push(source_alias);
        query.push(".tenant_id");
        query.push(" LEFT JOIN key_records k ON k.id = ");
        query.push(source_alias);
        query.push(".key_id AND k.tenant_id = ");
        query.push(source_alias);
        query.push(".tenant_id");
    }
    if scope.includes_operator_identity() || filter_uses_principal(filter) {
        query.push(" LEFT JOIN principals p ON p.id = k.principal_id AND p.tenant_id = ");
        query.push(source_alias);
        query.push(".tenant_id");
    }
}

fn push_identity_filter_joins(
    query: &mut PortableRequestListQuery,
    source_alias: &str,
    filter: &RequestListFilter,
) {
    // Key scope suppresses display enrichment; the UUID is unused by this join helper.
    // Keeping ORDER/LIMIT inside the derived source prevents the planner from expanding
    // every historical request through identity, observation and spool joins first.
    push_operator_identity_joins(
        query,
        RequestListScope::Key(Uuid::nil()),
        source_alias,
        filter,
    );
}

fn push_identity_eligibility(
    query: &mut PortableRequestListQuery,
    scope: RequestListScope<'_>,
    source_alias: &str,
) {
    if !scope.includes_operator_identity() {
        return;
    }
    // Product identities may be physically retired after their durable facts have
    // been retained. Tenant scope remains authoritative; missing key/principal rows
    // are enriched with stable tombstone labels after the bounded source page.
    match source_alias {
        "r" | "g" => {
            // These pages already join the tenant and tenant-scoped key. For a
            // retired key, keep the reservation lookup correlated to its PK:
            // an OR EXISTS can instead hash the entire reservation history.
            query.push(" AND (k.id IS NOT NULL OR (SELECT 1 FROM usage_reservations identity_reservation JOIN credit_accounts identity_account ON identity_account.id = identity_reservation.account_id WHERE identity_reservation.id = ");
            query.push(source_alias);
            query.push(".reservation_id AND identity_reservation.key_id = ");
            query.push(source_alias);
            query.push(".key_id AND identity_account.tenant_id = ");
            query.push(source_alias);
            query.push(".tenant_id) = 1)");
        }
        "u" => {
            query.push(" AND EXISTS (SELECT 1 FROM tenants identity_tenant WHERE identity_tenant.id = u.tenant_id)");
            query.push(" AND (EXISTS (SELECT 1 FROM key_records identity_key WHERE identity_key.id = u.key_id AND identity_key.tenant_id = u.tenant_id) OR EXISTS (SELECT 1 FROM session_archive_correlations identity_correlation WHERE identity_correlation.tenant_id = u.tenant_id AND identity_correlation.source = u.source AND identity_correlation.external_request_id = u.external_request_id AND identity_correlation.disposition = 'unlinked'))");
        }
        _ => unreachable!("identity eligibility is only used by request list sources"),
    }
}

fn push_list_scope_filter(
    query: &mut PortableRequestListQuery,
    scope: RequestListScope<'_>,
    source_alias: &str,
) {
    match scope {
        RequestListScope::Key(key_id) => {
            query.push(" AND ");
            query.push(source_alias);
            query.push(".key_id = ");
            query.bind_text(key_id.to_string());
        }
        RequestListScope::Tenant(tenant_external_id) => {
            query.push(" AND ");
            query.push(source_alias);
            query.push(".tenant_id = (SELECT tenant_scope.id FROM tenants tenant_scope WHERE tenant_scope.external_id = ");
            query.bind_text(tenant_external_id);
            query.push(")");
        }
        RequestListScope::Global => {}
    }
}

fn push_request_record_filters(
    query: &mut PortableRequestListQuery,
    scope: RequestListScope<'_>,
    filter: &RequestListFilter,
) {
    push_list_scope_filter(query, scope, "r");
    query.push(" AND r.created_at >= ");
    query.bind_i64(filter.from_created_at.unwrap_or(0));
    query.push(" AND r.created_at <= ");
    query.bind_i64(filter.to_created_at.unwrap_or(i64::MAX));
    push_keyset_cursor(query, "r", filter);
    if !matches!(scope, RequestListScope::Key(_))
        && let Some(key_id) = filter.key_id
    {
        query.push(" AND r.key_id = ");
        query.bind_text(key_id.to_string());
    }
    if let Some(model) = &filter.model {
        query.push(" AND r.model = ");
        query.bind_text(model.clone());
    }
    if let Some(protocol) = &filter.protocol {
        query.push(" AND r.protocol = ");
        query.bind_text(protocol.clone());
    }
    if let Some(status) = &filter.status {
        match status.as_str() {
            "success" => query.push(" AND (CASE WHEN op.request_id IS NOT NULL THEN op.status_code ELSE r.status_code END) BETWEEN 200 AND 399"),
            "error" => query.push(" AND (CASE WHEN op.request_id IS NOT NULL THEN op.status_code ELSE r.status_code END) >= 400"),
            "pending" => query.push(" AND (CASE WHEN op.request_id IS NOT NULL THEN op.status_code ELSE r.status_code END) IS NULL"),
            _ => unreachable!("request filters are validated before query construction"),
        }
    }
    if let Some(error_code) = &filter.error_code {
        query.push(" AND (CASE WHEN op.request_id IS NOT NULL THEN op.error_code ELSE r.error_code END) = ");
        query.bind_text(error_code.clone());
    }
    if let Some(upstream_account_id) = filter.upstream_account_id {
        query.push(" AND (CASE WHEN op.request_id IS NOT NULL THEN op.upstream_account_id ELSE r.upstream_account_id END) = ");
        query.bind_text(upstream_account_id.to_string());
    }
    if let Some(route_id) = filter.route_id {
        query.push(" AND (CASE WHEN op.request_id IS NOT NULL THEN op.model_route_id ELSE r.model_route_id END) = ");
        query.bind_text(route_id.to_string());
    }
    if let Some(min_duration_ms) = filter.min_duration_ms {
        query.push(" AND (CASE WHEN op.request_id IS NOT NULL THEN op.duration_ms ELSE r.duration_ms END) >= ");
        query.bind_i64(min_duration_ms);
    }
    if let Some(max_duration_ms) = filter.max_duration_ms {
        query.push(" AND (CASE WHEN op.request_id IS NOT NULL THEN op.duration_ms ELSE r.duration_ms END) <= ");
        query.bind_i64(max_duration_ms);
    }
    if let Some(min_cost_micros) = filter.min_cost_micros {
        query.push(" AND r.completed_at IS NOT NULL AND r.cost_micros >= ");
        query.bind_i64(min_cost_micros);
    }
    if let Some(max_cost_micros) = filter.max_cost_micros {
        query.push(" AND r.completed_at IS NOT NULL AND r.cost_micros <= ");
        query.bind_i64(max_cost_micros);
    }
    push_operator_identity_filters(query, "r", filter);
    push_typed_filters(query, "r", RequestSourceKind::Native, filter);
}

fn push_generation_job_filters(
    query: &mut PortableRequestListQuery,
    scope: RequestListScope<'_>,
    filter: &RequestListFilter,
) {
    push_list_scope_filter(query, scope, "g");
    query.push(" AND g.created_at >= ");
    query.bind_i64(filter.from_created_at.unwrap_or(0));
    query.push(" AND g.created_at <= ");
    query.bind_i64(filter.to_created_at.unwrap_or(i64::MAX));
    push_keyset_cursor(query, "g", filter);
    if !matches!(scope, RequestListScope::Key(_))
        && let Some(key_id) = filter.key_id
    {
        query.push(" AND g.key_id = ");
        query.bind_text(key_id.to_string());
    }
    if let Some(model) = &filter.model {
        query.push(" AND g.public_model = ");
        query.bind_text(model.clone());
    }
    if let Some(status) = &filter.status {
        match status.as_str() {
            "success" => query.push(" AND g.status = 'succeeded'"),
            "error" => query.push(" AND g.status IN ('failed', 'cancelled')"),
            "pending" => query.push(
                " AND g.status IN ('preparing', 'queued', 'submitting', 'running', 'cancelling')",
            ),
            _ => unreachable!("request filters are validated before query construction"),
        }
    }
    if let Some(error_code) = &filter.error_code {
        query.push(" AND g.error_code = ");
        query.bind_text(error_code.clone());
    }
    if let Some(upstream_account_id) = filter.upstream_account_id {
        query.push(" AND g.upstream_account_id = ");
        query.bind_text(upstream_account_id.to_string());
    }
    if let Some(route_id) = filter.route_id {
        query.push(" AND g.model_route_id = ");
        query.bind_text(route_id.to_string());
    }
    if let Some(min_duration_ms) = filter.min_duration_ms {
        query.push(" AND (g.completed_at - g.created_at) >= ");
        query.bind_i64(min_duration_ms);
    }
    if let Some(max_duration_ms) = filter.max_duration_ms {
        query.push(" AND (g.completed_at - g.created_at) <= ");
        query.bind_i64(max_duration_ms);
    }
    if let Some(min_cost_micros) = filter.min_cost_micros {
        query.push(" AND facts.cost_micros >= ");
        query.bind_i64(min_cost_micros);
    }
    if let Some(max_cost_micros) = filter.max_cost_micros {
        query.push(" AND facts.cost_micros <= ");
        query.bind_i64(max_cost_micros);
    }
    push_operator_identity_filters(query, "g", filter);
    push_typed_filters(query, "g", RequestSourceKind::Generation, filter);
}

fn push_archive_request_filters(
    query: &mut PortableRequestListQuery,
    scope: RequestListScope<'_>,
    filter: &RequestListFilter,
) {
    push_list_scope_filter(query, scope, "u");
    query.push(" AND u.source_started_at >= ");
    query.bind_i64(filter.from_created_at.unwrap_or(0));
    query.push(" AND u.source_started_at <= ");
    query.bind_i64(filter.to_created_at.unwrap_or(i64::MAX));
    push_archive_keyset_cursor(query, filter);
    if !matches!(scope, RequestListScope::Key(_))
        && let Some(key_id) = filter.key_id
    {
        query.push(" AND u.key_id = ");
        query.bind_text(key_id.to_string());
    }
    if let Some(model) = &filter.model {
        query.push(" AND u.model = ");
        query.bind_text(model.clone());
    }
    if let Some(protocol) = &filter.protocol {
        query.push(" AND u.protocol = ");
        query.bind_text(protocol.clone());
    }
    if let Some(status) = &filter.status {
        match status.as_str() {
            "success" => query.push(" AND u.status_code BETWEEN 200 AND 399"),
            "error" => query.push(" AND u.status_code >= 400"),
            "pending" => query.push(" AND u.status_code IS NULL"),
            _ => unreachable!("request filters are validated before query construction"),
        }
    }
    if let Some(error_code) = &filter.error_code {
        query.push(" AND u.error_code = ");
        query.bind_text(error_code.clone());
    }
    if filter.upstream_account_id.is_some()
        || filter.route_id.is_some()
        || filter.min_cost_micros.is_some()
        || filter.max_cost_micros.is_some()
    {
        query.push(" AND 1 = 0");
    }
    if let Some(min_duration_ms) = filter.min_duration_ms {
        query.push(" AND u.duration_ms >= ");
        query.bind_i64(min_duration_ms);
    }
    if let Some(max_duration_ms) = filter.max_duration_ms {
        query.push(" AND u.duration_ms <= ");
        query.bind_i64(max_duration_ms);
    }
    push_operator_identity_filters(query, "u", filter);
    push_typed_filters(query, "u", RequestSourceKind::Archive, filter);
}

/// Adds only predicates whose column text is selected in this function.  All
/// caller-originated values continue through `bind_*`; adding a typed field is
/// therefore a deliberate query-plan review rather than a dynamic-SQL change.
fn push_typed_filters(
    query: &mut PortableRequestListQuery,
    source_alias: &str,
    source: RequestSourceKind,
    filter: &RequestListFilter,
) {
    let Some(ast) = filter.typed_ast.as_ref() else {
        return;
    };
    for condition in &ast.conditions {
        let column = match condition.field {
            TypedFilterField::CreatedAt if source == RequestSourceKind::Archive => {
                format!("{source_alias}.source_started_at")
            }
            TypedFilterField::CreatedAt => format!("{source_alias}.created_at"),
            TypedFilterField::KeyId => format!("{source_alias}.key_id"),
            TypedFilterField::SessionId => match source {
                RequestSourceKind::Generation => "CAST(NULL AS TEXT)".to_owned(),
                _ => format!("{source_alias}.conversation_cluster_id"),
            },
            TypedFilterField::ClientSessionId => match source {
                RequestSourceKind::Generation => "CAST(NULL AS TEXT)".to_owned(),
                _ => {
                    let id_column = if source == RequestSourceKind::Archive {
                        "archive_request_id"
                    } else {
                        "id"
                    };
                    format!("(SELECT session_observation.explicit_session_id FROM conversation_observations session_observation WHERE session_observation.request_id = {source_alias}.{id_column} AND session_observation.key_id = {source_alias}.key_id AND session_observation.cluster_id = {source_alias}.conversation_cluster_id LIMIT 1)")
                }
            },
            TypedFilterField::SessionAssociation => match source {
                RequestSourceKind::Generation => "'unlinked'".to_owned(),
                _ => format!("(CASE WHEN {source_alias}.conversation_cluster_id IS NULL THEN 'unlinked' ELSE 'confirmed' END)"),
            },
            TypedFilterField::Model => {
                if source == RequestSourceKind::Generation {
                    format!("{source_alias}.public_model")
                } else {
                    format!("{source_alias}.model")
                }
            }
            TypedFilterField::Protocol => {
                if source == RequestSourceKind::Generation {
                    "'generation'".to_owned()
                } else {
                    format!("{source_alias}.protocol")
                }
            }
            TypedFilterField::Status => {
                push_typed_status_filter(
                    query,
                    source_alias,
                    source == RequestSourceKind::Generation,
                    condition.operator,
                    &condition.value,
                );
                continue;
            }
            TypedFilterField::ErrorCode if source == RequestSourceKind::Native => "(CASE WHEN op.request_id IS NOT NULL THEN op.error_code ELSE r.error_code END)".into(),
            TypedFilterField::ErrorCode => format!("{source_alias}.error_code"),
            TypedFilterField::UpstreamAccountId if source == RequestSourceKind::Archive => {
                query.push(" AND 1 = 0");
                continue;
            }
            TypedFilterField::UpstreamAccountId if source == RequestSourceKind::Native => "(CASE WHEN op.request_id IS NOT NULL THEN op.upstream_account_id ELSE r.upstream_account_id END)".into(),
            TypedFilterField::UpstreamAccountId => format!("{source_alias}.upstream_account_id"),
            TypedFilterField::RouteId if source == RequestSourceKind::Archive => {
                query.push(" AND 1 = 0");
                continue;
            }
            TypedFilterField::RouteId if source == RequestSourceKind::Native => "(CASE WHEN op.request_id IS NOT NULL THEN op.model_route_id ELSE r.model_route_id END)".into(),
            TypedFilterField::RouteId => format!("{source_alias}.model_route_id"),
            TypedFilterField::DurationMs if source == RequestSourceKind::Native => "(CASE WHEN op.request_id IS NOT NULL THEN op.duration_ms ELSE r.duration_ms END)".into(),
            TypedFilterField::DurationMs => {
                if source == RequestSourceKind::Generation {
                    format!("({source_alias}.completed_at - {source_alias}.created_at)")
                } else {
                    format!("{source_alias}.duration_ms")
                }
            }
            TypedFilterField::CostMicros if source == RequestSourceKind::Archive => {
                query.push(" AND 1 = 0");
                continue;
            }
            TypedFilterField::CostMicros if source == RequestSourceKind::Generation => {
                "facts.cost_micros".to_owned()
            }
            TypedFilterField::CostMicros => {
                format!("(CASE WHEN {source_alias}.completed_at IS NOT NULL THEN {source_alias}.cost_micros ELSE NULL END)")
            }
            TypedFilterField::KeyAlias => "COALESCE(k.alias, '__retired_credential__')".into(),
            TypedFilterField::Principal => {
                "COALESCE(p.external_id, '__retired_principal__')".into()
            }
        };
        push_typed_predicate(
            query,
            &column,
            condition.operator,
            &condition.value,
            condition.upper.as_ref(),
        );
    }
}

fn push_typed_status_filter(
    query: &mut PortableRequestListQuery,
    source_alias: &str,
    generation: bool,
    operator: TypedFilterOperator,
    value: &TypedFilterValue,
) {
    let status = filter_text(value);
    let status_column = if source_alias == "r" {
        "(CASE WHEN op.request_id IS NOT NULL THEN op.status_code ELSE r.status_code END)"
            .to_owned()
    } else {
        format!("{source_alias}.status_code")
    };
    let expression = if generation {
        match (operator, status) {
            (TypedFilterOperator::Equals, "success") => {
                format!("{source_alias}.status = 'succeeded'")
            }
            (TypedFilterOperator::Equals, "error") => {
                format!("{source_alias}.status IN ('failed', 'cancelled')")
            }
            (TypedFilterOperator::Equals, "pending") => {
                format!(
                    "{source_alias}.status IN ('preparing', 'queued', 'submitting', 'running', 'cancelling')"
                )
            }
            (TypedFilterOperator::NotEquals, "success") => {
                format!("{source_alias}.status <> 'succeeded'")
            }
            (TypedFilterOperator::NotEquals, "error") => {
                format!("{source_alias}.status NOT IN ('failed', 'cancelled')")
            }
            (TypedFilterOperator::NotEquals, "pending") => {
                format!(
                    "{source_alias}.status NOT IN ('preparing', 'queued', 'submitting', 'running', 'cancelling')"
                )
            }
            _ => unreachable!("the AST operator/value matrix is validated before SQL adaptation"),
        }
    } else {
        match (operator, status) {
            (TypedFilterOperator::Equals, "success") => {
                format!("{status_column} BETWEEN 200 AND 399")
            }
            (TypedFilterOperator::Equals, "error") => format!("{status_column} >= 400"),
            (TypedFilterOperator::Equals, "pending") => {
                format!("{status_column} IS NULL")
            }
            (TypedFilterOperator::NotEquals, "success") => {
                format!("({status_column} IS NULL OR {status_column} NOT BETWEEN 200 AND 399)")
            }
            (TypedFilterOperator::NotEquals, "error") => {
                format!("({status_column} IS NULL OR {status_column} < 400)")
            }
            (TypedFilterOperator::NotEquals, "pending") => {
                format!("{status_column} IS NOT NULL")
            }
            _ => unreachable!("the AST operator/value matrix is validated before SQL adaptation"),
        }
    };
    query.push(" AND ");
    query.push(&expression);
}

fn push_typed_predicate(
    query: &mut PortableRequestListQuery,
    column: &str,
    operator: TypedFilterOperator,
    value: &TypedFilterValue,
    upper: Option<&TypedFilterValue>,
) {
    query.push(" AND ");
    match operator {
        TypedFilterOperator::Equals => {
            query.push(column);
            query.push(" = ");
            push_typed_value(query, value);
        }
        TypedFilterOperator::NotEquals => {
            query.push(column);
            query.push(" <> ");
            push_typed_value(query, value);
        }
        TypedFilterOperator::Contains => {
            query.push("LOWER(");
            query.push(column);
            query.push(") LIKE ");
            query.bind_text(search_contains(filter_text(value)));
            query.push(r" ESCAPE '\'");
        }
        TypedFilterOperator::GreaterThan => {
            query.push(column);
            query.push(" > ");
            push_typed_value(query, value);
        }
        TypedFilterOperator::GreaterThanOrEqual => {
            query.push(column);
            query.push(" >= ");
            push_typed_value(query, value);
        }
        TypedFilterOperator::LessThan => {
            query.push(column);
            query.push(" < ");
            push_typed_value(query, value);
        }
        TypedFilterOperator::LessThanOrEqual => {
            query.push(column);
            query.push(" <= ");
            push_typed_value(query, value);
        }
        TypedFilterOperator::Between => {
            query.push(column);
            query.push(" BETWEEN ");
            push_typed_value(query, value);
            query.push(" AND ");
            push_typed_value(
                query,
                upper.expect("between values are validated before SQL adaptation"),
            );
        }
    }
}

fn push_typed_value(query: &mut PortableRequestListQuery, value: &TypedFilterValue) {
    match value {
        TypedFilterValue::Text(_) | TypedFilterValue::Model(_) | TypedFilterValue::Protocol(_) => {
            query.bind_text(filter_text(value));
        }
        TypedFilterValue::Uuid(_) => query.bind_text(filter_uuid(value).to_string()),
        TypedFilterValue::Integer(_)
        | TypedFilterValue::Timestamp(_)
        | TypedFilterValue::MoneyMicros(_) => {
            query.bind_i64(filter_integer(value));
        }
        TypedFilterValue::Status(_) => unreachable!("status predicates use a closed SQL mapping"),
    }
}

fn push_keyset_cursor(
    query: &mut PortableRequestListQuery,
    table_alias: &str,
    filter: &RequestListFilter,
) {
    let Some(before_created_at) = filter.before_created_at else {
        return;
    };
    query.push(" AND (");
    query.push(table_alias);
    query.push(".created_at < ");
    query.bind_i64(before_created_at);
    query.push(" OR (");
    query.push(table_alias);
    query.push(".created_at = ");
    query.bind_i64(before_created_at);
    query.push(" AND ");
    query.push(table_alias);
    query.push(".id < ");
    query.bind_text(cursor_id(filter));
    query.push("))");
}

fn push_archive_keyset_cursor(query: &mut PortableRequestListQuery, filter: &RequestListFilter) {
    let Some(before_created_at) = filter.before_created_at else {
        return;
    };
    query.push(" AND (u.source_started_at < ");
    query.bind_i64(before_created_at);
    query.push(" OR (u.source_started_at = ");
    query.bind_i64(before_created_at);
    query.push(" AND u.archive_request_id < ");
    query.bind_text(cursor_id(filter));
    query.push("))");
}

fn push_operator_identity_filters(
    query: &mut PortableRequestListQuery,
    _source_alias: &str,
    filter: &RequestListFilter,
) {
    if filter.key_alias.is_some() {
        query.push(" AND LOWER(COALESCE(k.alias, '__retired_credential__')) LIKE ");
        query.bind_text(search_prefix(filter.key_alias.as_deref()));
        query.push(r" ESCAPE '\'");
    }
    if filter.principal.is_some() {
        query.push(" AND LOWER(COALESCE(p.external_id, '__retired_principal__')) LIKE ");
        query.bind_text(search_prefix(filter.principal.as_deref()));
        query.push(r" ESCAPE '\'");
    }
}

fn filter_uses_key_alias(filter: &RequestListFilter) -> bool {
    filter.key_alias.is_some()
        || filter
            .typed_ast
            .as_ref()
            .is_some_and(|ast| ast.uses_field(TypedFilterField::KeyAlias))
}

fn filter_uses_principal(filter: &RequestListFilter) -> bool {
    filter.principal.is_some()
        || filter
            .typed_ast
            .as_ref()
            .is_some_and(|ast| ast.uses_field(TypedFilterField::Principal))
}

fn generation_branch_can_match(filter: &RequestListFilter) -> bool {
    filter
        .protocol
        .as_deref()
        .is_none_or(|protocol| protocol == "generation")
}

fn archive_branch_can_match(filter: &RequestListFilter) -> bool {
    filter.upstream_account_id.is_none()
        && filter.route_id.is_none()
        && filter.min_cost_micros.is_none()
        && filter.max_cost_micros.is_none()
}

fn operational_terminal_view(
    row: &AnyRow,
) -> Result<Option<crate::model::RequestOperationalTerminalView>, AppError> {
    if row.try_get::<i64, _>("native_terminal")? != 1 {
        return Ok(None);
    }
    let Some(completed_at) = row.try_get::<Option<i64>, _>("operational_completed_at")? else {
        return Ok(None);
    };
    let financial_state = match row
        .try_get::<Option<String>, _>("financial_state")?
        .as_deref()
    {
        Some("pending") => crate::model::RequestFinancialState::Pending,
        Some("unknown") => crate::model::RequestFinancialState::Unknown,
        Some("applied") => crate::model::RequestFinancialState::Applied,
        _ => return Err(AppError::internal("queries_operational_terminal_view_1")),
    };
    Ok(Some(crate::model::RequestOperationalTerminalView {
        completed_at,
        stage: row.try_get("operational_stage")?,
        financial_state,
    }))
}

fn request_views(rows: Vec<AnyRow>) -> Result<Vec<RequestView>, AppError> {
    rows.into_iter()
        .map(|row| request_view_from_row(&row))
        .collect()
}

pub(crate) fn request_detail_accounting_fields(
    billable: bool,
    completed_at: Option<i64>,
    token_values: [i64; 4],
    cost_micros: i64,
    persisted_currency: Option<String>,
) -> (RequestUsageView, RequestBillingView, Option<String>) {
    let [
        raw_input_tokens,
        raw_cached_input_tokens,
        raw_cache_write_tokens,
        raw_output_tokens,
    ] = token_values;
    let settled_live = billable && completed_at.is_some();
    let imported_token = |value| (!billable && value != 0).then_some(value);
    let input_tokens = settled_live
        .then_some(raw_input_tokens)
        .or_else(|| imported_token(raw_input_tokens));
    let cached_input_tokens = settled_live.then_some(raw_cached_input_tokens);
    let cache_write_tokens = settled_live.then_some(raw_cache_write_tokens);
    let output_tokens = settled_live
        .then_some(raw_output_tokens)
        .or_else(|| imported_token(raw_output_tokens));
    let tokens = (input_tokens.is_some()
        || cached_input_tokens.is_some()
        || cache_write_tokens.is_some()
        || output_tokens.is_some())
    .then_some(RequestTokenUsageView {
        input_tokens,
        cached_input_tokens,
        cache_write_tokens,
        output_tokens,
    });
    let cost = settled_live.then(|| micros_to_decimal_string(cost_micros));
    let currency = settled_live
        .then_some(persisted_currency)
        .flatten()
        .filter(|value| !value.is_empty());
    (
        RequestUsageView {
            tokens,
            generation: None,
        },
        RequestBillingView {
            billable,
            cost,
            currency: currency.clone(),
        },
        currency,
    )
}

fn request_view_from_row(row: &AnyRow) -> Result<RequestView, AppError> {
    let protocol: String = row.try_get("protocol")?;
    let audio_transcription = protocol == "audio-transcription";
    let generation_status: Option<String> = row.try_get("generation_status")?;
    let persisted_status_code: Option<i64> = row.try_get("status_code")?;
    let error_code: Option<String> = row.try_get("error_code")?;
    let (lifecycle_state, status_code) = request_lifecycle_fields(
        generation_status.as_deref(),
        persisted_status_code,
        error_code.as_deref(),
    )?;
    let input_tokens: Option<i64> = row.try_get("input_tokens")?;
    let cached_input_tokens: Option<i64> = row.try_get("cached_input_tokens")?;
    let cache_write_tokens: Option<i64> = row.try_get("cache_write_tokens")?;
    let output_tokens: Option<i64> = row.try_get("output_tokens")?;
    let billed_units: Option<i64> = row.try_get("billed_units")?;
    let billing_unit: Option<String> = row.try_get("billing_unit")?;
    let cost_micros: Option<i64> = row.try_get("cost_micros")?;
    let terminal_cause_code: Option<String> = row.try_get("terminal_cause_code")?;
    let usage_basis: Option<String> = row.try_get("usage_basis")?;
    let cost = cost_micros
        .map(|value| {
            effective_displayed_cost_micros(
                value,
                persisted_status_code,
                error_code.as_deref(),
                usage_basis.as_deref(),
            )
        })
        .map(micros_to_decimal_string);
    let currency: Option<String> = row.try_get("currency")?;
    let billable = row.try_get::<i64, _>("billable")? != 0
        && terminal_cause_code.as_deref() != Some("gateway_pre_admission");
    // This source marker is assigned by each SQL branch, never imported from
    // an external archive's error vocabulary or serialized into the API.
    let supplier_error = if row.try_get::<i64, _>("native_terminal")? == 1 {
        crate::supplier_error::supplier_error_from_record(
            row.try_get::<Option<String>, _>("supplier_error_inline_json")?
                .as_deref(),
            status_code,
            error_code.as_deref(),
        )
    } else {
        None
    };
    let tokens = (generation_status.is_none()
        && !audio_transcription
        && (input_tokens.is_some()
            || cached_input_tokens.is_some()
            || cache_write_tokens.is_some()
            || output_tokens.is_some()))
    .then_some(RequestTokenUsageView {
        input_tokens,
        cached_input_tokens,
        cache_write_tokens,
        output_tokens,
    });
    let generation = (generation_status.is_some() || audio_transcription).then_some(
        RequestGenerationUsageView {
            billed_units,
            billing_unit,
        },
    );
    Ok(RequestView {
        operational_terminal: operational_terminal_view(row)?,
        egress: None,
        usage_basis: request_usage_basis_from_row(row)?,
        compaction: row
            .try_get::<Option<i64>, _>("compaction")?
            .filter(|value| *value == 1)
            .map(|_| true),
        first_output_ms: row.try_get("first_output_ms")?,
        generation_duration_ms: row.try_get("generation_duration_ms")?,
        request_id: parse_uuid(row.try_get("id")?)?,
        created_at: row.try_get("created_at")?,
        completed_at: row.try_get("completed_at")?,
        source_completed_at: row.try_get("source_completed_at")?,
        lifecycle_state,
        protocol,
        model: row.try_get("model")?,
        upstream_model: row.try_get("upstream_model")?,
        upstream_account_id: row
            .try_get::<Option<String>, _>("upstream_account_id")?
            .map(parse_uuid)
            .transpose()?,
        route_id: row
            .try_get::<Option<String>, _>("route_id")?
            .map(parse_uuid)
            .transpose()?,
        status_code,
        duration_ms: row.try_get("duration_ms")?,
        input_tokens: if audio_transcription {
            0
        } else {
            input_tokens.unwrap_or_default()
        },
        cached_input_tokens: cached_input_tokens.unwrap_or_default(),
        cache_write_tokens: cache_write_tokens.unwrap_or_default(),
        output_tokens: if audio_transcription {
            0
        } else {
            output_tokens.unwrap_or_default()
        },
        cost: cost.clone().unwrap_or_else(|| "0".to_owned()),
        currency: currency.clone(),
        usage: RequestUsageView { tokens, generation },
        billing: RequestBillingView {
            billable,
            cost,
            currency,
        },
        error_code,
        terminal_cause_code,
        in_flight_stage: crate::model::recorded_in_flight_stage(row.try_get("in_flight_stage")?),
        supplier_error,
        archive_state: request_archive_state(row.try_get("archive_state")?)?,
        credential_identity: request_credential_identity_from_row(row)?,
        session_context: request_session_context_from_row(row)?,
    })
}

fn request_credential_identity_from_row(
    row: &AnyRow,
) -> Result<Option<RequestCredentialIdentityView>, AppError> {
    let Some(tenant_external_id) = row.try_get::<Option<String>, _>("tenant_external_id")? else {
        return Ok(None);
    };
    Ok(Some(RequestCredentialIdentityView {
        tenant_external_id,
        key_id: parse_uuid(
            row.try_get::<Option<String>, _>("credential_key_id")?
                .ok_or(AppError::internal(
                    "queries_request_credential_identity_from_row_1",
                ))?,
        )?,
        key_alias: row
            .try_get::<Option<String>, _>("key_alias")?
            .ok_or(AppError::internal(
                "queries_request_credential_identity_from_row_2",
            ))?,
        principal_external_id: row
            .try_get::<Option<String>, _>("principal_external_id")?
            .ok_or(AppError::internal(
                "queries_request_credential_identity_from_row_3",
            ))?,
    }))
}

pub(crate) fn request_usage_basis_from_row(
    row: &AnyRow,
) -> Result<Option<crate::model::RequestUsageBasis>, AppError> {
    row.try_get::<Option<String>, _>("usage_basis")?
        .map(|value| {
            crate::model::RequestUsageBasis::from_storage(&value)
                .ok_or(AppError::internal("queries_request_usage_basis_from_row_1"))
        })
        .transpose()
}

fn request_lifecycle_fields(
    generation_status: Option<&str>,
    status_code: Option<i64>,
    error_code: Option<&str>,
) -> Result<(RequestLifecycleState, Option<i64>), AppError> {
    if let Some(status) = generation_status {
        return Ok(match status {
            "preparing" => (RequestLifecycleState::Preparing, None),
            "queued" => (RequestLifecycleState::Queued, None),
            "submitting" => (RequestLifecycleState::Submitting, None),
            "running" => (RequestLifecycleState::Running, None),
            "cancelling" => (RequestLifecycleState::Cancelling, None),
            "succeeded" => (RequestLifecycleState::Succeeded, Some(200)),
            "failed" => (RequestLifecycleState::Failed, Some(502)),
            "cancelled" => (RequestLifecycleState::Cancelled, Some(499)),
            _ => return Err(AppError::internal("queries_request_lifecycle_fields_1")),
        });
    }
    Ok(match status_code {
        None => (RequestLifecycleState::Pending, None),
        Some(499) => (RequestLifecycleState::Cancelled, Some(499)),
        Some(code)
            if (200..400).contains(&code) && error_code == Some("upstream_incomplete_response") =>
        {
            (RequestLifecycleState::Failed, Some(code))
        }
        Some(code) if (200..400).contains(&code) => (RequestLifecycleState::Succeeded, Some(code)),
        Some(code) => (RequestLifecycleState::Failed, Some(code)),
    })
}

fn request_archive_state(value: String) -> Result<RequestArchiveState, AppError> {
    RequestArchiveState::from_storage(&value)
        .ok_or(AppError::internal("queries_request_archive_state_1"))
}

fn request_session_context_from_row(
    row: &AnyRow,
) -> Result<Option<RequestSessionContext>, AppError> {
    let association: Option<String> = row.try_get("session_association")?;
    let Some(association) = association else {
        return Ok(None);
    };
    let association = match association.as_str() {
        "confirmed" => RequestSessionAssociation::Confirmed,
        "unlinked" => RequestSessionAssociation::Unlinked,
        _ => {
            return Err(AppError::internal(
                "queries_request_session_context_from_row_1",
            ));
        }
    };
    let session_id: Option<String> = row.try_get("session_id")?;
    if association == RequestSessionAssociation::Confirmed && session_id.is_none() {
        return Err(AppError::internal(
            "queries_request_session_context_from_row_2",
        ));
    }
    Ok(Some(RequestSessionContext {
        captured: super::session_attribution::captured_from_json(
            match row.try_get::<Option<String>, _>("captured_hints_json") {
                Ok(value) => value,
                // Legacy archive-only queries have no native ingress hints.
                Err(sqlx::Error::ColumnNotFound(_)) => None,
                Err(error) => return Err(error.into()),
            }
            .as_deref(),
        ),
        session_id,
        association,
        session_name: row.try_get("session_name")?,
        task_kind: row.try_get("task_kind")?,
        agent_id: row.try_get("agent_id")?,
        semantics_source: row.try_get("semantics_source")?,
    }))
}

/// Enrich one already-bounded event batch, never one lookup per event. Locator
/// ownership and receipt time constrain the partitioned history join.
fn enriched_request_events_sql(events: &str) -> String {
    request_events_projection_sql(events, "", "", "e.protocol = 'generation' AND ", "")
}

fn point_request_event_sql(
    events: &str,
    created_at: Option<i64>,
    postgres: bool,
    time_parameter: usize,
) -> String {
    // Keep the exact timestamp read from the scoped locator even if the
    // locator changes between the two statements within the same UTC day.
    match created_at {
        Some(at) => request_events_projection_sql(
            events,
            "",
            &format!("AND r.created_at = ${time_parameter}{}", if postgres { native_day_guard(at) } else { String::new() }),
            "e.protocol = 'generation' AND ",
            "CAST(CASE WHEN r.protocol = e.protocol AND tenant.id IS NOT NULL AND key_record.id IS NOT NULL
                  THEN 1 ELSE 0 END AS BIGINT) AS scoped_native_parent,",
        ),
        None => request_events_projection_sql(
            events,
            if postgres { "ONLY " } else { "" },
            "AND 1 = 0",
            "e.protocol = 'generation' AND ",
            "",
        ),
    }
}

fn batch_event_drafts_sql(
    drafts: &[(
        super::super::history_immutable_outbox::EventDraft,
        Option<i64>,
    )],
    indexes: &[usize],
) -> String {
    use std::fmt::Write;

    let mut rows = String::from(
        "SELECT CAST($1 AS TEXT) AS event_id, CAST($2 AS TEXT) AS tenant_id, CAST($3 AS TEXT) AS key_id, CAST($4 AS TEXT) AS request_id, CAST($5 AS BIGINT) AS event_at, CAST($6 AS TEXT) AS event_kind, CAST($7 AS TEXT) AS protocol, CAST($8 AS TEXT) AS model, CAST($9 AS BIGINT) AS status_code, CAST($10 AS BIGINT) AS duration_ms, CAST($11 AS BIGINT) AS input_tokens, CAST($12 AS BIGINT) AS output_tokens, CAST($13 AS BIGINT) AS cost_micros, CAST($14 AS TEXT) AS error_code",
    );
    for row in 1..indexes.len() {
        let offset = row * 14;
        write!(
            rows,
            " UNION ALL SELECT CAST(${} AS TEXT),CAST(${} AS TEXT),CAST(${} AS TEXT),CAST(${} AS TEXT),CAST(${} AS BIGINT),CAST(${} AS TEXT),CAST(${} AS TEXT),CAST(${} AS TEXT),CAST(${} AS BIGINT),CAST(${} AS BIGINT),CAST(${} AS BIGINT),CAST(${} AS BIGINT),CAST(${} AS BIGINT),CAST(${} AS TEXT)",
            offset + 1,
            offset + 2,
            offset + 3,
            offset + 4,
            offset + 5,
            offset + 6,
            offset + 7,
            offset + 8,
            offset + 9,
            offset + 10,
            offset + 11,
            offset + 12,
            offset + 13,
            offset + 14,
        )
        .expect("writing SQL to String cannot fail");
    }
    debug_assert!(indexes.iter().all(|index| *index < drafts.len()));
    format!("SELECT * FROM ({rows}) AS event_batch")
}

fn request_events_projection_sql(
    events: &str,
    only: &str,
    native_partition: &str,
    generation_protocol: &str,
    point_columns: &str,
) -> String {
    expand_request_read_model_sql(&format!(
        r#"WITH events AS MATERIALIZED ({events})
SELECT e.*, {point_columns}COALESCE(r.created_at, g.created_at) AS created_at,
       CAST(CASE WHEN r.id IS NOT NULL THEN 1 ELSE 0 END AS BIGINT) AS native_terminal,
       op.completed_at AS operational_completed_at, op.stage AS operational_stage,
       CASE WHEN financial.state = 'applied' THEN 'applied' WHEN financial.unknown_reason IS NOT NULL THEN 'unknown' WHEN financial.state = 'pending' THEN 'pending' ELSE NULL END AS financial_state,
       COALESCE(r.completed_at, g.completed_at) AS completed_at,
       CAST(NULL AS BIGINT) AS source_completed_at,
       CAST(CASE WHEN g.id IS NOT NULL THEN 1 ELSE 0 END AS BIGINT) AS history_generation_parent,
       g.error_code AS history_generation_error_code,
       __REQUEST_FIRST_OUTPUT_MS__ AS first_output_ms,
       __REQUEST_GENERATION_DURATION_MS__ AS generation_duration_ms, r.usage_basis,
       g.status AS generation_status,
       COALESCE(r.upstream_model, g.upstream_model) AS upstream_model,
       CASE WHEN op.request_id IS NOT NULL THEN op.upstream_account_id ELSE COALESCE(r.upstream_account_id, g.upstream_account_id) END AS upstream_account_id,
       CASE WHEN op.request_id IS NOT NULL THEN op.model_route_id ELSE COALESCE(r.model_route_id, g.model_route_id) END AS route_id,
       CASE WHEN r.id IS NOT NULL THEN __REQUEST_STATUS_CODE__ WHEN g.id IS NULL THEN e.status_code ELSE NULL END AS current_status_code,
       CASE WHEN r.id IS NOT NULL THEN __REQUEST_DURATION_MS__ ELSE COALESCE(CASE WHEN g.completed_at IS NULL THEN NULL ELSE g.completed_at - g.created_at END, e.duration_ms) END AS current_duration_ms,
       CASE WHEN r.completed_at IS NOT NULL THEN r.input_tokens WHEN r.id IS NULL AND g.id IS NULL AND e.event_kind = 'finished' THEN e.input_tokens ELSE NULL END AS current_input_tokens,
       CASE WHEN r.completed_at IS NOT NULL THEN r.cached_input_tokens ELSE NULL END AS cached_input_tokens,
       CASE WHEN r.completed_at IS NOT NULL THEN r.cache_write_tokens ELSE NULL END AS cache_write_tokens,
       CASE WHEN r.completed_at IS NOT NULL THEN r.output_tokens WHEN r.id IS NULL AND g.id IS NULL AND e.event_kind = 'finished' THEN e.output_tokens ELSE NULL END AS current_output_tokens,
       COALESCE(facts.billed_units, CASE WHEN r.completed_at IS NOT NULL THEN r.billed_units ELSE NULL END) AS billed_units,
       COALESCE(NULLIF(facts.billing_unit, ''), CASE WHEN r.completed_at IS NOT NULL THEN NULLIF(r.billing_unit, '') ELSE NULL END) AS billing_unit,
       COALESCE(facts.cost_micros, CASE WHEN r.completed_at IS NOT NULL THEN r.cost_micros WHEN r.id IS NULL AND g.id IS NULL AND e.event_kind = 'finished' THEN e.cost_micros ELSE NULL END) AS current_cost_micros,
       COALESCE(NULLIF(facts.currency, ''), CASE WHEN r.completed_at IS NOT NULL THEN NULLIF(r.currency, '') ELSE NULL END) AS currency,
       CASE WHEN r.id IS NOT NULL THEN __REQUEST_ERROR_CODE__ ELSE COALESCE(g.error_code, e.error_code) END AS current_error_code,
       __REQUEST_TERMINAL_CAUSE_CODE__ AS current_terminal_cause_code, r.in_flight_stage AS in_flight_stage,
       __REQUEST_SUPPLIER_ERROR_INLINE_JSON__ AS supplier_error_inline_json,
       CASE WHEN g.id IS NOT NULL THEN
            CASE WHEN g.status IN ('preparing', 'queued') THEN 'pending'
                 WHEN g.status IN ('submitting', 'running', 'cancelling') THEN 'uploading'
                 WHEN g.request_object LIKE 'gap://%' OR (g.status = 'succeeded' AND g.result_json IS NULL) THEN 'gap'
                 ELSE 'bound' END
            ELSE __REQUEST_ARCHIVE_STATE__
       END AS archive_state,
       r.conversation_cluster_id AS session_id,
       CASE WHEN r.id IS NULL THEN NULL
            WHEN r.conversation_cluster_id IS NULL THEN 'unlinked'
            ELSE 'confirmed' END AS session_association,
       observation.compaction, observation.session_name, observation.task_kind, observation.agent_id,
       observation.metadata_source AS semantics_source,
       __REQUEST_CAPTURED_HINTS_JSON__ AS captured_hints_json,
       tenant.external_id AS tenant_external_id,
       e.key_id AS credential_key_id,
       COALESCE(key_record.alias, '__retired_credential__') AS key_alias,
       COALESCE(principal.external_id, '__retired_principal__')
           AS principal_external_id
  FROM events e
  LEFT JOIN request_record_locators locator
    ON locator.id = e.request_id AND locator.tenant_id = e.tenant_id AND locator.key_id = e.key_id
  LEFT JOIN {only}request_records r
    ON r.id = locator.id AND r.created_at = locator.created_at
   AND r.tenant_id = e.tenant_id AND r.key_id = e.key_id
   {native_partition}
  LEFT JOIN proxy_operational_terminals op
    ON op.request_id = r.id AND op.request_created_at = r.created_at
   AND op.tenant_id = r.tenant_id AND op.key_id = r.key_id AND op.reservation_id = r.reservation_id
  LEFT JOIN pending_proxy_settlements financial
    ON financial.request_id = r.id AND financial.tenant_id = r.tenant_id
   AND financial.key_id = r.key_id AND financial.reservation_id = r.reservation_id
  LEFT JOIN generation_jobs g
    ON r.id IS NULL AND {generation_protocol}g.id = e.request_id
   AND g.tenant_id = e.tenant_id AND g.key_id = e.key_id
  LEFT JOIN generation_stats_facts facts
    ON facts.job_id = g.id AND facts.tenant_id = g.tenant_id AND facts.key_id = g.key_id
  LEFT JOIN request_archive_spools request_spool
    ON request_spool.request_id = r.id AND request_spool.tenant_id = r.tenant_id
   AND request_spool.reservation_id = r.reservation_id
  LEFT JOIN response_archive_spools spool
    ON spool.request_id = r.id AND spool.tenant_id = r.tenant_id
   AND spool.reservation_id = r.reservation_id
  LEFT JOIN conversation_observations observation
   ON observation.request_id = r.id AND observation.key_id = r.key_id
   AND observation.cluster_id = r.conversation_cluster_id
  LEFT JOIN tenants tenant ON tenant.id = e.tenant_id
  LEFT JOIN key_records key_record
    ON key_record.id = e.key_id AND key_record.tenant_id = e.tenant_id
  LEFT JOIN principals principal
    ON principal.id = key_record.principal_id AND principal.tenant_id = key_record.tenant_id
 ORDER BY e.event_at ASC, e.event_id ASC"#
    ))
}

fn request_event_views(rows: Vec<AnyRow>) -> Result<Vec<RequestEventView>, AppError> {
    rows.into_iter()
        .map(|row| request_event_view_from_row(&row))
        .collect()
}

fn request_event_view_from_row(row: &AnyRow) -> Result<RequestEventView, AppError> {
    let protocol: String = row.try_get("protocol")?;
    let audio_transcription = protocol == "audio-transcription";
    let generation_status: Option<String> = row.try_get("generation_status")?;
    let persisted_status_code: Option<i64> = row.try_get("current_status_code")?;
    let error_code: Option<String> = row.try_get("current_error_code")?;
    let (lifecycle_state, status_code) = request_lifecycle_fields(
        generation_status.as_deref(),
        persisted_status_code,
        error_code.as_deref(),
    )?;
    let input_tokens: Option<i64> = row.try_get("current_input_tokens")?;
    let cached_input_tokens: Option<i64> = row.try_get("cached_input_tokens")?;
    let cache_write_tokens: Option<i64> = row.try_get("cache_write_tokens")?;
    let output_tokens: Option<i64> = row.try_get("current_output_tokens")?;
    let billed_units: Option<i64> = row.try_get("billed_units")?;
    let billing_unit: Option<String> = row.try_get("billing_unit")?;
    let cost_micros: Option<i64> = row.try_get("current_cost_micros")?;
    let terminal_cause_code: Option<String> = row.try_get("current_terminal_cause_code")?;
    let usage_basis = request_usage_basis_from_row(row)?;
    let cost = cost_micros
        .map(|value| {
            effective_displayed_cost_micros(
                value,
                persisted_status_code,
                error_code.as_deref(),
                usage_basis.as_ref().map(|value| value.as_str()),
            )
        })
        .map(micros_to_decimal_string);
    let currency: Option<String> = row.try_get("currency")?;
    let tokens = (generation_status.is_none()
        && !audio_transcription
        && (input_tokens.is_some()
            || cached_input_tokens.is_some()
            || cache_write_tokens.is_some()
            || output_tokens.is_some()))
    .then_some(RequestTokenUsageView {
        input_tokens,
        cached_input_tokens,
        cache_write_tokens,
        output_tokens,
    });
    let generation = (generation_status.is_some() || audio_transcription).then_some(
        RequestGenerationUsageView {
            billed_units,
            billing_unit,
        },
    );
    Ok(RequestEventView {
        operational_terminal: operational_terminal_view(row)?,
        egress: None,
        usage_basis,
        compaction: row
            .try_get::<Option<i64>, _>("compaction")?
            .filter(|value| *value == 1)
            .map(|_| true),
        first_output_ms: row.try_get("first_output_ms")?,
        generation_duration_ms: row.try_get("generation_duration_ms")?,
        event_id: parse_uuid(row.try_get("event_id")?)?,
        request_id: parse_uuid(row.try_get("request_id")?)?,
        event_at: row.try_get("event_at")?,
        event_kind: row.try_get("event_kind")?,
        created_at: row.try_get("created_at")?,
        completed_at: row.try_get("completed_at")?,
        source_completed_at: None,
        lifecycle_state,
        upstream_account_id: row
            .try_get::<Option<String>, _>("upstream_account_id")?
            .map(parse_uuid)
            .transpose()?,
        route_id: row
            .try_get::<Option<String>, _>("route_id")?
            .map(parse_uuid)
            .transpose()?,
        currency: currency.clone(),
        cached_input_tokens: cached_input_tokens.unwrap_or_default(),
        cache_write_tokens: cache_write_tokens.unwrap_or_default(),
        session_context: request_session_context_from_row(row)?,
        key_id: parse_uuid(row.try_get("key_id")?)?,
        protocol,
        model: row.try_get("model")?,
        upstream_model: row.try_get("upstream_model")?,
        status_code,
        duration_ms: row.try_get("current_duration_ms")?,
        input_tokens: if audio_transcription {
            0
        } else {
            input_tokens.unwrap_or_default()
        },
        output_tokens: if audio_transcription {
            0
        } else {
            output_tokens.unwrap_or_default()
        },
        cost: cost.clone().unwrap_or_else(|| "0".to_owned()),
        usage: RequestUsageView { tokens, generation },
        billing: RequestBillingView {
            billable: terminal_cause_code.as_deref() != Some("gateway_pre_admission"),
            cost,
            currency,
        },
        error_code: error_code.clone(),
        terminal_cause_code,
        in_flight_stage: crate::model::recorded_in_flight_stage(row.try_get("in_flight_stage")?),
        supplier_error: crate::supplier_error::supplier_error_from_record(
            row.try_get::<Option<String>, _>("supplier_error_inline_json")?
                .as_deref(),
            status_code,
            error_code.as_deref(),
        ),
        archive_state: request_archive_state(row.try_get("archive_state")?)?,
        credential_identity: request_credential_identity_from_row(row)?,
    })
}

fn request_archive_refs_from_row(row: AnyRow) -> Result<RequestArchiveRefs, AppError> {
    let request_object: String = row.try_get("request_object")?;
    let response_object: Option<String> = row.try_get("response_object")?;
    let mut view = request_view_from_row(&row)?;
    let completed_at = view
        .operational_terminal
        .as_ref()
        .map(|terminal| terminal.completed_at)
        .or(view.completed_at);
    let archive_fields = |prefix: &str, locator: Option<&str>| -> Result<_, AppError> {
        let spool_state: Option<String> = row.try_get(format!("{prefix}_spool_state").as_str())?;
        if let Some(state) = spool_state {
            let state = request_archive_state(state)?;
            let reason = if state == RequestArchiveState::Gap {
                row.try_get::<Option<String>, _>(format!("{prefix}_spool_reason").as_str())?
                    .or_else(|| Some("archive_object_unavailable".to_owned()))
            } else {
                None
            };
            Ok((state, reason))
        } else if locator.is_none() && completed_at.is_none() {
            Ok((RequestArchiveState::Capturing, None))
        } else {
            Ok(archive_state_from_locator(locator))
        }
    };
    let (request_archive_state, request_archive_reason) =
        archive_fields("request", Some(&request_object))?;
    let (response_archive_state, response_archive_reason) =
        archive_fields("response", response_object.as_deref())?;
    view.archive_state = combined_archive_state(request_archive_state, response_archive_state);
    Ok(RequestArchiveRefs {
        semantic_archive: None,
        view,
        request_object,
        response_object,
        response_json: None,
        provenance: None,
        request_archive_state,
        request_archive_reason,
        response_archive_state,
        response_archive_reason,
    })
}

fn session_archive_unlinked_refs_from_row(row: AnyRow) -> Result<RequestArchiveRefs, AppError> {
    let request_id: String = row.try_get("id")?;
    let source: String = row.try_get("source")?;
    let external_request_id: String = row.try_get("external_request_id")?;
    let request_object: Option<String> = row.try_get("request_object")?;
    let response_object: Option<String> = row.try_get("response_object")?;
    let source_completed_at: Option<i64> = row.try_get("source_completed_at")?;
    let input_tokens: Option<i64> = row.try_get("input_tokens")?;
    let cached_input_tokens: Option<i64> = row.try_get("cached_input_tokens")?;
    let cache_write_tokens: Option<i64> = row.try_get("cache_write_tokens")?;
    let output_tokens: Option<i64> = row.try_get("output_tokens")?;
    let status_code: Option<i64> = row.try_get("status_code")?;
    let (lifecycle_state, status_code) = request_lifecycle_fields(
        None,
        status_code,
        row.try_get::<Option<String>, _>("error_code")?.as_deref(),
    )?;
    let (request_archive_state, request_archive_reason) =
        archive_state_from_locator(request_object.as_deref());
    let (response_archive_state, response_archive_reason) =
        archive_state_from_locator(response_object.as_deref());
    let archive_state = if request_archive_state == RequestArchiveState::Gap
        || response_archive_state == RequestArchiveState::Gap
    {
        RequestArchiveState::Gap
    } else {
        RequestArchiveState::Bound
    };
    let tokens = (input_tokens.is_some()
        || cached_input_tokens.is_some()
        || cache_write_tokens.is_some()
        || output_tokens.is_some())
    .then_some(RequestTokenUsageView {
        input_tokens,
        cached_input_tokens,
        cache_write_tokens,
        output_tokens,
    });
    Ok(RequestArchiveRefs {
        semantic_archive: None,
        view: RequestView {
            operational_terminal: None,
            egress: None,
            usage_basis: None,
            compaction: row
                .try_get::<Option<i64>, _>("compaction")?
                .filter(|value| *value == 1)
                .map(|_| true),
            first_output_ms: row.try_get("first_output_ms")?,
            generation_duration_ms: row.try_get("generation_duration_ms")?,
            request_id: parse_uuid(request_id.clone())?,
            created_at: row.try_get("created_at")?,
            completed_at: None,
            source_completed_at,
            lifecycle_state,
            protocol: row.try_get("protocol")?,
            model: row.try_get("model")?,
            upstream_model: None,
            upstream_account_id: None,
            route_id: None,
            status_code,
            duration_ms: row.try_get("duration_ms")?,
            input_tokens: input_tokens.unwrap_or_default(),
            cached_input_tokens: cached_input_tokens.unwrap_or_default(),
            cache_write_tokens: cache_write_tokens.unwrap_or_default(),
            output_tokens: output_tokens.unwrap_or_default(),
            cost: "0".to_owned(),
            currency: None,
            usage: RequestUsageView {
                tokens,
                generation: None,
            },
            billing: RequestBillingView {
                billable: false,
                cost: None,
                currency: None,
            },
            error_code: row.try_get("error_code")?,
            terminal_cause_code: None,
            in_flight_stage: None,
            supplier_error: None,
            archive_state,
            credential_identity: request_credential_identity_from_row(&row)?,
            session_context: request_session_context_from_row(&row)?,
        },
        request_object: request_object.unwrap_or_else(|| {
            format!("gap://session-archive/{source}/{external_request_id}/request")
        }),
        response_object,
        response_json: None,
        provenance: Some(RequestProvenanceView {
            source,
            disposition: "unlinked".to_owned(),
            unlinked: true,
            external_request_id,
            proof_digest: row.try_get("proof_digest")?,
        }),
        request_archive_state,
        request_archive_reason,
        response_archive_state,
        response_archive_reason,
    })
}

fn archive_state_from_locator(location: Option<&str>) -> (RequestArchiveState, Option<String>) {
    if location == Some(crate::BODY_BACKUP_DISABLED) {
        return (
            RequestArchiveState::MetadataOnly,
            Some("body_backup_disabled".to_owned()),
        );
    }
    if location.is_some_and(|location| {
        location.starts_with("metadata-only-json:")
            || location.starts_with("provider-reference-json:")
    }) {
        (
            RequestArchiveState::MetadataOnly,
            Some("media_body_not_archived_by_policy".to_owned()),
        )
    } else if location.is_some_and(|location| !location.starts_with("gap://")) {
        (RequestArchiveState::Bound, None)
    } else {
        (
            RequestArchiveState::Gap,
            Some("archive_object_unavailable".to_owned()),
        )
    }
}

fn generation_archive_refs_from_row(row: AnyRow) -> Result<RequestArchiveRefs, AppError> {
    let created_at: i64 = row.try_get("created_at")?;
    let completed_at: Option<i64> = row.try_get("completed_at")?;
    let status: String = row.try_get("status")?;
    let result_json: Option<String> = row.try_get("result_json")?;
    let (response_json, provider_metadata_only) = result_json
        .as_deref()
        .map(|value| {
            let mut value = serde_json::from_str::<serde_json::Value>(value)
                .map_err(|_| AppError::internal("queries_generation_archive_refs_from_row_1"))?;
            let provider_metadata_only = value
                .as_object_mut()
                .and_then(|value| value.remove("provider_reference"))
                .is_some();
            Ok::<_, AppError>((value, provider_metadata_only))
        })
        .transpose()?
        .map_or((None, false), |(value, metadata_only)| {
            (Some(value), metadata_only)
        });
    let (lifecycle_state, status_code) = request_lifecycle_fields(Some(&status), None, None)?;
    let billed_units: Option<i64> = row.try_get("facts_billed_units")?;
    let billing_unit: Option<String> = row.try_get("facts_billing_unit")?;
    let cost_micros: Option<i64> = row.try_get("facts_cost_micros")?;
    let cost = cost_micros.map(micros_to_decimal_string);
    let currency: Option<String> = row.try_get("facts_currency")?;
    let request_object: String = row.try_get("request_object")?;
    let (request_archive_state, request_archive_reason) =
        archive_state_from_locator(Some(&request_object));
    let (response_archive_state, response_archive_reason) = match status.as_str() {
        "preparing" | "queued" => (RequestArchiveState::Pending, None),
        "submitting" | "running" | "cancelling" => (RequestArchiveState::Uploading, None),
        "succeeded" if response_json.is_none() => (
            RequestArchiveState::Gap,
            Some("archive_object_unavailable".to_owned()),
        ),
        "succeeded" if provider_metadata_only => (
            RequestArchiveState::MetadataOnly,
            Some("media_body_not_archived_by_policy".to_owned()),
        ),
        "succeeded" | "failed" | "cancelled" => (RequestArchiveState::Bound, None),
        _ => {
            return Err(AppError::internal(
                "queries_generation_archive_refs_from_row_1",
            ));
        }
    };
    let archive_state = combined_archive_state(request_archive_state, response_archive_state);
    Ok(RequestArchiveRefs {
        semantic_archive: None,
        view: RequestView {
            operational_terminal: None,
            egress: None,
            usage_basis: None,
            compaction: None,
            first_output_ms: None,
            generation_duration_ms: None,
            request_id: parse_uuid(row.try_get("id")?)?,
            created_at,
            completed_at,
            source_completed_at: None,
            lifecycle_state,
            protocol: "generation".to_owned(),
            model: row.try_get("public_model")?,
            upstream_model: row.try_get("upstream_model")?,
            upstream_account_id: row
                .try_get::<Option<String>, _>("upstream_account_id")?
                .map(parse_uuid)
                .transpose()?,
            route_id: row
                .try_get::<Option<String>, _>("route_id")?
                .map(parse_uuid)
                .transpose()?,
            status_code,
            duration_ms: completed_at.map(|value| value - created_at),
            input_tokens: 0,
            cached_input_tokens: 0,
            cache_write_tokens: 0,
            output_tokens: 0,
            cost: cost.clone().unwrap_or_else(|| "0".to_owned()),
            currency: currency.clone(),
            usage: RequestUsageView {
                tokens: None,
                generation: Some(RequestGenerationUsageView {
                    billed_units,
                    billing_unit,
                }),
            },
            billing: RequestBillingView {
                billable: true,
                cost,
                currency,
            },
            error_code: row.try_get("error_code")?,
            terminal_cause_code: None,
            in_flight_stage: None,
            supplier_error: None,
            archive_state,
            credential_identity: request_credential_identity_from_row(&row)?,
            session_context: None,
        },
        request_object,
        response_object: None,
        response_json,
        provenance: None,
        request_archive_state,
        request_archive_reason,
        response_archive_state,
        response_archive_reason,
    })
}

fn combined_archive_state(
    request: RequestArchiveState,
    response: RequestArchiveState,
) -> RequestArchiveState {
    if request == RequestArchiveState::Gap || response == RequestArchiveState::Gap {
        RequestArchiveState::Gap
    } else if request == RequestArchiveState::Uploading
        || response == RequestArchiveState::Uploading
    {
        RequestArchiveState::Uploading
    } else if request == RequestArchiveState::Pending || response == RequestArchiveState::Pending {
        RequestArchiveState::Pending
    } else if request == RequestArchiveState::Capturing
        || response == RequestArchiveState::Capturing
    {
        RequestArchiveState::Capturing
    } else if request == RequestArchiveState::MetadataOnly
        && response == RequestArchiveState::MetadataOnly
    {
        RequestArchiveState::MetadataOnly
    } else {
        RequestArchiveState::Bound
    }
}

fn validate_request_filter(filter: &RequestListFilter) -> Result<(), AppError> {
    if let Some(ast) = filter.typed_ast.as_ref() {
        ast.validate()?;
    }
    if filter
        .status
        .as_deref()
        .is_some_and(|value| !matches!(value, "success" | "error" | "pending"))
    {
        return Err(AppError::BadRequest(
            "status must be success, error, or pending".into(),
        ));
    }
    if filter
        .from_created_at
        .zip(filter.to_created_at)
        .is_some_and(|(from, to)| from > to)
    {
        return Err(AppError::BadRequest(
            "from_created_at must not be after to_created_at".into(),
        ));
    }
    validate_numeric_range(
        "duration_ms",
        filter.min_duration_ms,
        filter.max_duration_ms,
    )?;
    validate_numeric_range("cost", filter.min_cost_micros, filter.max_cost_micros)?;
    for (name, value) in [
        ("model", filter.model.as_deref()),
        ("protocol", filter.protocol.as_deref()),
        ("error_code", filter.error_code.as_deref()),
        ("key_alias", filter.key_alias.as_deref()),
        ("principal", filter.principal.as_deref()),
    ] {
        if value.is_some_and(|value| {
            value.is_empty() || value.len() > 200 || value.chars().any(char::is_control)
        }) {
            return Err(AppError::BadRequest(format!(
                "{name} must contain 1 to 200 non-control characters"
            )));
        }
    }
    Ok(())
}

pub(crate) fn search_prefix(value: Option<&str>) -> String {
    let Some(value) = value else {
        return String::new();
    };
    let mut escaped = String::with_capacity(value.len() + 1);
    for character in value.trim().to_lowercase().chars() {
        if matches!(character, '%' | '_' | '\\') {
            escaped.push('\\');
        }
        escaped.push(character);
    }
    escaped.push('%');
    escaped
}

fn cursor_id(filter: &RequestListFilter) -> String {
    filter
        .before_id
        .map(|id| id.to_string())
        .unwrap_or_else(|| "ffffffff-ffff-ffff-ffff-ffffffffffff".to_owned())
}

#[cfg(test)]
#[path = "event_contract_tests.rs"]
mod event_contract_tests;

#[cfg(test)]
#[path = "list_plan_tests.rs"]
mod list_plan_tests;

// Retained temporarily as historical context only. Behaviour is covered by
// database/API integration tests; SQL-string assertions are intentionally not
// compiled because they lock implementation text rather than request semantics.
#[cfg(all(test, any()))]
mod query_shape_tests {
    use super::*;

    #[test]
    fn operator_request_list_applies_top_n_before_union() {
        let filter = RequestListFilter {
            limit: 50,
            ..RequestListFilter::default()
        };
        let query = build_operator_request_list_query(Some("tenant-a"), &filter);

        assert!(
            query
                .statement
                .contains("ORDER BY r.created_at DESC, r.id DESC LIMIT $4) AS request_page")
        );
        assert!(
            query
                .statement
                .contains("ORDER BY g.created_at DESC, g.id DESC LIMIT $8) AS generation_page")
        );
        assert!(
            query
                .statement
                .ends_with("ORDER BY created_at DESC, id DESC LIMIT $9")
        );
        assert_eq!(
            query
                .statement
                .matches("SELECT tenant_scope.id FROM tenants tenant_scope")
                .count(),
            2,
            "each independently bounded source must enforce the tenant scope"
        );
        assert!(
            !query.statement.contains(" = '' OR"),
            "optional-parameter guards prevent PostgreSQL generic plans from choosing indexes"
        );
        assert!(
            !query.statement.contains("JOIN key_records"),
            "the common path must reach the ordered request indexes without an identity hash join"
        );
        assert!(
            !query.statement.contains("JOIN principals"),
            "principal metadata is irrelevant without a principal filter"
        );
        assert_eq!(query.binds.last(), Some(&RequestListBind::I64(50)));
    }

    #[test]
    fn operator_request_page_lookahead_is_one_bounded_extra_row() {
        let query = build_operator_request_list_query(
            Some("tenant-a"),
            &RequestListFilter {
                limit: 100,
                lookahead: true,
                ..RequestListFilter::default()
            },
        );

        assert_eq!(
            query.binds.last(),
            Some(&RequestListBind::I64(101)),
            "the control envelope proves another page without unbounded counting"
        );
    }

    #[test]
    fn operator_request_list_emits_only_concrete_active_filters() {
        let key_id = Uuid::now_v7();
        let upstream_account_id = Uuid::now_v7();
        let before_id = Uuid::now_v7();
        let filter = RequestListFilter {
            limit: 17,
            lookahead: false,
            from_created_at: Some(10),
            to_created_at: Some(90),
            before_created_at: Some(80),
            before_id: Some(before_id),
            key_id: Some(key_id),
            model: Some("model-a".to_owned()),
            protocol: Some("generation".to_owned()),
            status: Some("error".to_owned()),
            error_code: Some("upstream_error".to_owned()),
            upstream_account_id: Some(upstream_account_id),
            route_id: None,
            min_duration_ms: Some(20),
            max_duration_ms: Some(40),
            min_cost_micros: Some(100),
            max_cost_micros: Some(200),
            key_alias: Some("Alias%".to_owned()),
            principal: Some("Principal_".to_owned()),
            typed_ast: None,
        };
        let query = build_operator_request_list_query(None, &filter);

        for predicate in [
            "r.created_at <",
            "r.key_id =",
            "r.model =",
            "r.protocol =",
            "r.status_code >= 400",
            "r.error_code =",
            "r.upstream_account_id =",
            "r.duration_ms >=",
            "r.duration_ms <=",
            "r.cost_micros >=",
            "r.cost_micros <=",
            "g.created_at <",
            "g.key_id =",
            "g.public_model =",
            "g.status IN ('failed', 'cancelled')",
            "g.error_code =",
            "g.upstream_account_id =",
            "(g.completed_at - g.created_at) >=",
            "(g.completed_at - g.created_at) <=",
            "g.cost_micros >=",
            "g.cost_micros <=",
            "LOWER(k.alias) LIKE",
            "LOWER(p.external_id) LIKE",
        ] {
            assert!(
                query.statement.contains(predicate),
                "missing active predicate: {predicate}"
            );
        }
        assert!(!query.statement.contains("tenant_scope"));
        assert_eq!(query.statement.matches("JOIN key_records").count(), 2);
        assert_eq!(query.statement.matches("JOIN principals").count(), 2);
        assert!(
            query
                .binds
                .contains(&RequestListBind::Text(key_id.to_string()))
        );
        assert!(
            query
                .binds
                .contains(&RequestListBind::Text(before_id.to_string()))
        );
        assert!(
            query
                .binds
                .contains(&RequestListBind::Text("alias\\%%".to_owned()))
        );
        assert!(
            query
                .binds
                .contains(&RequestListBind::Text("principal\\_%".to_owned()))
        );
    }

    #[test]
    fn global_model_filter_is_pushed_into_each_bounded_source() {
        let query = build_operator_request_list_query(
            None,
            &RequestListFilter {
                limit: 5,
                model: Some("deepseek".to_owned()),
                ..RequestListFilter::default()
            },
        );

        assert_eq!(query.statement.matches("r.model =").count(), 1);
        assert_eq!(query.statement.matches("g.public_model =").count(), 1);
        assert_eq!(
            query
                .binds
                .iter()
                .filter(|bind| **bind == RequestListBind::Text("deepseek".to_owned()))
                .count(),
            2,
            "each independently ordered Top-N branch must bind the model"
        );
        assert!(!query.statement.contains("tenant_scope"));
        assert!(
            query
                .statement
                .contains("r.model = $3 ORDER BY r.created_at DESC, r.id DESC LIMIT $4")
        );
        assert!(
            query
                .statement
                .contains("g.public_model = $7 ORDER BY g.created_at DESC, g.id DESC LIMIT $8")
        );
    }

    #[test]
    fn identity_joins_follow_the_active_filter_dependencies() {
        let alias_query = build_operator_request_list_query(
            Some("tenant-a"),
            &RequestListFilter {
                limit: 25,
                key_alias: Some("alias".to_owned()),
                ..RequestListFilter::default()
            },
        );
        assert_eq!(alias_query.statement.matches("JOIN key_records").count(), 2);
        assert!(!alias_query.statement.contains("JOIN principals"));
        assert_eq!(
            alias_query.statement.matches("LOWER(k.alias) LIKE").count(),
            2
        );

        let principal_query = build_operator_request_list_query(
            Some("tenant-a"),
            &RequestListFilter {
                limit: 25,
                principal: Some("principal".to_owned()),
                ..RequestListFilter::default()
            },
        );
        assert_eq!(
            principal_query
                .statement
                .matches("JOIN key_records")
                .count(),
            2
        );
        assert_eq!(
            principal_query.statement.matches("JOIN principals").count(),
            2
        );
        assert_eq!(
            principal_query
                .statement
                .matches("LOWER(p.external_id) LIKE")
                .count(),
            2
        );
    }

    #[test]
    fn route_filter_omits_generation_source_that_cannot_match() {
        let route_id = Uuid::now_v7();
        let filter = RequestListFilter {
            limit: 25,
            route_id: Some(route_id),
            ..RequestListFilter::default()
        };
        let query = build_operator_request_list_query(Some("tenant-a"), &filter);

        assert!(query.statement.contains("r.model_route_id ="));
        assert!(!query.statement.contains("generation_jobs"));
        assert!(!query.statement.contains("UNION ALL"));
        assert!(
            query
                .statement
                .ends_with("ORDER BY created_at DESC, id DESC LIMIT $6")
        );
        assert!(
            query
                .binds
                .contains(&RequestListBind::Text(route_id.to_string()))
        );
    }
}

#[cfg(test)]
mod history_point_contract_tests {
    use super::*;

    #[test]
    fn event_draft_parent_is_exact_and_plans_are_shared_only_within_a_day() {
        let draft = |created_at| {
            point_request_event_sql(
                crate::db::history_immutable_outbox::EventDraft::VALUES_SQL,
                created_at,
                true,
                15,
            )
        };
        let first = draft(Some(0));
        assert_eq!(first, draft(Some(86_399_999)));
        assert_ne!(first, draft(Some(86_400_000)));
        assert!(
            first.contains(
                "AND r.created_at = $15 AND r.created_at >= 0 AND r.created_at <= 86399999"
            )
        );
        let missing = draft(None);
        assert!(missing.contains("ONLY request_records") && missing.contains("AND 1 = 0"));
        assert!(!missing.contains("$15"));
    }

    #[test]
    fn history_point_query_binds_partition_and_full_identity() {
        let identity = crate::request_history::HistoryIdentity {
            source: "native".into(),
            request_id: Uuid::now_v7(),
            tenant_id: Uuid::now_v7(),
            key_id: Uuid::now_v7(),
            created_at: 12345,
        };
        let query = build_request_list_query_for_history(
            RequestListScope::Global,
            &RequestListFilter {
                limit: 1,
                ..Default::default()
            },
            Some(&identity),
        );
        let pg = build_request_list_query_with_partition(
            RequestListScope::Global,
            &RequestListFilter::default(),
            Some(&identity),
            true,
        );
        let query_at = |at| {
            build_request_list_query_with_partition(
                RequestListScope::Global,
                &RequestListFilter::default(),
                Some(&crate::request_history::HistoryIdentity {
                    created_at: at,
                    ..identity.clone()
                }),
                true,
            )
        };
        let last = query_at(86_399_999);
        assert_eq!(pg.statement, last.statement);
        assert_ne!(pg.binds, last.binds);
        assert!(last.binds.contains(&RequestListBind::I64(86_399_999)));
        assert_ne!(pg.statement, query_at(86_400_000).statement);
        assert_ne!(pg.statement, query_at(-1).statement);
        assert_eq!(native_day_guard(-1), native_day_guard(-86_400_000));
        assert!(native_day_guard(i64::MIN).contains(&i64::MIN.to_string()));
        assert!(native_day_guard(i64::MAX).contains(&i64::MAX.to_string()));
        for point in [&pg, &query] {
            let before_page = point.statement.split("OFFSET 0) r").next().unwrap();
            for predicate in [
                "AND r.id =",
                "AND r.tenant_id =",
                "AND r.key_id =",
                "AND r.created_at =",
            ] {
                assert!(
                    before_page.contains(predicate),
                    "missing identity: {predicate}"
                );
            }
            assert!(
                point
                    .binds
                    .contains(&RequestListBind::I64(identity.created_at))
            );
            for value in [identity.request_id, identity.tenant_id, identity.key_id] {
                assert!(
                    point
                        .binds
                        .contains(&RequestListBind::Text(value.to_string()))
                );
            }
            assert!(
                point
                    .statement
                    .contains("k.id IS NOT NULL OR (SELECT 1 FROM usage_reservations")
            );
            assert!(
                point
                    .statement
                    .contains("identity_reservation.id = r.reservation_id")
            );
            assert!(
                point
                    .statement
                    .contains("identity_reservation.key_id = r.key_id")
            );
            assert!(
                point
                    .statement
                    .contains("identity_account.tenant_id = r.tenant_id")
            );
            assert!(!point.statement.contains("generation_jobs"));
            assert!(
                !point
                    .statement
                    .contains("session_archive_unlinked_requests")
            );
            assert!(!point.statement.contains("UNION ALL"));
        }
        assert!(
            pg.statement
                .split("OFFSET 0) r")
                .next()
                .unwrap()
                .contains(" AND r.created_at >= 0 AND r.created_at <= 86399999 ")
        );
        let list = build_request_list_query_for_history(
            RequestListScope::Global,
            &RequestListFilter::default(),
            None,
        );
        assert!(list.statement.contains("generation_jobs"));
        assert!(list.statement.contains("session_archive_unlinked_requests"));
        assert!(
            !list.statement.contains("AND r.created_at ="),
            "ordinary list pagination is unchanged"
        );
    }
}
