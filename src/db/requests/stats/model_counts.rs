//! Accepted native calls, counted once per durable request identity rather than per
//! route attempt, terminal fact, token count, or generation job.
use super::*;

fn native_count_sql(
    backend: DatabaseBackend,
    tenant_scoped: bool,
    locator_coverage: bool,
) -> String {
    let scope = if tenant_scoped {
        "AND tenant_id = (SELECT id FROM tenants WHERE external_id = $1)"
    } else {
        "AND CAST($1 AS TEXT) = ''"
    };
    let clock = match backend {
        DatabaseBackend::PostgreSql => {
            "CAST(EXTRACT(EPOCH FROM statement_timestamp()) * 1000 AS BIGINT)"
        }
        DatabaseBackend::Sqlite => "CAST((julianday('now') - 2440587.5) * 86400000 AS BIGINT)",
    };
    // Without a usable locator window index, start at the date-pruned authority
    // and only point-lookup locators. This cannot discover locator-only gaps, so
    // it returns observations and must not sign complete coverage.
    let locator = if locator_coverage {
        format!(
            "SELECT id,tenant_id,key_id,created_at FROM request_record_locators WHERE created_at >= $2 AND created_at <= $3 {scope}"
        )
    } else {
        "SELECT id,tenant_id,key_id,created_at FROM native_window UNION ALL SELECT f.request_id AS id,f.tenant_id,f.key_id,f.created_at FROM fact_window f WHERE NOT EXISTS(SELECT 1 FROM native_window r WHERE r.id=f.request_id AND r.tenant_id=f.tenant_id AND r.key_id=f.key_id AND r.created_at=f.created_at)".into()
    };
    let coverage_gap = if locator_coverage {
        ""
    } else {
        "WHEN 1=1 THEN 'locator_coverage_unindexed'"
    };
    let (locator_join, locator_gap) = if locator_coverage {
        ("", "")
    } else {
        (
            match backend {
                DatabaseBackend::PostgreSql => {
                    "LEFT JOIN LATERAL (SELECT * FROM request_record_locators point WHERE point.id=l.id LIMIT 1 OFFSET 0) actual ON TRUE"
                }
                DatabaseBackend::Sqlite => {
                    "LEFT JOIN request_record_locators actual ON actual.id=l.id"
                }
            },
            "WHEN actual.id IS NULL OR actual.tenant_id<>l.tenant_id OR actual.key_id<>l.key_id OR actual.created_at<>l.created_at THEN 1",
        )
    };
    // Only closed SQL fragments above are interpolated. Window/scope values remain binds.
    format!(
        r#"
WITH native_window AS MATERIALIZED (
    SELECT id, tenant_id, key_id, created_at, model, reservation_id FROM request_records
    WHERE created_at >= $2 AND created_at <= $3 {scope}
), fact_window AS MATERIALIZED (
    SELECT request_id, tenant_id, key_id, created_at, model FROM request_stats_facts
    WHERE created_at >= $2 AND created_at <= $3 {scope}
), locator_window AS MATERIALIZED ({locator}), resolved AS MATERIALIZED (
    SELECT l.id, l.tenant_id, l.key_id, l.created_at,
           COALESCE(r.model, f.model) AS model,
           CASE WHEN r.id IS NOT NULL THEN CASE WHEN r.reservation_id <> '' THEN 1 ELSE 0 END
                WHEN COALESCE(op.reservation_id, t.reservation_id, '') <> '' THEN 1
                ELSE 0 END AS accepted,
           CASE WHEN r.id IS NOT NULL AND r.reservation_id='' THEN 0
                WHEN r.id IS NULL AND (f.request_id IS NULL OR COALESCE(op.reservation_id,t.reservation_id,'') = '') THEN 1
                WHEN COALESCE(r.model, f.model, '') = '' THEN 1
                WHEN u.id IS NULL OR a.id IS NULL THEN 1
                {locator_gap}
                WHEN r.id IS NOT NULL AND f.request_id IS NOT NULL AND r.model <> f.model THEN 1
                WHEN r.id IS NULL AND t.request_id IS NOT NULL AND t.model <> f.model THEN 1
                WHEN op.reservation_id IS NOT NULL AND t.reservation_id IS NOT NULL AND op.reservation_id <> t.reservation_id THEN 1
                ELSE 0 END AS unresolved
      FROM locator_window l
      LEFT JOIN native_window r ON r.id=l.id AND r.tenant_id=l.tenant_id AND r.key_id=l.key_id AND r.created_at=l.created_at
      LEFT JOIN fact_window f ON f.request_id=l.id AND f.tenant_id=l.tenant_id AND f.key_id=l.key_id AND f.created_at=l.created_at
      LEFT JOIN proxy_operational_terminals op ON op.request_id=l.id AND op.tenant_id=l.tenant_id AND op.key_id=l.key_id AND op.request_created_at=l.created_at
      LEFT JOIN terminal_projection_outbox t ON t.request_id=l.id AND t.tenant_id=l.tenant_id AND t.key_id=l.key_id AND t.created_at=l.created_at
      LEFT JOIN usage_reservations u ON u.id=COALESCE(r.reservation_id,op.reservation_id,t.reservation_id) AND u.key_id=l.key_id
      LEFT JOIN credit_accounts a ON a.id=u.account_id AND a.tenant_id=l.tenant_id
      {locator_join}
), gaps AS (
    SELECT 1 FROM resolved WHERE unresolved=1
    UNION ALL
    SELECT 1 FROM native_window r WHERE NOT EXISTS (
        SELECT 1 FROM locator_window l WHERE l.id=r.id AND l.tenant_id=r.tenant_id AND l.key_id=r.key_id AND l.created_at=r.created_at)
    UNION ALL
    SELECT 1 FROM fact_window f WHERE NOT EXISTS (
        SELECT 1 FROM locator_window l WHERE l.id=f.request_id AND l.tenant_id=f.tenant_id AND l.key_id=f.key_id AND l.created_at=f.created_at)
), counts AS (
    SELECT tenant_id,model,CAST(COUNT(*) AS BIGINT) AS requests FROM resolved
    WHERE unresolved=0 AND accepted=1 GROUP BY tenant_id,model
), coverage AS (
    SELECT CASE WHEN $1 <> '' AND NOT EXISTS(SELECT 1 FROM tenants WHERE external_id=$1) THEN 'tenant_unknown'
                WHEN EXISTS(SELECT 1 FROM observability_prune_boundaries WHERE scope='global' AND before_day > $2 / 86400000) THEN 'pruned_window'
                WHEN EXISTS(SELECT 1 FROM gaps) THEN 'identity_or_model_gap'
                {coverage_gap}
                ELSE 'complete' END AS reason,
           {clock} AS as_of
)
SELECT coverage.reason,coverage.as_of,counts.tenant_id,counts.model,counts.requests
FROM coverage LEFT JOIN counts ON 1=1
ORDER BY counts.requests DESC,counts.tenant_id ASC,counts.model ASC
"#
    )
}

impl Database {
    pub async fn model_request_counts(
        &self,
        tenant_external_id: Option<&str>,
        filter: &StatsFilter,
    ) -> Result<crate::model::ModelRequestCounts, AppError> {
        // This read surface intentionally has only a scope and a time window; it must
        // not silently accept a filter it cannot apply to the whole model directory.
        if filter.key_id.is_some()
            || filter.model.is_some()
            || filter.protocol.is_some()
            || filter.status.is_some()
            || filter.error_code.is_some()
            || filter.upstream_account_id.is_some()
            || filter.route_id.is_some()
            || filter.key_alias.is_some()
            || filter.principal.is_some()
            || filter.min_duration_ms.is_some()
            || filter.max_duration_ms.is_some()
            || filter.min_cost_micros.is_some()
            || filter.max_cost_micros.is_some()
        {
            return Err(AppError::BadRequest(
                "model counts accept only tenant and time window".into(),
            ));
        }
        validate_stats_filter(filter)?;
        let from = filter
            .from_created_at
            .ok_or_else(|| AppError::internal("model_counts_missing_window"))?;
        let to = filter
            .to_created_at
            .ok_or_else(|| AppError::internal("model_counts_missing_window"))?;
        let mut response = crate::model::ModelRequestCounts {
            from_created_at: from,
            to_created_at: to,
            tenant_external_id: tenant_external_id.map(str::to_owned),
            dimension: "tenant_model".into(),
            authority: "native_admission_snapshot".into(),
            coverage: "unknown".into(),
            coverage_reason: "source_unavailable".into(),
            as_of: None,
            missing_model_requests: None,
            observed_model_counts: Vec::new(),
        };
        let locator_coverage = self
            .model_counts_locator_window_index()
            .await
            .unwrap_or(false);
        let query = sqlx::query(sqlx::AssertSqlSafe(native_count_sql(
            self.backend,
            tenant_external_id.is_some(),
            locator_coverage,
        )))
        .bind(tenant_external_id.unwrap_or_default())
        .bind(from)
        .bind(to)
        .persistent(false);
        let rows = match self.pool.summary_read().fetch_all(query).await {
            Ok(rows) => rows,
            Err(_) if matches!(self.backend, DatabaseBackend::Sqlite) => return Ok(response),
            Err(error) => return Err(error),
        };
        for row in rows {
            let reason: String = row.try_get("reason")?;
            let complete = reason == "complete";
            response.coverage = if complete { "complete" } else { "unknown" }.into();
            response.coverage_reason = reason;
            response.as_of = Some(row.try_get("as_of")?);
            response.missing_model_requests = complete.then_some(0);
            if let Some(model) = row.try_get::<Option<String>, _>("model")? {
                let count: i64 = row.try_get("requests")?;
                let tenant_id = parse_uuid(row.try_get("tenant_id")?)?;
                response
                    .observed_model_counts
                    .push(crate::model::ModelRequestCount {
                        tenant_id,
                        model,
                        observed_requests: count,
                        requests: complete.then_some(count),
                    });
            }
        }
        Ok(response)
    }

    async fn model_counts_locator_window_index(&self) -> Result<bool, AppError> {
        // Startup/migration verifies the owned physical index once. A page read
        // neither scans the catalog nor creates or repairs schema objects.
        Ok(self
            .schema_track
            .get()
            .is_some_and(|track| track.linear_generation() >= 173))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn assert_batch_counts(
        database: &Database,
        history: Option<&crate::request_history::ClickHouse>,
    ) {
        let pepper = b"model batch coverage";
        let price = database
            .upsert_model_price(
                "count-price",
                "USD",
                rust_decimal::Decimal::ONE,
                rust_decimal::Decimal::ONE,
            )
            .await
            .unwrap();
        let mut identities = Vec::new();
        for (tenant, models) in [("count-a", 151), ("count-b", 1)] {
            let issued = database
                .create_key(
                    CreateKeyInput {
                        tenant_external_id: tenant.into(),
                        principal_external_id: "member".into(),
                        alias: tenant.into(),
                        currency: "USD".into(),
                        policy: KeyPolicy::default(),
                        initial_balance: rust_decimal::Decimal::ONE,
                        idempotency_key: None,
                    },
                    pepper,
                )
                .await
                .unwrap();
            let key = database
                .authenticate_key(&issued.key, pepper)
                .await
                .unwrap();
            for index in 0..models {
                let request_id = Uuid::now_v7();
                let model = format!("model-{index:03}");
                database
                    .start_proxy_request(StartProxyRequest {
                        request_id,
                        key: &key,
                        price: &price,
                        input_token_ceiling: 1,
                        output_token_ceiling: 1,
                        protocol: "openai",
                        model: &model,
                        request_object: "gap://model-count/request",
                        upstream_account_id: None,
                        model_route_id: None,
                    })
                    .await
                    .unwrap();
                identities.push((request_id, key.tenant_id, key.key_id));
            }
        }
        // Use only a bounded recent source window; no fixture depends on top100.
        let now: i64 = sqlx::query_scalar("SELECT MAX(created_at) FROM request_record_locators")
            .fetch_one(&database.pool)
            .await
            .unwrap();
        let filter = StatsFilter {
            from_created_at: Some(now - 86_400_000),
            to_created_at: Some(now + 86_400_000),
            ..Default::default()
        };
        // Normal migrate installs and verifies the published 173 index.
        let counts = database
            .model_request_counts(Some("count-a"), &filter)
            .await
            .unwrap();
        assert_eq!(counts.coverage, "complete", "{}", counts.coverage_reason);
        assert_eq!(counts.observed_model_counts.len(), 151);
        assert_eq!(counts.missing_model_requests, Some(0));
        assert!(
            counts
                .observed_model_counts
                .iter()
                .all(|r| r.requests == Some(1))
        );
        assert_eq!(counts.authority, "native_admission_snapshot");
        assert!(counts.as_of.is_some());
        if let Some(client) = history {
            use crate::request_history::{HistoryIdentity, HistoryScope};
            let (id, tenant_id, key_id) = identities[0];
            let created_at: i64 =
                sqlx::query_scalar("SELECT created_at FROM request_record_locators WHERE id=$1")
                    .bind(id.to_string())
                    .fetch_one(&database.pool)
                    .await
                    .unwrap();
            let mut snapshot = database
                .history_snapshot(
                    HistoryIdentity {
                        source: "native".into(),
                        request_id: id,
                        tenant_id,
                        key_id,
                        created_at,
                    },
                    1,
                )
                .await
                .unwrap();
            // Use the existing activation/baseline/W/exact ACK/switch chain,
            // rather than a SQL mode override, before testing the independent metric.
            database.history_start().await.unwrap();
            for source in [
                crate::request_history::HistorySource::Native,
                crate::request_history::HistorySource::Generation,
                crate::request_history::HistorySource::Archive,
                crate::request_history::HistorySource::Event,
            ] {
                while database
                    .history_backfill_source_page(64, Some(source))
                    .await
                    .unwrap()
                    != 0
                {}
            }
            // Backfill only enqueues mutable heads. Run the ordinary bounded
            // capture/store/append/exact-ACK path before the baseline;
            // source rows then have the immutable or acknowledged authority
            // required by the baseline reader.
            crate::request_history::migration::drain(database, client, 64)
                .await
                .unwrap();
            assert_eq!(database.history_pending_count().await.unwrap(), 0);
            let source_database = database
                .clone()
                .with_auxiliary_pool_max_connections(1)
                .independent_persistence_pool();
            let owner = Uuid::now_v7();
            let mut source = database
                .history_begin_source_snapshot(&source_database, owner)
                .await
                .unwrap();
            while source
                .verify_next_page(database, client, client, 64)
                .await
                .unwrap()
                != 0
            {}
            source
                .verify_surface_parity(database, client)
                .await
                .unwrap();
            let receipt = source.finish(database).await.unwrap();
            database
                .history_resume_delivery(owner, receipt["epoch"].as_i64().unwrap())
                .await
                .unwrap();
            crate::request_history::migration::drain(database, client, 64)
                .await
                .unwrap();
            let proof = database.history_verify_watermark(client).await.unwrap();
            assert_eq!(proof["cutover_ready"], true);
            database.history_switch_watermark(client).await.unwrap();
            snapshot.revision = database.history_revision().await.unwrap() + 1000;
            client.append(&[snapshot.clone()]).await.unwrap();
            client.append(&[snapshot.clone()]).await.unwrap();
            assert_eq!(database.history_mode().await.unwrap(), "clickhouse");
            // The ordinary history detail reader still returns the CH copy.
            // Make it distinguishable from the source without changing admission.
            snapshot.revision += 1;
            snapshot.payload.as_mut().unwrap()["model"] = serde_json::json!("history-only-label");
            client.append(&[snapshot.clone()]).await.unwrap();
            let stored = client
                .request_snapshot(HistoryScope::Tenant(tenant_id), id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(stored.payload.unwrap()["model"], "history-only-label");
            let in_ch_mode = database
                .model_request_counts(Some("count-a"), &filter)
                .await
                .unwrap();
            assert_eq!(in_ch_mode.coverage, "complete");
            assert_eq!(
                serde_json::to_value(&in_ch_mode.observed_model_counts).unwrap(),
                serde_json::to_value(&counts.observed_model_counts).unwrap()
            );
            // A later CH tombstone, and replay of its old revision, affect only history.
            snapshot.revision += 1;
            snapshot.payload = None;
            snapshot.statistics = None;
            client.append(&[snapshot.clone()]).await.unwrap();
            snapshot.revision -= 1;
            client.append(&[snapshot]).await.unwrap();
            assert!(
                client
                    .request_snapshot(HistoryScope::Tenant(tenant_id), id)
                    .await
                    .unwrap()
                    .is_none()
            );
            let unchanged = database
                .model_request_counts(Some("count-a"), &filter)
                .await
                .unwrap();
            assert_eq!(unchanged.coverage, "complete");
            assert_eq!(
                serde_json::to_value(&unchanged.observed_model_counts).unwrap(),
                serde_json::to_value(&counts.observed_model_counts).unwrap()
            );
            // A new, committed native admission is visible without any CH delivery.
            let issued = database
                .create_key(
                    CreateKeyInput {
                        tenant_external_id: "count-a".into(),
                        principal_external_id: "new-member".into(),
                        alias: "new-admission".into(),
                        currency: "USD".into(),
                        policy: KeyPolicy::default(),
                        initial_balance: rust_decimal::Decimal::ONE,
                        idempotency_key: None,
                    },
                    pepper,
                )
                .await
                .unwrap();
            let key = database
                .authenticate_key(&issued.key, pepper)
                .await
                .unwrap();
            let new_id = Uuid::now_v7();
            let admission = || StartProxyRequest {
                request_id: new_id,
                key: &key,
                price: &price,
                input_token_ceiling: 1,
                output_token_ceiling: 1,
                protocol: "openai",
                model: "model-000",
                request_object: "gap://model-count/new",
                upstream_account_id: None,
                model_route_id: None,
            };
            database.start_proxy_request(admission()).await.unwrap();
            assert!(database.start_proxy_request(admission()).await.is_err());
            assert!(
                client
                    .request_snapshot(HistoryScope::Tenant(tenant_id), new_id)
                    .await
                    .unwrap()
                    .is_none()
            );
            let advanced = database
                .model_request_counts(Some("count-a"), &filter)
                .await
                .unwrap();
            assert_eq!(advanced.coverage, "complete");
            assert_eq!(advanced.observed_model_counts[0].model, "model-000");
            assert_eq!(advanced.observed_model_counts[0].requests, Some(2));
            assert_eq!(
                advanced
                    .observed_model_counts
                    .iter()
                    .map(|r| r.requests.unwrap())
                    .sum::<i64>(),
                152
            );
            // Return to shadow for the remaining shared tenant/gap/prune contracts.
            database.history_switch(false).await.unwrap();
        }
        // Same model in two tenants is two independently scoped entries.
        let global = database.model_request_counts(None, &filter).await.unwrap();
        assert_eq!(global.coverage, "complete");
        assert_eq!(
            global
                .observed_model_counts
                .iter()
                .filter(|r| r.model == "model-000")
                .count(),
            2
        );
        // Admission count does not await terminal facts or use generation totals.
        let facts: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM request_stats_facts")
            .fetch_one(&database.pool)
            .await
            .unwrap();
        assert_eq!(facts, 0);
        let (request_id, _, _) = identities[0];
        let mut tx = database.pool.begin().await.unwrap();
        sqlx::query("DELETE FROM request_record_locators WHERE id=$1")
            .bind(request_id.to_string())
            .execute(&mut *tx)
            .await
            .unwrap();
        let rows = sqlx::query(sqlx::AssertSqlSafe(native_count_sql(
            database.backend,
            true,
            true,
        )))
        .bind("count-a")
        .bind(filter.from_created_at.unwrap())
        .bind(filter.to_created_at.unwrap())
        .fetch_all(&mut *tx)
        .await
        .unwrap();
        assert!(
            rows.iter()
                .all(|r| r.get::<String, _>("reason") == "identity_or_model_gap")
        );
        tx.rollback().await.unwrap();
        // An authorized but empty tenant can establish a real zero; unknown tenant cannot.
        database
            .create_key(
                CreateKeyInput {
                    tenant_external_id: "count-empty".into(),
                    principal_external_id: "member".into(),
                    alias: "empty".into(),
                    currency: "USD".into(),
                    policy: KeyPolicy::default(),
                    initial_balance: rust_decimal::Decimal::ONE,
                    idempotency_key: None,
                },
                pepper,
            )
            .await
            .unwrap();
        let empty = database
            .model_request_counts(Some("count-empty"), &filter)
            .await
            .unwrap();
        assert_eq!(empty.coverage, "complete");
        assert_eq!(empty.missing_model_requests, Some(0));
        assert!(empty.observed_model_counts.is_empty());
        let absent = database
            .model_request_counts(Some("count-absent"), &filter)
            .await
            .unwrap();
        assert_eq!(absent.coverage, "unknown");
        assert_eq!(absent.missing_model_requests, None);
        // The API consumes the exact UTC endpoints from the display-timezone filter,
        // including a 23h spring day and a 25h autumn day, without rounding to 24h.
        for hours in [23, 25] {
            let window = StatsFilter {
                from_created_at: Some(now),
                to_created_at: Some(now + hours * 3_600_000 - 1),
                ..Default::default()
            };
            let result = database
                .model_request_counts(Some("count-empty"), &window)
                .await
                .unwrap();
            assert_eq!(
                result.to_created_at - result.from_created_at + 1,
                hours * 3_600_000
            );
            assert_eq!(result.coverage, "complete");
        }
        sqlx::query("INSERT INTO observability_prune_boundaries (scope,before_day,recorded_at) VALUES ('global',$1,$2)")
            .bind(now/86_400_000+1).bind(now).execute(&database.pool).await.unwrap();
        let pruned = database
            .model_request_counts(Some("count-a"), &filter)
            .await
            .unwrap();
        assert_eq!(pruned.coverage, "unknown");
        assert_eq!(pruned.coverage_reason, "pruned_window");
        assert!(
            pruned
                .observed_model_counts
                .iter()
                .all(|r| r.requests.is_none())
        );
    }

    #[tokio::test]
    async fn sqlite_model_request_batch_covers_all_models_and_keeps_gaps_unknown() {
        let dir = tempfile::tempdir().unwrap();
        let database = Database::connect(&format!(
            "sqlite://{}?mode=rwc",
            dir.path().join("models.db").display()
        ))
        .await
        .unwrap();
        database.migrate().await.unwrap();
        assert_batch_counts(&database, None).await;
        database.close().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL"]
    async fn postgres_model_request_batch_covers_all_models_and_keeps_gaps_unknown() {
        let url = std::env::var("MTC_TEST_POSTGRES_URL").expect("isolated PostgreSQL required");
        let isolated = crate::db::test_support::PostgresTestDatabase::create(&url).await;
        let database = Database::connect(isolated.url()).await.unwrap();
        database.migrate().await.unwrap();
        assert_batch_counts(&database, None).await;
        database.close().await;
        isolated.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL and ClickHouse"]
    async fn postgres_clickhouse_mode_keeps_counts_on_native_admission_authority() {
        let pg = std::env::var("MTC_TEST_POSTGRES_URL").expect("isolated PG required");
        let endpoint = std::env::var("MTC_TEST_CLICKHOUSE_URL").expect("isolated CH required");
        let isolated = crate::db::test_support::PostgresTestDatabase::create(&pg).await;
        let database = Database::connect(isolated.url()).await.unwrap();
        database.migrate().await.unwrap();
        let name = format!("native_counts_{}", Uuid::now_v7().simple());
        let http = reqwest::Client::new();
        http.post(&endpoint)
            .body(format!("CREATE DATABASE {name}"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        let client = crate::request_history::ClickHouse::new(
            http.clone(),
            &endpoint,
            name.clone(),
            "default".into(),
            String::new(),
        )
        .unwrap();
        client.initialize().await.unwrap();
        assert_batch_counts(&database, Some(&client)).await;
        http.post(&endpoint)
            .body(format!("DROP DATABASE {name}"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        database.close().await;
        isolated.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL; 100k today plus retained history"]
    async fn postgres_model_request_window_plan_bounds_retained_history_and_reports_100k() {
        let url = std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
        let isolated = crate::db::test_support::PostgresTestDatabase::create(&url).await;
        let pg = sqlx::PgPool::connect(isolated.url()).await.unwrap();
        // Minimal read-only source contract fixture: no production triggers,
        // financial apply, migration or shadow state is exercised by this plan test.
        for ddl in [
            "CREATE TABLE tenants(id TEXT PRIMARY KEY,external_id TEXT UNIQUE)",
            "CREATE TABLE request_record_locators(id TEXT PRIMARY KEY,tenant_id TEXT,key_id TEXT,created_at BIGINT)",
            "CREATE TABLE request_records(id TEXT,tenant_id TEXT,key_id TEXT,created_at BIGINT,model TEXT,reservation_id TEXT) PARTITION BY RANGE(created_at)",
            "CREATE TABLE records_old PARTITION OF request_records FOR VALUES FROM (0) TO (1000000)",
            "CREATE TABLE records_today PARTITION OF request_records FOR VALUES FROM (1000000) TO (2000000)",
            "CREATE INDEX records_window ON request_records(created_at,tenant_id,id)",
            "CREATE TABLE request_stats_facts(request_id TEXT PRIMARY KEY,tenant_id TEXT,key_id TEXT,created_at BIGINT,model TEXT)",
            "CREATE INDEX facts_window ON request_stats_facts(created_at,tenant_id)",
            "CREATE TABLE proxy_operational_terminals(request_id TEXT PRIMARY KEY,tenant_id TEXT,key_id TEXT,request_created_at BIGINT,reservation_id TEXT)",
            "CREATE TABLE terminal_projection_outbox(request_id TEXT PRIMARY KEY,tenant_id TEXT,key_id TEXT,created_at BIGINT,reservation_id TEXT,model TEXT)",
            "CREATE TABLE usage_reservations(id TEXT PRIMARY KEY,key_id TEXT,account_id TEXT)",
            "CREATE TABLE credit_accounts(id TEXT PRIMARY KEY,tenant_id TEXT)",
            "CREATE TABLE observability_prune_boundaries(scope TEXT,before_day BIGINT)",
        ] {
            sqlx::query(ddl).execute(&pg).await.unwrap();
        }
        sqlx::query("INSERT INTO tenants VALUES ('00000000-0000-0000-0000-000000000001','plan')")
            .execute(&pg)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO credit_accounts VALUES ('account','00000000-0000-0000-0000-000000000001')",
        )
        .execute(&pg)
        .await
        .unwrap();
        sqlx::query("INSERT INTO usage_reservations VALUES ('reservation','key','account')")
            .execute(&pg)
            .await
            .unwrap();
        sqlx::query("INSERT INTO request_records SELECT 'rid-'||n,'00000000-0000-0000-0000-000000000001','key',CASE WHEN n<=200000 THEN 1 ELSE 1000001 END,'model-'||(n%151),'reservation' FROM generate_series(1,300000) n").execute(&pg).await.unwrap();
        sqlx::query("INSERT INTO request_record_locators SELECT id,tenant_id,key_id,created_at FROM request_records").execute(&pg).await.unwrap();
        sqlx::query("ANALYZE").execute(&pg).await.unwrap();
        for indexed in [false, true] {
            if indexed {
                sqlx::query(include_str!(
                    "../../../../migrations/common/0173_request_locator_window.sql"
                ))
                .execute(&pg)
                .await
                .unwrap();
                // The bulk-loaded retained fixture has no vacuum visibility
                // map yet. Establish normal maintained index-only eligibility;
                // keep the optimizer free to choose the actual access path.
                sqlx::query("VACUUM (ANALYZE) request_record_locators")
                    .execute(&pg)
                    .await
                    .unwrap();
            }
            let sql = native_count_sql(DatabaseBackend::PostgreSql, true, indexed);
            let plan_row = sqlx::query(sqlx::AssertSqlSafe(format!(
                "EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) {sql}"
            )))
            .bind("plan")
            .bind(1000000_i64)
            .bind(1999999_i64)
            .fetch_one(&pg)
            .await
            .unwrap();
            // EXPLAIN FORMAT JSON returns PostgreSQL json (text wire format).
            // Decode that fixed result as text without adding SQLx's optional
            // JSON feature to the product dependency graph.
            let plan_text: String = plan_row.try_get_unchecked(0).unwrap();
            let plan: serde_json::Value = serde_json::from_str(&plan_text).unwrap();
            fn scans_old(plan: &serde_json::Value) -> bool {
                if plan["Relation Name"] == "records_old"
                    && plan["Actual Loops"].as_u64().unwrap_or(0) > 0
                {
                    return true;
                }
                plan["Plans"]
                    .as_array()
                    .is_some_and(|nodes| nodes.iter().any(scans_old))
            }
            assert!(
                !scans_old(&plan[0]["Plan"]),
                "old native leaf must be pruned: {plan}"
            );
            fn scans_all_locators(plan: &serde_json::Value) -> bool {
                (plan["Relation Name"] == "request_record_locators"
                    && plan["Node Type"] == "Seq Scan")
                    || plan["Plans"]
                        .as_array()
                        .is_some_and(|nodes| nodes.iter().any(scans_all_locators))
            }
            assert!(
                !scans_all_locators(&plan[0]["Plan"]),
                "locator must use window index or PK: {plan}"
            );
            println!("MODEL_COUNTS_PG_PLAN indexed={indexed} {plan}");
            let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
                .bind("plan")
                .bind(1000000_i64)
                .bind(1999999_i64)
                .fetch_all(&pg)
                .await
                .unwrap();
            assert_eq!(
                rows.iter()
                    .map(|r| r.get::<i64, _>("requests"))
                    .sum::<i64>(),
                100000
            );
            assert!(rows.iter().all(|r| r.get::<String, _>("reason")
                == if indexed {
                    "complete"
                } else {
                    "locator_coverage_unindexed"
                }));
        }
        pg.close().await;
        isolated.cleanup().await;
    }
}
