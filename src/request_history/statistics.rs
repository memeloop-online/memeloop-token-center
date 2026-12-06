use std::collections::{BTreeMap, BTreeSet};

use super::{ClickHouse, HistoryCursor, HistoryError, HistoryQuery, HistorySnapshot};
use crate::model::{CacheStats, OperatorStats, StatsBucket, StatsSummary, UsageAnalysisCost};

#[derive(Default)]
struct Accumulator {
    requests: i64,
    succeeded: i64,
    failed: i64,
    input: i64,
    output: i64,
    cache: CacheStats,
    costs: BTreeMap<String, i64>,
    unknown_cost: bool,
    unknown_currencies: BTreeSet<String>,
}

fn add(total: &mut i64, value: i64) -> Result<(), HistoryError> {
    *total = total
        .checked_add(value)
        .ok_or(HistoryError::Invalid("statistics overflow"))?;
    Ok(())
}

impl Accumulator {
    fn accumulate(&mut self, snapshot: &HistorySnapshot) -> Result<(), HistoryError> {
        let Some(stats) = &snapshot.statistics else {
            return Ok(());
        };
        add(&mut self.requests, 1)?;
        add(&mut self.succeeded, i64::from(stats.status == "success"))?;
        add(&mut self.failed, i64::from(stats.status == "error"))?;
        add(&mut self.input, stats.input_tokens)?;
        add(&mut self.output, stats.output_tokens)?;
        if let Some(read) = stats.cache_known_read_tokens {
            add(&mut self.cache.reported_read_tokens, read)?;
            add(&mut self.cache.reported_requests, 1)?;
        }
        if let Some((read, input)) = stats
            .cache_known_read_tokens
            .zip(stats.cache_known_input_tokens)
        {
            add(&mut self.cache.known_read_tokens, read)?;
            add(&mut self.cache.known_input_tokens, input)?;
            add(&mut self.cache.eligible_requests, 1)?;
        } else {
            add(&mut self.cache.unknown_requests, 1)?;
        }
        if let Some((cost, currency)) = stats
            .cost_micros
            .zip(stats.currency.as_ref())
            .filter(|(_, currency)| !currency.is_empty())
        {
            add(self.costs.entry(currency.clone()).or_default(), cost)?;
        } else {
            self.unknown_cost = true;
            if let Some(currency) = &stats.currency {
                self.unknown_currencies.insert(currency.clone());
            }
        }
        Ok(())
    }

    fn costs(&self) -> (Option<String>, Vec<UsageAnalysisCost>) {
        let costs: Vec<_> = self
            .costs
            .iter()
            .filter(|(currency, _)| !self.unknown_currencies.contains(*currency))
            .map(|(currency, micros)| UsageAnalysisCost {
                currency: currency.clone(),
                cost: rust_decimal::Decimal::from_i128_with_scale(i128::from(*micros), 6)
                    .normalize()
                    .to_string(),
            })
            .collect();
        let compatible = if self.unknown_cost || costs.len() > 1 {
            None
        } else {
            Some(
                costs
                    .first()
                    .map(|cost| cost.cost.clone())
                    .unwrap_or_else(|| "0".into()),
            )
        };
        (compatible, costs)
    }

    fn summary(mut self) -> StatsSummary {
        let (total_cost, costs) = self.costs();
        self.cache.hit_rate = (self.cache.known_input_tokens > 0)
            .then(|| self.cache.known_read_tokens as f64 / self.cache.known_input_tokens as f64);
        StatsSummary {
            total_requests: self.requests,
            successful_requests: self.succeeded,
            failed_requests: self.failed,
            pending_requests: self.requests - self.succeeded - self.failed,
            input_tokens: self.input,
            output_tokens: self.output,
            cache_usage: self.cache,
            total_cost,
            costs,
        }
    }

    fn bucket(self, name: String) -> StatsBucket {
        let (cost, costs) = self.costs();
        StatsBucket {
            name,
            requests: self.requests,
            input_tokens: self.input,
            output_tokens: self.output,
            cost,
            costs,
        }
    }
}

#[derive(Default)]
pub(crate) struct StatisticsAccumulator {
    summary: Accumulator,
    models: BTreeMap<String, Accumulator>,
    days: BTreeMap<String, Accumulator>,
    errors: BTreeMap<String, Accumulator>,
}
impl StatisticsAccumulator {
    pub(crate) fn accumulate(&mut self, snapshot: &HistorySnapshot) -> Result<(), HistoryError> {
        if snapshot.statistics.is_none() {
            return Ok(());
        }
        let payload = snapshot.payload.as_ref().ok_or(HistoryError::Mismatch)?;
        self.summary.accumulate(snapshot)?;
        self.models
            .entry(payload["model"].as_str().unwrap_or_default().into())
            .or_default()
            .accumulate(snapshot)?;
        let day =
            crate::db::format_legacy_stats_day(snapshot.identity.created_at.div_euclid(86_400_000))
                .ok_or(HistoryError::Invalid("statistics date"))?;
        self.days.entry(day).or_default().accumulate(snapshot)?;
        if let Some(error) = payload["error_code"]
            .as_str()
            .filter(|error| !error.is_empty())
        {
            self.errors
                .entry(error.into())
                .or_default()
                .accumulate(snapshot)?;
        }
        Ok(())
    }
    pub(crate) fn finish(self) -> Result<OperatorStats, HistoryError> {
        fn buckets(values: BTreeMap<String, Accumulator>, rank: bool) -> Vec<StatsBucket> {
            let mut values: Vec<_> = values
                .into_iter()
                .map(|(name, value)| value.bucket(name))
                .collect();
            if rank {
                values.sort_by(|left, right| {
                    right
                        .requests
                        .cmp(&left.requests)
                        .then_with(|| left.name.cmp(&right.name))
                });
                values.truncate(100);
            }
            values
        }
        Ok(OperatorStats {
            summary: self.summary.summary(),
            by_model: buckets(self.models, true),
            by_day: buckets(self.days, false),
            errors: buckets(self.errors, true),
        })
    }
}
impl ClickHouse {
    pub async fn statistics(&self, query: &HistoryQuery) -> Result<OperatorStats, HistoryError> {
        let mut query = query.clone();
        query.cursor = None;
        let mut expected = StatisticsAccumulator::default();
        loop {
            let mut page = self.read_snapshots(&query, true).await?;
            page.truncate(query.limit);
            if page.is_empty() {
                break;
            }
            for snapshot in &page {
                expected.accumulate(snapshot)?;
            }
            let last = page.last().ok_or(HistoryError::Mismatch)?;
            query.cursor = Some(HistoryCursor {
                before_created_at: last.identity.created_at,
                before_id: last.identity.request_id,
            });
        }
        expected.finish()
    }
}

/// One aggregate over the actual FINAL reader; fingerprints bind identities,
/// revisions and ACK hashes, not merely equal model totals.
pub(crate) struct NativeModelCountBatch {
    pub counts: Vec<crate::model::ModelRequestCount>,
    pub fingerprints: BTreeMap<(uuid::Uuid, String), String>,
    pub unresolved: bool,
}
impl ClickHouse {
    pub(crate) async fn native_model_request_counts(
        &self,
        query: &HistoryQuery,
    ) -> Result<NativeModelCountBatch, HistoryError> {
        #[derive(serde::Deserialize)]
        struct Count {
            tenant: String,
            model: String,
            requests: i64,
            fingerprint: String,
            unresolved: i64,
        }
        let mut bound = query.latest()?;
        // Exclude only proven inline early rejections. Rooted/legacy rows remain
        // candidates, not assumed accepted: complete requires their whole physical
        // identity/revision/hash set to equal the PG accepted set. No object reads.
        bound.sql = format!(
            r#"
WITH native AS (SELECT * FROM ({}) WHERE source='native'), classified AS (
 SELECT *,
 JSONExtractInt(snapshot,'read_model','native_original','version')=3
 AND toString(JSONType(snapshot,'read_model','native_original','rows','request','delta','reservation_id'))='String' AS documented,
 JSONExtractString(snapshot,'read_model','native_original','rows','request','delta','reservation_id')!='' AS has_reservation
 FROM native
)
SELECT toString(tenant_id) AS tenant,model,CAST(count() AS Int64) AS requests,
 lower(hex(MD5(arrayStringConcat(arraySort(groupArray(concat(toString(tenant_id),':',toString(key_id),':',toString(created_at),':',toString(request_id),':',toString(revision),':',toString(snapshot_hash),';'))),'')))) AS fingerprint,
 CAST(0 AS Int64) AS unresolved
 FROM classified WHERE (NOT documented OR has_reservation) AND model!='' GROUP BY tenant_id,model
UNION ALL
SELECT '' AS tenant,'' AS model,CAST(0 AS Int64) AS requests,'' AS fingerprint,
 CAST(countIf((NOT documented OR has_reservation) AND model='') AS Int64) AS unresolved
 FROM classified
FORMAT JSONEachRow"#,
            bound.sql
        );
        let rows: Vec<Count> = self.rows(bound).await?;
        let mut batch = NativeModelCountBatch {
            counts: Vec::new(),
            fingerprints: BTreeMap::new(),
            unresolved: false,
        };
        for row in rows {
            batch.unresolved |= row.unresolved != 0;
            if row.tenant.is_empty() {
                continue;
            }
            let tenant_id = row.tenant.parse().map_err(|_| HistoryError::Mismatch)?;
            batch
                .fingerprints
                .insert((tenant_id, row.model.clone()), row.fingerprint);
            batch.counts.push(crate::model::ModelRequestCount {
                tenant_id,
                model: row.model,
                observed_requests: row.requests,
                requests: None,
            });
        }
        batch.counts.sort_by(|a, b| {
            b.observed_requests
                .cmp(&a.observed_requests)
                .then_with(|| a.tenant_id.cmp(&b.tenant_id))
                .then_with(|| a.model.cmp(&b.model))
        });
        Ok(batch)
    }
}

#[cfg(test)]
mod native_count_tests {
    use super::*;
    use crate::request_history::{HistoryIdentity, HistoryScope};
    use serde_json::json;

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL and ClickHouse"]
    async fn postgres_clickhouse_native_model_counts_bind_latest_tenant_window_and_exact_hashes() {
        let postgres = std::env::var("MTC_TEST_POSTGRES_URL").unwrap();
        let endpoint = std::env::var("MTC_TEST_CLICKHOUSE_URL").unwrap();
        let pg = sqlx::PgPool::connect(&postgres).await.unwrap();
        let name = format!("model_counts_{}", uuid::Uuid::now_v7().simple());
        let http = reqwest::Client::new();
        http.post(&endpoint)
            .body(format!("CREATE DATABASE {name}"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        let client = ClickHouse::new(
            http.clone(),
            &endpoint,
            name.clone(),
            "default".into(),
            String::new(),
        )
        .unwrap();
        client.initialize().await.unwrap();
        let tenant_id = uuid::Uuid::new_v4();
        let mut row = HistorySnapshot {
            identity: HistoryIdentity {
                source: "native".into(),
                tenant_id,
                key_id: uuid::Uuid::new_v4(),
                request_id: uuid::Uuid::new_v4(),
                created_at: 100,
            },
            revision: 1,
            filter_cost_micros: None,
            payload: Some(json!({"model":"first","protocol":"openai"})),
            statistics: None,
            read_model: json!({"native_original":{"version":3,"rows":{"request":{"delta":{"reservation_id":"accepted"}}}}}),
        };
        client.append(&[row.clone()]).await.unwrap();
        row.revision = 2;
        row.payload.as_mut().unwrap()["model"] = json!("latest");
        // Rooted provenance is not read from CAS; exact source membership proves
        // admission independently, including this representation.
        row.read_model = json!({"native_original":{"version":2}});
        let mut other = row.clone();
        other.identity.tenant_id = uuid::Uuid::new_v4();
        let mut outside = row.clone();
        outside.identity.created_at = 201;
        let mut generation = row.clone();
        generation.identity.source = "generation".into();
        client
            .append(&[row.clone(), other, outside, generation])
            .await
            .unwrap();
        let query = HistoryQuery {
            scope: HistoryScope::Tenant(tenant_id),
            from_created_at: Some(100),
            to_created_at: Some(200),
            cursor: None,
            limit: 100,
            predicates: Vec::new(),
        };
        let batch = client.native_model_request_counts(&query).await.unwrap();
        assert!(!batch.unresolved);
        assert_eq!(batch.counts.len(), 1);
        assert_eq!(batch.counts[0].model, "latest");
        assert_eq!(batch.counts[0].observed_requests, 1);
        let hash = crate::request_history::canonical_hash(&row).unwrap();
        let stamp = format!(
            "{}:{}:{}:{}:{}:{};",
            tenant_id, row.identity.key_id, 100, row.identity.request_id, 2, hash
        );
        let expected: String = sqlx::query_scalar("SELECT md5($1)")
            .bind(stamp)
            .fetch_one(&pg)
            .await
            .unwrap();
        assert_eq!(
            batch.fingerprints.get(&(tenant_id, "latest".into())),
            Some(&expected)
        );
        assert!(
            batch.counts[0].requests.is_none(),
            "the CH aggregate alone cannot sign coverage"
        );
        http.post(&endpoint)
            .body(format!("DROP DATABASE {name}"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        pg.close().await;
    }
}
