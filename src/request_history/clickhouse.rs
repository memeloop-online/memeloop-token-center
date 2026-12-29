use crate::http_settings::{ClientOptions, HttpClientSource};
use serde::{Deserialize, Deserializer, de::DeserializeOwned};
use serde_json::Value;
use std::sync::Arc;

use super::{
    DailyBucket, HistoryCursor, HistoryError, HistoryPage, HistoryQuery, HistoryScope,
    HistorySnapshot, query::BoundQuery,
};

// JSONEachRow parses one HTTP request into its input block. Keep each request
// bounded instead of sending an entire 500-row page as one block, while still
// packing rows together so ClickHouse receives batches rather than tiny parts.
pub(super) const APPEND_BATCH_TARGET_BYTES: usize = 1024 * 1024;
const WAIT_END: (&str, &str) = ("wait_end_of_query", "1");

pub(super) struct AppendBatch {
    pub(super) snapshot_indices: Vec<usize>,
    pub(super) body: String,
}

impl HistorySnapshot {
    /// List responses only, after read_snapshots verifies scope and hash. Old
    /// exports may have lost the transient hints before freezing the payload,
    /// but retain the observation selected by request, key and cluster.
    pub(crate) fn into_list_payload(self, scope: &HistoryScope) -> Option<Value> {
        let mut payload = self.payload?;
        let context = &payload["session_context"];
        let execution = &self.read_model["execution"];
        let structure = &self.read_model["structure"];
        if context.get("captured").is_none()
            && context["association"] == "confirmed"
            && context["session_id"]
                .as_str()
                .is_some_and(|id| !id.is_empty())
            && context["semantics_source"] == "declared"
            && matches!(self.identity.source.as_str(), "native" | "archive")
            && payload["request_id"] == self.identity.request_id.to_string()
            && payload["created_at"] == self.identity.created_at
            && payload["credential_identity"]["key_id"] == self.identity.key_id.to_string()
            && execution["source"] == "declared"
            && structure["source"] == "client_protocol"
            && let Some(id) = structure["session_id"].as_str()
            && let Some(source) = execution["labels"]["mtc_session_identity_source"].as_str()
            && let Some(captured) = crate::model::CapturedRequestSessionIdentity::from_observation(
                id.to_owned(),
                source.to_owned(),
            )
        {
            payload["session_context"]["captured"] = serde_json::json!(captured);
        }
        if matches!(scope, HistoryScope::Key { .. }) {
            payload["credential_identity"] = Value::Null;
        }
        Some(payload)
    }
}

// JSONEachRow may quote 64-bit integers. Parse only declared integer fields;
// numeric-looking identities and snapshot strings must remain byte-for-byte intact.
#[derive(Deserialize)]
#[serde(untagged)]
enum Integer<T> {
    Number(T),
    Quoted(String),
}

impl<T: std::str::FromStr> Integer<T> {
    fn decode<E: serde::de::Error>(self) -> Result<T, E> {
        match self {
            Self::Number(value) => Ok(value),
            Self::Quoted(value) => value.parse().map_err(|_| E::custom("invalid integer")),
        }
    }
}

pub(super) fn integer<'de, D, T>(input: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de> + std::str::FromStr,
{
    Integer::<T>::deserialize(input)?.decode()
}

pub(super) fn nullable_integer<'de, D: Deserializer<'de>>(
    input: D,
) -> Result<Option<i64>, D::Error> {
    Option::<Integer<i64>>::deserialize(input)?
        .map(Integer::decode)
        .transpose()
}

#[derive(Clone)]
pub struct ClickHouse {
    client: Arc<dyn HttpClientSource>,
    endpoint: reqwest::Url,
    database: String,
    user: String,
    password: String,
}

impl ClickHouse {
    pub fn from_env(client: impl HttpClientSource + 'static) -> Result<Option<Self>, HistoryError> {
        Self::from_env_role(client, "WRITER")
    }

    pub fn reader_from_env(
        client: impl HttpClientSource + 'static,
    ) -> Result<Option<Self>, HistoryError> {
        Self::from_env_role(client, "READER")
    }

    pub(crate) fn from_env_role(
        client: impl HttpClientSource + 'static,
        role: &str,
    ) -> Result<Option<Self>, HistoryError> {
        let Ok(endpoint) = std::env::var("MTC_REQUEST_HISTORY_URL") else {
            return Ok(None);
        };
        Self::new(
            client,
            &endpoint,
            std::env::var("MTC_REQUEST_HISTORY_DATABASE").unwrap_or_else(|_| "default".into()),
            std::env::var(format!("MTC_REQUEST_HISTORY_{role}_USER"))
                .or_else(|_| std::env::var("MTC_REQUEST_HISTORY_USER"))
                .unwrap_or_else(|_| "default".into()),
            std::env::var(format!("MTC_REQUEST_HISTORY_{role}_PASSWORD"))
                .or_else(|_| std::env::var("MTC_REQUEST_HISTORY_PASSWORD"))
                .unwrap_or_default(),
        )
        .map(Some)
    }

    pub fn new(
        client: impl HttpClientSource + 'static,
        endpoint: &str,
        database: String,
        user: String,
        password: String,
    ) -> Result<Self, HistoryError> {
        let endpoint =
            reqwest::Url::parse(endpoint).map_err(|_| HistoryError::Invalid("ClickHouse URL"))?;
        if !matches!(endpoint.scheme(), "http" | "https")
            || endpoint.host_str().is_none()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
        {
            return Err(HistoryError::Invalid("ClickHouse HTTP(S) URL"));
        }
        Ok(Self {
            client: Arc::new(client),
            endpoint,
            database,
            user,
            password,
        })
    }

    pub(super) fn read_url_bytes(&self, query: &BoundQuery) -> usize {
        let mut url = self.endpoint.clone();
        {
            let mut pairs = url.query_pairs_mut();
            for (name, value) in &query.parameters {
                pairs.append_pair(name, value);
            }
            pairs.append_pair(WAIT_END.0, WAIT_END.1);
        }
        url.as_str().len()
    }

    async fn execute(
        &self,
        query: BoundQuery,
        data: Option<String>,
    ) -> Result<reqwest::Response, HistoryError> {
        let mut parameters = query.parameters;
        // HTTP buffering is independent of the settings locked by readonly=1.
        parameters.push((WAIT_END.0.into(), WAIT_END.1.into()));
        let body = match data {
            Some(data) => {
                parameters.extend([
                    ("query".into(), query.sql),
                    ("async_insert".into(), "0".into()),
                ]);
                data
            }
            None => query.sql,
        };
        let response = self
            .client
            .http_client(ClientOptions::default())
            .map_err(|_| HistoryError::Unavailable)?
            .post(self.endpoint.clone())
            .basic_auth(&self.user, Some(&self.password))
            .header("X-ClickHouse-Database", &self.database)
            .query(&parameters)
            .body(body)
            .send()
            .await
            .map_err(|_| HistoryError::Unavailable)?;
        if !response.status().is_success()
            || response
                .headers()
                .get("X-ClickHouse-Exception-Code")
                .is_some_and(|value| value.as_bytes() != b"0")
        {
            return Err(HistoryError::Rejected {
                status: response.status().as_u16(),
                code: response
                    .headers()
                    .get("X-ClickHouse-Exception-Code")
                    .and_then(|value| value.to_str().ok())
                    .and_then(|value| value.parse().ok()),
            });
        }
        Ok(response)
    }

    // Only proof SELECTs opt in. A 745 rejects the individual HTTP query at
    // admission; never replay an insert, the whole proof, or an online read.
    pub(super) async fn maintenance_rows<Row: DeserializeOwned>(
        &self,
        query: BoundQuery,
    ) -> Result<Vec<Row>, HistoryError> {
        for delay_ms in [100, 300, 600] {
            match self.rows(query.clone()).await {
                Err(HistoryError::Rejected {
                    code: Some(745), ..
                }) => {
                    tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
                }
                result => return result,
            }
        }
        self.rows(query).await
    }

    pub(crate) async fn rows<Row: DeserializeOwned>(
        &self,
        query: BoundQuery,
    ) -> Result<Vec<Row>, HistoryError> {
        let mut rows = Vec::new();
        self.visit_rows(query, |row| {
            rows.push(row);
            Ok(())
        })
        .await?;
        Ok(rows)
    }

    pub(super) async fn visit_rows<Row: DeserializeOwned>(
        &self,
        query: BoundQuery,
        mut visit: impl FnMut(Row) -> Result<(), HistoryError>,
    ) -> Result<(), HistoryError> {
        let exact = query.sql.contains("ifNull(session_id, concat('unlinked:'");
        let mut response = self.execute(query, None).await?;
        if let Some(summary) = response.headers().get("X-ClickHouse-Summary")
            && let Ok(report) = serde_json::from_slice::<serde_json::Value>(summary.as_bytes())
        {
            eprintln!(
                "SUMMARY_CH exact={} read_rows={} read_bytes={} result_rows={}",
                exact, report["read_rows"], report["read_bytes"], report["result_rows"]
            );
        }
        let mut delivered = 0_usize;
        let mut pending = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| HistoryError::Unavailable)?
        {
            pending.extend_from_slice(&chunk);
            let mut consumed = 0;
            for (index, byte) in pending.iter().enumerate() {
                if *byte == b'\n' {
                    if index > consumed {
                        visit(serde_json::from_slice(&pending[consumed..index])?)?;
                        delivered += 1;
                    }
                    consumed = index + 1;
                }
            }
            pending.drain(..consumed);
        }
        if !pending.is_empty() {
            visit(serde_json::from_slice(&pending)?)?;
            delivered += 1;
        }
        eprintln!("SUMMARY_CH_WIRE exact={exact} delivered={delivered}");
        Ok(())
    }

    pub async fn initialize(&self) -> Result<(), HistoryError> {
        let response = self
            .execute(BoundQuery::new(super::SCHEMA), None)
            .await?
            .bytes()
            .await
            .map_err(|_| HistoryError::Unavailable)?;
        if !response.iter().all(u8::is_ascii_whitespace) {
            return Err(HistoryError::Unavailable);
        }
        for column in [
            "stats_filter_cost_micros Nullable(Int64)",
            "stats_model String",
            "stats_protocol LowCardinality(String)",
            "stats_error_code Nullable(String)",
            "stats_upstream_account_id Nullable(UUID)",
            "stats_route_id Nullable(UUID)",
            "stats_duration_ms Nullable(Int64)",
        ] {
            let response = self
                .execute(
                    BoundQuery::new(&format!(
                        "ALTER TABLE request_history_v1 ADD COLUMN IF NOT EXISTS {column}"
                    )),
                    None,
                )
                .await?
                .bytes()
                .await
                .map_err(|_| HistoryError::Unavailable)?;
            if !response.iter().all(u8::is_ascii_whitespace) {
                return Err(HistoryError::Unavailable);
            }
        }
        Ok(())
    }

    pub async fn append(&self, snapshots: &[HistorySnapshot]) -> Result<(), HistoryError> {
        for batch in Self::prepare_append(snapshots)? {
            self.append_prepared(batch).await?;
        }
        Ok(())
    }

    /// Encode and validate one complete page once, then split it into bounded
    /// JSONEachRow requests. Validation covers the whole page before any write;
    /// exact duplicate rows are sent once, while conflicts are still rejected.
    pub(super) fn prepare_append(
        snapshots: &[HistorySnapshot],
    ) -> Result<Vec<AppendBatch>, HistoryError> {
        let mut batches: Vec<AppendBatch> = Vec::new();
        let mut body = String::new();
        let mut current_indices = Vec::new();
        let mut identities = std::collections::BTreeMap::<_, (String, usize)>::new();
        for (snapshot_index, snapshot) in snapshots.iter().enumerate() {
            if snapshot.revision <= 0 {
                return Err(HistoryError::Invalid("durable revision is required"));
            }
            let identity = (
                snapshot.identity.source.clone(),
                snapshot.identity.request_id,
                snapshot.revision,
            );
            let row = snapshot.row()?;
            let hash = row["snapshot_hash"]
                .as_str()
                .ok_or(HistoryError::Mismatch)?;
            if let Some((prior, batch_index)) = identities.get(&identity) {
                if prior != hash {
                    return Err(HistoryError::Mismatch);
                }
                if *batch_index == batches.len() {
                    current_indices.push(snapshot_index);
                } else {
                    batches[*batch_index].snapshot_indices.push(snapshot_index);
                }
                continue;
            }
            let mut line = serde_json::to_string(&row)?;
            line.push('\n');
            // A single oversized row remains its own request; smaller rows are
            // packed up to the target so ClickHouse does not receive per-row parts.
            if !body.is_empty() && body.len() + line.len() > APPEND_BATCH_TARGET_BYTES {
                batches.push(AppendBatch {
                    snapshot_indices: std::mem::take(&mut current_indices),
                    body: std::mem::take(&mut body),
                });
            }
            let batch_index = batches.len();
            body.push_str(&line);
            current_indices.push(snapshot_index);
            identities.insert(identity, (hash.to_owned(), batch_index));
        }
        if !body.is_empty() {
            batches.push(AppendBatch {
                snapshot_indices: current_indices,
                body,
            });
        }
        Ok(batches)
    }

    pub(super) async fn append_prepared(
        &self,
        batch: AppendBatch,
    ) -> Result<Vec<usize>, HistoryError> {
        let AppendBatch {
            snapshot_indices,
            body,
        } = batch;
        if body.is_empty() {
            return Ok(snapshot_indices);
        }
        let response = self
            .execute(
                BoundQuery::new("INSERT INTO request_history_v1 FORMAT JSONEachRow"),
                Some(body),
            )
            .await?
            .bytes()
            .await
            .map_err(|_| HistoryError::Unavailable)?;
        if !response.iter().all(u8::is_ascii_whitespace) {
            return Err(HistoryError::Unavailable);
        }
        Ok(snapshot_indices)
    }

    /// Maintenance proof lookup by the entire physical identity. Unlike public
    /// request lookup this includes events and cannot conflate source variants.
    #[cfg(test)]
    pub(crate) async fn baseline_snapshot(
        &self,
        identity: &super::HistoryIdentity,
    ) -> Result<Option<HistorySnapshot>, HistoryError> {
        Ok(self
            .baseline_snapshots(std::slice::from_ref(identity))
            .await?
            .pop()
            .flatten())
    }

    /// Independently read the exact native revision already acknowledged by
    /// delivery. Acknowledgement alone is not proof that the fact is readable.
    pub(crate) async fn read_retirement_statistics(
        &self,
        identity: &super::HistoryIdentity,
        acknowledged_revision: i64,
        acknowledged_hash: &str,
    ) -> Result<Option<HistorySnapshot>, HistoryError> {
        let snapshot = self
            .baseline_snapshots(std::slice::from_ref(identity))
            .await?
            .pop()
            .flatten();
        let Some(snapshot) = snapshot else {
            return Ok(None);
        };
        if &snapshot.identity != identity
            || snapshot.revision != acknowledged_revision
            || snapshot.statistics.is_none()
            || super::canonical_hash(&snapshot)? != acknowledged_hash
        {
            return Ok(None);
        }
        Ok(Some(snapshot))
    }

    /// One authorized physical-identity query for a complete maintenance page.
    pub(crate) async fn baseline_snapshots(
        &self,
        identities: &[super::HistoryIdentity],
    ) -> Result<Vec<Option<HistorySnapshot>>, HistoryError> {
        if identities.is_empty() {
            return Ok(Vec::new());
        }
        #[derive(serde::Deserialize)]
        struct Stored {
            tenant_id: uuid::Uuid,
            key_id: uuid::Uuid,
            request_id: uuid::Uuid,
            source: String,
            physical_created_at: String,
            snapshot: String,
            snapshot_hash: String,
        }
        let mut query = BoundQuery::new("");
        let mut clauses = Vec::with_capacity(identities.len());
        for identity in identities {
            let tenant = query.bind(identity.tenant_id, "UUID");
            let key = query.bind(identity.key_id, "UUID");
            let request = query.bind(identity.request_id, "UUID");
            let source = query.bind(&identity.source, "String");
            let created = query.bind(identity.created_at, "Int64");
            clauses.push(format!("(tenant_id={tenant} AND key_id={key} AND request_id={request} AND source={source} AND created_at={created})"));
        }
        // All five identity fields are sorting keys, so PREWHERE cannot
        // discard a newer revision before FINAL resolves the winner.
        query.sql = format!(
            "SELECT tenant_id,key_id,request_id,source,toString(created_at) AS physical_created_at,snapshot,snapshot_hash FROM request_history_v1 FINAL PREWHERE {} FORMAT JSONEachRow",
            clauses.join(" OR ")
        );
        let rows = self.maintenance_rows::<Stored>(query).await?;
        let mut result = vec![None; identities.len()];
        for row in rows {
            let snapshot: HistorySnapshot = serde_json::from_str(&row.snapshot)?;
            let physical = super::HistoryIdentity {
                tenant_id: row.tenant_id,
                key_id: row.key_id,
                request_id: row.request_id,
                source: row.source,
                created_at: row
                    .physical_created_at
                    .parse()
                    .map_err(|_| HistoryError::Mismatch)?,
            };
            if physical != snapshot.identity {
                return Err(HistoryError::Mismatch);
            }
            let position = identities
                .iter()
                .position(|identity| *identity == snapshot.identity)
                .ok_or(HistoryError::Mismatch)?;
            if result[position].is_some() || super::canonical_hash(&snapshot)? != row.snapshot_hash
            {
                return Err(HistoryError::Mismatch);
            }
            result[position] = Some(snapshot);
        }
        Ok(result)
    }

    pub async fn snapshots(
        &self,
        query: &HistoryQuery,
    ) -> Result<Vec<HistorySnapshot>, HistoryError> {
        self.read_snapshots(query, false).await
    }

    pub(crate) async fn read_snapshots(
        &self,
        query: &HistoryQuery,
        statistics: bool,
    ) -> Result<Vec<HistorySnapshot>, HistoryError> {
        #[derive(serde::Deserialize)]
        struct Stored {
            snapshot: String,
            snapshot_hash: String,
        }
        let mut sql = query.list_sql()?;
        if statistics {
            sql.sql = sql
                .sql
                .replace("filter_status", "stats_status")
                .replace("filter_cost_micros", "stats_filter_cost_micros");
            for dimension in [
                "model",
                "protocol",
                "error_code",
                "upstream_account_id",
                "route_id",
                "duration_ms",
            ] {
                sql.sql = sql.sql.replace(dimension, &format!("stats_{dimension}"));
            }
        }
        self.rows::<Stored>(sql)
            .await?
            .into_iter()
            .map(|row| {
                let snapshot: HistorySnapshot = serde_json::from_str(&row.snapshot)?;
                let allowed = match query.scope {
                    HistoryScope::EmptyTenant => false,
                    HistoryScope::Key { tenant_id, key_id } => {
                        snapshot.identity.tenant_id == tenant_id
                            && snapshot.identity.key_id == key_id
                    }
                    HistoryScope::Tenant(tenant_id) => snapshot.identity.tenant_id == tenant_id,
                    HistoryScope::GlobalOperator => true,
                };
                if !allowed || super::canonical_hash(&snapshot)? != row.snapshot_hash {
                    return Err(HistoryError::Mismatch);
                }
                Ok(snapshot)
            })
            .collect()
    }

    pub async fn list(&self, query: &HistoryQuery) -> Result<HistoryPage, HistoryError> {
        let mut snapshots = self.snapshots(query).await?;
        let has_more = snapshots.len() > query.limit;
        snapshots.truncate(query.limit);
        let next_cursor = if has_more {
            snapshots.last().map(|snapshot| HistoryCursor {
                before_created_at: snapshot.identity.created_at,
                before_id: snapshot.identity.request_id,
            })
        } else {
            None
        };
        let requests = snapshots
            .into_iter()
            .filter_map(|snapshot| snapshot.into_list_payload(&query.scope))
            .collect();
        Ok(HistoryPage {
            requests,
            next_cursor,
        })
    }

    pub(crate) async fn event_snapshots(
        &self,
        scope: HistoryScope,
        after: i64,
        after_id: Option<uuid::Uuid>,
        limit: usize,
    ) -> Result<Vec<HistorySnapshot>, HistoryError> {
        #[derive(serde::Deserialize)]
        struct Stored {
            snapshot: String,
            snapshot_hash: String,
        }
        let query = HistoryQuery {
            scope: scope.clone(),
            from_created_at: None,
            to_created_at: None,
            cursor: None,
            limit,
            predicates: vec![],
        };
        let mut sql = query.latest()?;
        let at = sql.bind(after, "Int64");
        let id = sql.bind(
            after_id.map(|v| v.to_string()).unwrap_or_default(),
            "String",
        );
        let size = sql.bind(limit, "UInt64");
        sql.sql = format!(
            "SELECT snapshot, snapshot_hash FROM ({}) WHERE source = 'event' AND (created_at, toString(request_id)) > ({at}, {id}) ORDER BY created_at, toString(request_id) LIMIT {size} FORMAT JSONEachRow",
            sql.sql
        );
        self.rows::<Stored>(sql)
            .await?
            .into_iter()
            .map(|row| {
                let snapshot: HistorySnapshot = serde_json::from_str(&row.snapshot)?;
                let allowed = match scope {
                    HistoryScope::EmptyTenant => false,
                    HistoryScope::Key { tenant_id, key_id } => {
                        snapshot.identity.tenant_id == tenant_id
                            && snapshot.identity.key_id == key_id
                    }
                    HistoryScope::Tenant(tenant_id) => snapshot.identity.tenant_id == tenant_id,
                    HistoryScope::GlobalOperator => true,
                };
                if !allowed
                    || snapshot.identity.source != "event"
                    || super::canonical_hash(&snapshot)? != row.snapshot_hash
                {
                    return Err(HistoryError::Mismatch);
                }
                Ok(snapshot)
            })
            .collect()
    }

    pub(crate) async fn events(
        &self,
        scope: HistoryScope,
        after: i64,
        after_id: Option<uuid::Uuid>,
        limit: usize,
    ) -> Result<Vec<crate::model::RequestEventView>, HistoryError> {
        self.event_snapshots(scope, after, after_id, limit)
            .await?
            .into_iter()
            .map(|snapshot| {
                Ok(serde_json::from_value(
                    snapshot.payload.ok_or(HistoryError::Mismatch)?,
                )?)
            })
            .collect()
    }

    pub(crate) async fn request_snapshot(
        &self,
        scope: HistoryScope,
        request_id: uuid::Uuid,
    ) -> Result<Option<HistorySnapshot>, HistoryError> {
        let query = HistoryQuery {
            scope,
            from_created_at: None,
            to_created_at: None,
            cursor: None,
            limit: 1,
            predicates: vec![super::HistoryPredicate {
                dimension: super::Dimension::RequestId,
                comparison: super::Comparison::Equals,
                value: super::PredicateValue::Uuid(request_id),
            }],
        };
        Ok(self.snapshots(&query).await?.into_iter().next())
    }

    pub(crate) async fn egress_summary(
        &self,
        scope: HistoryScope,
        start: i64,
        end: i64,
    ) -> Result<Vec<crate::db::egress::RequestEgressSummary>, HistoryError> {
        use crate::db::egress::{RequestEgressAttempt, RequestEgressSummary};
        let query = HistoryQuery {
            scope,
            from_created_at: None,
            to_created_at: None,
            cursor: None,
            limit: 500,
            predicates: vec![],
        };
        let mut groups = std::collections::BTreeMap::<String, RequestEgressSummary>::new();
        self.scan(query, |snapshot| {
            let attempts: Vec<RequestEgressAttempt> =
                serde_json::from_value(snapshot.read_model["egress_attempts"].clone())?;
            for attempt in attempts
                .into_iter()
                .filter(|a| a.observed_at >= start && a.observed_at < end)
            {
                let key = serde_json::to_string(&attempt.selected)?;
                let group = groups.entry(key).or_insert_with(|| RequestEgressSummary {
                    selected: attempt.selected.clone(),
                    recorded_attempts: 0,
                    completed_attempts: 0,
                    final_response_attempts: 0,
                    request_known_attempts: 0,
                    response_known_attempts: 0,
                    request_payload_bytes: None,
                    response_payload_bytes: None,
                    measurement_basis: "application_payload_estimate",
                    wire_bytes: None,
                    supplier_billed_bytes: None,
                });
                group.recorded_attempts += 1;
                group.completed_attempts += i64::from(attempt.completed);
                group.final_response_attempts += i64::from(attempt.final_response);
                if let Some(bytes) = attempt.request_payload_bytes {
                    group.request_known_attempts += 1;
                    group.request_payload_bytes =
                        Some(group.request_payload_bytes.unwrap_or_default() + bytes);
                }
                if let Some(bytes) = attempt.response_payload_bytes {
                    group.response_known_attempts += 1;
                    group.response_payload_bytes =
                        Some(group.response_payload_bytes.unwrap_or_default() + bytes);
                }
            }
            Ok(())
        })
        .await?;
        Ok(groups.into_values().collect())
    }

    pub async fn daily(&self, query: &HistoryQuery) -> Result<Vec<DailyBucket>, HistoryError> {
        self.rows(query.daily_sql()?).await
    }
}
