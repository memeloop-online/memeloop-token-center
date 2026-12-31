//! Request-history half of PR699's analysis interface. The session owner keeps
//! identity authorization, relationship expansion and timezone validation.
use super::*;
use ::time::{Date, Month};
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

#[derive(serde::Deserialize, Serialize)]
pub(crate) struct ThreadUsage {
    pub explicit_session_id: String,
    pub key_id: Uuid,
    #[serde(deserialize_with = "super::clickhouse::integer")]
    pub clusters: i64,
    #[serde(deserialize_with = "super::clickhouse::integer")]
    pub observed_requests: i64,
    #[serde(deserialize_with = "super::clickhouse::integer")]
    pub failed_unknown_requests: i64,
    #[serde(deserialize_with = "super::clickhouse::nullable_integer")]
    pub last_activity_at: Option<i64>,
    #[serde(deserialize_with = "super::clickhouse::integer")]
    pub requests: i64,
    #[serde(deserialize_with = "super::clickhouse::integer")]
    pub input_tokens: i64,
    #[serde(deserialize_with = "super::clickhouse::integer")]
    pub output_tokens: i64,
    #[serde(deserialize_with = "super::clickhouse::integer")]
    pub cached_input_tokens: i64,
    #[serde(deserialize_with = "super::clickhouse::integer")]
    pub cache_write_tokens: i64,
}

#[derive(Default, Serialize)]
struct TaskUsage {
    requests: i64,
    input_tokens: i64,
    output_tokens: i64,
    cached_input_tokens: i64,
    cache_write_tokens: i64,
    request_duration_sum_ms: i64,
    unknown_cost_requests: i64,
    costs: BTreeMap<String, i64>,
}
impl TaskUsage {
    fn add(&mut self, snapshot: &HistorySnapshot) {
        let fact = &snapshot.read_model["fact"];
        let payload = snapshot.payload.as_ref().unwrap_or(&Value::Null);
        let source = if fact.is_object() { fact } else { payload };
        self.requests += 1;
        self.input_tokens += source["input_tokens"].as_i64().unwrap_or_default();
        self.output_tokens += source["output_tokens"].as_i64().unwrap_or_default();
        self.cached_input_tokens += source["cached_input_tokens"].as_i64().unwrap_or_default();
        self.cache_write_tokens += source["cache_write_tokens"].as_i64().unwrap_or_default();
        self.request_duration_sum_ms += source["duration_ms"].as_i64().unwrap_or_default();
        if let Some((currency, cost)) = fact["currency"]
            .as_str()
            .filter(|c| !c.is_empty())
            .zip(fact["cost_micros"].as_i64())
        {
            *self.costs.entry(currency.into()).or_default() += cost;
        } else {
            self.unknown_cost_requests += 1;
        }
    }
}

impl ClickHouse {
    pub(crate) async fn thread_usage(
        &self,
        tenant: Uuid,
        key: Option<Uuid>,
        threads: &[&String],
    ) -> Result<Vec<ThreadUsage>, HistoryError> {
        let mut sql = HistoryQuery {
            scope: key.map_or(HistoryScope::Tenant(tenant), |key_id| HistoryScope::Key {
                tenant_id: tenant,
                key_id,
            }),
            from_created_at: None,
            to_created_at: None,
            cursor: None,
            limit: 500,
            predicates: vec![],
        }
        .latest()?;
        let ids_index = sql.parameters.len();
        let ids = sql.bind("[]", "String");
        let sources = sql.bind(
            serde_json::to_string(&crate::conversation::THREAD_ID_SOURCES)?,
            "String",
        );
        // Membership and accounting can both change between revisions. A
        // projected operational failure alone can already have a zero fact.
        // Older snapshots conflate different unknown reasons: require proof.
        sql.sql = format!(
            "SELECT explicit_session_id, key_id, uniqExact(session_id) AS clusters,
                    count() AS observed_requests,
                    countIf(NOT settled AND failed_unknown) AS failed_unknown_requests,
                    if(countIf(settled)=0,NULL,maxIf(created_at,settled)) AS last_activity_at,
                    countIf(settled) AS requests,
                    sumIf(JSONExtractInt(fact,'input_tokens'),settled) AS input_tokens,
                    sumIf(JSONExtractInt(fact,'output_tokens'),settled) AS output_tokens,
                    sumIf(JSONExtractInt(fact,'cached_input_tokens'),settled) AS cached_input_tokens,
                    sumIf(JSONExtractInt(fact,'cache_write_tokens'),settled) AS cache_write_tokens
             FROM (
                 SELECT key_id, session_id, created_at, JSONExtractString(snapshot,'read_model','structure','session_id') AS explicit_session_id,
                        source='native' AND filter_status='error' AND settlement_state='unknown'
                        AND JSONExtractBool(snapshot,'read_model','failed_unknown') AS failed_unknown,
                        JSONExtractRaw(snapshot,'read_model','fact') AS fact,
                        source='native' AND JSONExtractBool(fact,'settled_fact')
                        AND JSONExtract(snapshot,'payload','completed_at','Nullable(Int64)') IS NOT NULL
                        AND (settlement_state='applied' OR JSONExtractRaw(snapshot,'payload','operational_terminal') IN ('','null'))
                        AND NOT (
                            (ifNull(h.input_tokens,0)>0 OR ifNull(h.output_tokens,0)>0 OR ifNull(h.filter_cost_micros,0)>0)
                            AND JSONExtractInt(fact,'input_tokens')=0 AND JSONExtractInt(fact,'output_tokens')=0
                            AND JSONExtractInt(fact,'cost_micros')=0
                        )
                        AS settled
                 FROM ({}) AS h WHERE source IN ('native','archive') AND session_id IS NOT NULL
                   AND JSONExtractString(snapshot,'read_model','execution','source')='declared'
                   AND JSONExtractString(snapshot,'read_model','execution','labels','mtc_session_identity_source')
                       IN (SELECT arrayJoin(JSONExtract({sources},'Array(String)')))
             ) WHERE explicit_session_id IN (SELECT arrayJoin(JSONExtract({ids},'Array(String)')))
             GROUP BY explicit_session_id, key_id ORDER BY explicit_session_id, key_id FORMAT JSONEachRow",
            sql.sql
        );
        // http::Uri stores offsets below u16::MAX. Reserve the endpoint, all
        // other query parameters and both encoded array brackets. The caller
        // has already deduplicated and ordered the IDs across the whole set.
        let budget = (u16::MAX as usize - 1).saturating_sub(self.read_url_bytes(&sql));
        let mut usage = Vec::new();
        let mut start = 0;
        let mut bytes = 0;
        for (index, id) in threads.iter().enumerate() {
            let encoded =
                url::form_urlencoded::byte_serialize(serde_json::to_string(id)?.as_bytes())
                    .map(str::len)
                    .sum::<usize>();
            if encoded > budget {
                return Err(HistoryError::Invalid("thread query URL"));
            }
            if index > start && bytes + "%2C".len() + encoded > budget {
                let mut batch = sql.clone();
                batch.parameters[ids_index].1 = serde_json::to_string(&threads[start..index])?;
                usage.extend(self.rows::<ThreadUsage>(batch).await?);
                start = index;
                bytes = 0;
            }
            bytes += encoded + if index > start { "%2C".len() } else { 0 };
        }
        if start < threads.len() {
            sql.parameters[ids_index].1 = serde_json::to_string(&threads[start..])?;
            usage.extend(self.rows::<ThreadUsage>(sql).await?);
        }
        Ok(usage)
    }

    /// Input is the exact, already-authorized union produced by PR699. Empty
    /// selection stays empty. There is no credential-wide unlinked fallback.
    pub async fn session_task_activity(
        &self,
        tenant: Uuid,
        selected: &[(Uuid, Uuid)],
        timezone: &str,
        offset_minutes: Option<i32>,
    ) -> Result<Value, HistoryError> {
        if tenant.is_nil() || offset_minutes.is_some_and(|v| !(-840..=840).contains(&v)) {
            return Err(HistoryError::Invalid("session task identity or offset"));
        }
        if timezone.is_empty()
            || (offset_minutes.is_some() && !matches!(timezone, "UTC" | "Etc/UTC"))
        {
            return Err(HistoryError::Invalid("session task timezone"));
        }
        let selected = selected.iter().copied().collect::<BTreeSet<_>>();
        let mut total = TaskUsage::default();
        let mut daily = BTreeMap::<i64, (i64, TaskUsage)>::new();
        let mut first = None::<i64>;
        let mut last = None::<i64>;
        for (key_id, session_id) in selected {
            let mut query = HistoryQuery {
                scope: HistoryScope::Key {
                    tenant_id: tenant,
                    key_id,
                },
                from_created_at: None,
                to_created_at: None,
                cursor: None,
                limit: 500,
                predicates: vec![
                    HistoryPredicate {
                        dimension: Dimension::SessionId,
                        comparison: Comparison::Equals,
                        value: PredicateValue::Text(session_id.to_string()),
                    },
                    HistoryPredicate {
                        dimension: Dimension::Source,
                        comparison: Comparison::NotEquals,
                        value: PredicateValue::Text("generation".into()),
                    },
                ],
            };
            loop {
                #[derive(serde::Deserialize)]
                struct Zoned {
                    snapshot: String,
                    snapshot_hash: String,
                    local_date: String,
                    #[serde(deserialize_with = "super::clickhouse::integer")]
                    day_start_at: i64,
                }
                let mut sql = query.list_sql()?;
                let zone = sql.bind(timezone, "String");
                let (date, start) = if let Some(offset) = offset_minutes {
                    let offset = sql.bind(offset, "Int32");
                    let shifted =
                        format!("addMinutes(fromUnixTimestamp64Milli(created_at,'UTC'),{offset})");
                    (
                        format!("formatDateTime({shifted},'%F','UTC')"),
                        format!(
                            "toUnixTimestamp64Milli(subtractMinutes(toDateTime64(toStartOfDay({shifted}),3,'UTC'),{offset}))"
                        ),
                    )
                } else {
                    (
                        format!(
                            "formatDateTime(fromUnixTimestamp64Milli(created_at), '%F', {zone})"
                        ),
                        format!(
                            "toUnixTimestamp64Milli(toDateTime64(toStartOfDay(fromUnixTimestamp64Milli(created_at),{zone}),3,{zone}))"
                        ),
                    )
                };
                sql.sql=sql.sql.replacen("SELECT snapshot, snapshot_hash",&format!("SELECT snapshot, snapshot_hash, {date} AS local_date, {start} AS day_start_at"),1);
                let mut page = self.rows::<Zoned>(sql).await?;
                page.truncate(query.limit);
                if page.is_empty() {
                    break;
                }
                for row in page {
                    let snapshot: HistorySnapshot = serde_json::from_str(&row.snapshot)?;
                    if canonical_hash(&snapshot)? != row.snapshot_hash
                        || snapshot.identity.tenant_id != tenant
                        || snapshot.identity.key_id != key_id
                    {
                        return Err(HistoryError::Mismatch);
                    }
                    query.cursor = Some(HistoryCursor {
                        before_created_at: snapshot.identity.created_at,
                        before_id: snapshot.identity.request_id,
                    });
                    if snapshot.identity.source != "archive"
                        && (!snapshot.read_model["fact"].is_object()
                            || snapshot.read_model["fact"]["settled_fact"] == false)
                    {
                        continue;
                    }
                    let date = Date::parse(
                        &row.local_date,
                        ::time::macros::format_description!("[year]-[month]-[day]"),
                    )
                    .map_err(|_| HistoryError::Mismatch)?;
                    let day = (date
                        - Date::from_calendar_date(1970, Month::January, 1)
                            .expect("Unix epoch date"))
                    .whole_days();
                    let at = snapshot.identity.created_at;
                    first = Some(first.map_or(at, |v| v.min(at)));
                    last = Some(last.map_or(at, |v| v.max(at)));
                    total.add(&snapshot);
                    daily
                        .entry(day)
                        .or_insert_with(|| (row.day_start_at, TaskUsage::default()))
                        .1
                        .add(&snapshot);
                }
            }
        }
        let span = daily
            .first_key_value()
            .zip(daily.last_key_value())
            .map_or(0, |((a, _), (b, _))| b - a + 1);
        Ok(
            json!({"first_request_at":first,"last_request_at":last,"calendar_span_days":span,"active_days":daily.len(),"totals":total,
            "daily":daily.into_iter().map(|(day,(start,usage))|json!({"day_bucket":day,"day_start_at":start,"usage":usage})).collect::<Vec<_>>(),
            "coverage":"completed_request_facts_and_archive_only"}),
        )
    }
}
