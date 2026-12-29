use super::*;

mod archive;
pub(crate) use archive::{ArchiveEventAcceptance, ArchiveEventTransition, FrozenArchiveEvents};

pub(super) async fn locked_capture_mode(tx: &mut Transaction<'_, Any>) -> Result<String, AppError> {
    let sql = if tx.as_mut().backend_name() == "PostgreSQL" {
        "SELECT mode FROM request_history_state WHERE id=1 FOR SHARE"
    } else {
        "SELECT mode FROM request_history_state WHERE id=1"
    };
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .fetch_one(&mut **tx)
        .await?)
}

/// The exact event row prepared before taking the global commit-order cursor.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub(crate) struct EventDraft {
    pub event_id: String,
    pub tenant_id: String,
    pub key_id: String,
    pub request_id: String,
    pub event_at: i64,
    pub event_kind: String,
    pub protocol: String,
    pub model: String,
    #[serde(default)]
    pub status_code: Option<i64>,
    #[serde(default)]
    pub duration_ms: Option<i64>,
    pub input_tokens: i64,
    pub output_tokens: i64,
    pub cost_micros: i64,
    #[serde(default)]
    pub error_code: Option<String>,
}

impl EventDraft {
    /// A newly admitted proxy has no terminal/usage/session facts yet. Freeze
    /// its wire view from admission inputs, without consulting partitioned
    /// history, generation jobs, archive spools or the egress read model.
    pub(crate) fn prepare_proxy_start(
        self,
        mode: &str,
        upstream_account_id: Option<Uuid>,
        route_id: Option<Uuid>,
        upstream_model: Option<&str>,
        credential_identity: Option<crate::model::RequestCredentialIdentityView>,
    ) -> Result<PreparedEventCapture, AppError> {
        use crate::model::{
            RequestArchiveState, RequestBillingView, RequestEventView, RequestLifecycleState,
            RequestSessionContext, RequestUsageView,
        };
        if mode == "off" {
            return Ok(PreparedEventCapture {
                draft: self,
                capture: None,
            });
        }
        let key_id = parse_uuid(self.key_id.clone())?;
        if credential_identity
            .as_ref()
            .is_some_and(|identity| identity.key_id != key_id)
        {
            return Err(AppError::storage("started_duty_envelope"));
        }
        let view = RequestEventView {
            event_id: Uuid::nil(),
            request_id: parse_uuid(self.request_id.clone())?,
            key_id,
            event_at: self.event_at,
            created_at: Some(self.event_at),
            event_kind: self.event_kind.clone(),
            protocol: self.protocol.clone(),
            model: self.model.clone(),
            upstream_account_id,
            route_id,
            upstream_model: upstream_model.map(str::to_owned),
            lifecycle_state: RequestLifecycleState::Pending,
            archive_state: RequestArchiveState::Capturing,
            credential_identity,
            session_context: Some(RequestSessionContext::unlinked(None)),
            usage: RequestUsageView {
                tokens: None,
                generation: None,
            },
            billing: RequestBillingView {
                billable: true,
                cost: None,
                currency: None,
            },
            cost: "0".into(),
            input_tokens: 0,
            output_tokens: 0,
            cached_input_tokens: 0,
            cache_write_tokens: 0,
            currency: None,
            status_code: None,
            duration_ms: None,
            first_output_ms: None,
            generation_duration_ms: None,
            completed_at: None,
            source_completed_at: None,
            usage_basis: None,
            operational_terminal: None,
            egress: None,
            compaction: None,
            error_code: None,
            terminal_cause_code: None,
            in_flight_stage: None,
            supplier_error: None,
        };
        let payload = serde_json::to_value(view)
            .map_err(|_| AppError::storage("history_envelope_serialization"))?;
        let identity = serde_json::json!({"tenant_id":self.tenant_id,"request_id":self.request_id,"source":"native"});
        Ok(PreparedEventCapture {
            draft: self,
            capture: Some((payload, identity)),
        })
    }

    pub const VALUES_SQL: &'static str = "SELECT CAST($1 AS TEXT) AS event_id, CAST($2 AS TEXT) AS tenant_id, CAST($3 AS TEXT) AS key_id, CAST($4 AS TEXT) AS request_id, CAST($5 AS BIGINT) AS event_at, CAST($6 AS TEXT) AS event_kind, CAST($7 AS TEXT) AS protocol, CAST($8 AS TEXT) AS model, CAST($9 AS BIGINT) AS status_code, CAST($10 AS BIGINT) AS duration_ms, CAST($11 AS BIGINT) AS input_tokens, CAST($12 AS BIGINT) AS output_tokens, CAST($13 AS BIGINT) AS cost_micros, CAST($14 AS TEXT) AS error_code";

    pub fn from_row(row: &AnyRow) -> Result<Self, AppError> {
        serde_json::from_value(original_row(row)?)
            .map_err(|_| AppError::storage("history_envelope_serialization"))
    }

    pub fn bind<'q>(
        &'q self,
        query: sqlx::query::Query<'q, Any, sqlx::any::AnyArguments>,
    ) -> sqlx::query::Query<'q, Any, sqlx::any::AnyArguments> {
        query
            .bind(&self.event_id)
            .bind(&self.tenant_id)
            .bind(&self.key_id)
            .bind(&self.request_id)
            .bind(self.event_at)
            .bind(&self.event_kind)
            .bind(&self.protocol)
            .bind(&self.model)
            .bind(self.status_code)
            .bind(self.duration_ms)
            .bind(self.input_tokens)
            .bind(self.output_tokens)
            .bind(self.cost_micros)
            .bind(&self.error_code)
    }

    pub async fn prepare(
        self,
        tx: &mut Transaction<'_, Any>,
    ) -> Result<PreparedEventCapture, AppError> {
        let mode = locked_capture_mode(tx).await?;
        if mode == "off" {
            return Ok(PreparedEventCapture {
                draft: self,
                capture: None,
            });
        }
        let (payload, source) = Database::history_draft_event_in_transaction(tx, &self).await?;
        let archive_identity = serde_json::json!({"tenant_id":self.tenant_id,"request_id":self.request_id,"source":source});
        Ok(PreparedEventCapture {
            draft: self,
            capture: Some((
                serde_json::to_value(payload)
                    .map_err(|_| AppError::storage("history_envelope_serialization"))?,
                archive_identity,
            )),
        })
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct PreparedEventCapture {
    draft: EventDraft,
    capture: Option<(Value, Value)>,
}

#[derive(Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum TerminalEventAuthority {
    #[default]
    Operational,
    Settled,
}

/// The minimum material needed to resume an accepted terminal event.
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct FrozenOperationalEvents {
    version: u8,
    mode: String,
    #[serde(default)]
    authority: TerminalEventAuthority,
    #[serde(default)]
    follows_operational: bool,
    started: Option<PreparedEventCapture>,
    finished: PreparedEventCapture,
}

/// Valid only within the transaction holding the history state share lock.
pub(crate) struct LockedEventMode {
    captures: bool,
}

/// Validate and assemble the whole delivery before trying the global cursor.
pub(crate) struct PreparedDelivery {
    first: Option<PreparedEventCapture>,
    second: Option<PreparedEventCapture>,
    first_at: i64,
    second_at: i64,
}

impl PreparedDelivery {
    pub(crate) async fn try_publish(self, tx: &mut Transaction<'_, Any>) -> Result<bool, AppError> {
        if !crate::db::requests::try_request_event_cursor(tx).await? {
            return Ok(false);
        }
        PreparedEventCapture::insert_pair_after_lock(
            tx,
            self.first,
            self.second,
            self.first_at,
            self.second_at,
            true,
        )
        .await?;
        Ok(true)
    }
}

impl FrozenOperationalEvents {
    pub(crate) async fn try_lock_mode(
        tx: &mut Transaction<'_, Any>,
    ) -> Result<Option<LockedEventMode>, AppError> {
        if tx.as_mut().backend_name() != "PostgreSQL" {
            return Ok(Some(LockedEventMode {
                captures: locked_capture_mode(tx).await? != "off",
            }));
        }
        match sqlx::query_scalar::<_, String>(
            "SELECT mode FROM request_history_state WHERE id=1 FOR SHARE NOWAIT",
        )
        .fetch_one(&mut **tx)
        .await
        {
            Ok(mode) => Ok(Some(LockedEventMode {
                captures: mode != "off",
            })),
            Err(sqlx::Error::Database(error)) if error.code().as_deref() == Some("55P03") => {
                Ok(None)
            }
            Err(error) => Err(error.into()),
        }
    }

    pub(crate) async fn freeze(
        tx: &mut Transaction<'_, Any>,
        started: Option<PreparedEventCapture>,
        finished: PreparedEventCapture,
    ) -> Result<String, AppError> {
        Self::freeze_as(
            tx,
            started,
            finished,
            TerminalEventAuthority::Operational,
            false,
        )
        .await
    }

    pub(crate) async fn freeze_as(
        tx: &mut Transaction<'_, Any>,
        started: Option<PreparedEventCapture>,
        finished: PreparedEventCapture,
        authority: TerminalEventAuthority,
        follows_operational: bool,
    ) -> Result<String, AppError> {
        let frozen = Self {
            version: 1,
            authority,
            follows_operational,
            mode: locked_capture_mode(tx).await?,
            started,
            finished,
        };
        serde_json::to_string(&frozen)
            .map_err(|_| AppError::storage("history_operational_event_envelope"))
    }

    pub(crate) fn follows_operational(envelope: &str) -> Result<bool, AppError> {
        let frozen: Self = serde_json::from_str(envelope)
            .map_err(|_| AppError::storage("history_operational_event_envelope"))?;
        Ok(frozen.follows_operational)
    }

    pub(crate) fn prepare_delivery(
        mode: &LockedEventMode,
        envelope: &str,
        identity: (&str, &str, &str),
        authority: TerminalEventAuthority,
    ) -> Result<PreparedDelivery, AppError> {
        let frozen: Self = serde_json::from_str(envelope)
            .map_err(|_| AppError::storage("history_operational_event_envelope"))?;
        let captures = match frozen.mode.as_str() {
            "off" => false,
            "shadow" | "clickhouse" => true,
            _ => return Err(AppError::storage("history_operational_event_envelope")),
        };
        let matches = |prepared: &PreparedEventCapture, kind: &str| {
            let draft = &prepared.draft;
            (
                draft.tenant_id.as_str(),
                draft.key_id.as_str(),
                draft.request_id.as_str(),
            ) == identity
                && draft.event_kind == kind
                && (if kind == "started" || authority == TerminalEventAuthority::Operational {
                    draft.input_tokens == 0 && draft.output_tokens == 0 && draft.cost_micros == 0
                } else {
                    draft.input_tokens >= 0 && draft.output_tokens >= 0 && draft.cost_micros >= 0
                })
                && prepared.capture.is_some() == captures
                && if kind == "started" {
                    draft.status_code.is_none()
                        && draft.duration_ms.is_none()
                        && draft.error_code.is_none()
                } else {
                    draft
                        .status_code
                        .is_some_and(|status| (200..=599).contains(&status))
                        && draft.duration_ms.is_some_and(|duration| duration >= 0)
                }
        };
        if frozen.version != 1
            || frozen.authority != authority
            || !matches(&frozen.finished, "finished")
            || frozen.started.as_ref().is_some_and(|started| {
                !matches(started, "started")
                    || started.draft.event_at > frozen.finished.draft.event_at
            })
        {
            return Err(AppError::storage("history_operational_event_envelope"));
        }
        if mode.captures != captures {
            return Err(AppError::storage("history_event_capture_mode_changed"));
        }
        let event_at = frozen.finished.draft.event_at;
        Ok(PreparedDelivery {
            first: frozen.started,
            second: Some(frozen.finished),
            first_at: event_at,
            second_at: event_at,
        })
    }
}

/// At most one admission and one terminal event can be pending on a job.
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct FrozenGenerationEvents {
    version: u8,
    captures: bool,
    started: Option<PreparedEventCapture>,
    finished: Option<PreparedEventCapture>,
}

impl FrozenGenerationEvents {
    pub(crate) async fn append(
        tx: &mut Transaction<'_, Any>,
        previous: Option<&str>,
        next: PreparedEventCapture,
        identity: (&str, &str, &str),
    ) -> Result<String, AppError> {
        let captures = locked_capture_mode(tx).await? != "off";
        let mut batch = match previous {
            Some(json) => Self::decode(json, identity, captures)?,
            None => Self {
                version: 1,
                captures,
                started: None,
                finished: None,
            },
        };
        match next.draft.event_kind.as_str() {
            "started" if previous.is_none() => batch.started = Some(next),
            "finished" if batch.finished.is_none() => batch.finished = Some(next),
            _ => return Err(AppError::storage("history_generation_event_order")),
        }
        batch.validate(identity, captures)?;
        serde_json::to_string(&batch)
            .map_err(|_| AppError::storage("history_generation_event_envelope"))
    }

    fn decode(json: &str, identity: (&str, &str, &str), captures: bool) -> Result<Self, AppError> {
        let batch: Self = serde_json::from_str(json)
            .map_err(|_| AppError::storage("history_generation_event_envelope"))?;
        batch.validate(identity, captures)?;
        Ok(batch)
    }

    fn validate(&self, identity: (&str, &str, &str), captures: bool) -> Result<(), AppError> {
        if self.version != 1
            || self.captures != captures
            || (self.started.is_none() && self.finished.is_none())
        {
            return Err(AppError::storage("history_generation_event_envelope"));
        }
        for (prepared, kind) in [
            (self.started.as_ref(), "started"),
            (self.finished.as_ref(), "finished"),
        ] {
            let Some(prepared) = prepared else {
                continue;
            };
            let event = &prepared.draft;
            let shape = if kind == "started" {
                event.status_code.is_none()
                    && event.duration_ms.is_none()
                    && event.error_code.is_none()
                    && event.cost_micros == 0
            } else {
                event
                    .status_code
                    .is_some_and(|code| (200..=599).contains(&code))
                    && event.duration_ms.is_some_and(|ms| ms >= 0)
                    && event.cost_micros >= 0
            };
            if (
                event.tenant_id.as_str(),
                event.key_id.as_str(),
                event.request_id.as_str(),
            ) != identity
                || event.protocol != "generation"
                || event.event_kind != kind
                || event.input_tokens != 0
                || event.output_tokens != 0
                || prepared.capture.is_some() != captures
                || !shape
            {
                return Err(AppError::storage("history_generation_event_envelope"));
            }
        }
        Ok(())
    }

    pub(crate) fn prepare_delivery(
        mode: &LockedEventMode,
        json: &str,
        identity: (&str, &str, &str),
    ) -> Result<PreparedDelivery, AppError> {
        let batch = Self::decode(json, identity, mode.captures)?;
        let first_at = batch
            .started
            .as_ref()
            .map_or(0, |event| event.draft.event_at);
        let second_at = batch
            .finished
            .as_ref()
            .map_or(0, |event| event.draft.event_at);
        Ok(PreparedDelivery {
            first: batch.started,
            second: batch.finished,
            first_at,
            second_at,
        })
    }
}

impl PreparedEventCapture {
    /// Only for a duty just taken in this transaction: started_duty::take
    /// fences frozen off-mode drafts and fresh drafts lock mode in prepare().
    pub(crate) async fn try_publish_taken_start(
        tx: &mut Transaction<'_, Any>,
        prepared: Option<Self>,
    ) -> Result<bool, AppError> {
        let Some(start) = prepared else {
            // A consumed legacy duty can still need its deletion committed.
            return Ok(true);
        };
        if !crate::db::requests::try_request_event_cursor(tx).await? {
            return Ok(false);
        }
        let now = unix_millis();
        Self::insert_pair_after_lock(tx, None, Some(start), now, now, false).await?;
        Ok(true)
    }

    pub(crate) fn publication_inputs(&self) -> (&EventDraft, bool) {
        (&self.draft, self.capture.is_some())
    }

    /// Fence a frozen off-mode draft before its caller takes the global cursor.
    pub(crate) async fn lock_publication_mode(
        &self,
        tx: &mut Transaction<'_, Any>,
    ) -> Result<(), AppError> {
        if self.capture.is_none() && locked_capture_mode(tx).await? != "off" {
            return Err(AppError::storage("history_event_capture_mode_changed"));
        }
        Ok(())
    }

    pub async fn publish(
        tx: &mut Transaction<'_, Any>,
        prepared: Option<Self>,
        now: i64,
    ) -> Result<u64, AppError> {
        Self::publish_pair(tx, None, prepared, now, now)
            .await
            .map(|(_, second)| second)
    }

    pub async fn publish_pair(
        tx: &mut Transaction<'_, Any>,
        first: Option<Self>,
        second: Option<Self>,
        first_now: i64,
        second_now: i64,
    ) -> Result<(u64, u64), AppError> {
        EventPublication::new(tx)
            .publish_pair(first, second, first_now, second_now)
            .await
    }
}

/// Projectors must check predecessors *after* taking the cursor. Keep the
/// successful acquisition with the same transaction until the pair is sent.
pub(in crate::db) struct EventPublication<'a, 'c> {
    tx: &'a mut Transaction<'c, Any>,
    locked: bool,
}

impl<'a, 'c> EventPublication<'a, 'c> {
    pub(in crate::db) fn new(tx: &'a mut Transaction<'c, Any>) -> Self {
        Self { tx, locked: false }
    }

    pub(in crate::db) fn transaction(&mut self) -> &mut Transaction<'c, Any> {
        self.tx
    }

    pub(in crate::db) async fn try_lock(&mut self) -> Result<bool, AppError> {
        self.locked = crate::db::requests::try_request_event_cursor(self.tx).await?;
        Ok(self.locked)
    }

    pub(in crate::db) async fn lock(&mut self) -> Result<(), sqlx::Error> {
        if !self.locked {
            crate::db::requests::lock_request_event_cursor(self.tx).await?;
            self.locked = true;
        }
        Ok(())
    }

    pub(in crate::db) async fn publish_pair(
        mut self,
        first: Option<PreparedEventCapture>,
        second: Option<PreparedEventCapture>,
        first_now: i64,
        second_now: i64,
    ) -> Result<(u64, u64), AppError> {
        if first.is_none() && second.is_none() {
            return Ok((0, 0));
        }
        // Always validate moved off-mode drafts, including on a prelocked
        // projector. Ordinary publication still checks before taking the cursor.
        if first
            .iter()
            .chain(second.iter())
            .any(|prepared| prepared.capture.is_none())
            && locked_capture_mode(self.tx).await? != "off"
        {
            return Err(AppError::storage("history_event_capture_mode_changed"));
        }
        self.lock().await?;
        PreparedEventCapture::insert_pair_after_lock(
            self.tx, first, second, first_now, second_now, false,
        )
        .await
    }
}

impl PreparedEventCapture {
    async fn insert_pair_after_lock(
        tx: &mut Transaction<'_, Any>,
        first: Option<Self>,
        second: Option<Self>,
        first_now: i64,
        second_now: i64,
        require_capture_revision: bool,
    ) -> Result<(u64, u64), AppError> {
        let mut inserted = [0, 0];
        let mut previous = None;
        for (position, (prepared, now)) in [(first, first_now), (second, second_now)]
            .into_iter()
            .enumerate()
        {
            let Some(prepared) = prepared else { continue };
            let mut cursor =
                crate::db::requests::request_event_candidate_after_lock(tx, now, previous.take())
                    .await?;
            prepared
                .insert(tx, &mut cursor, require_capture_revision)
                .await?;
            previous = Some(cursor);
            inserted[position] = 1;
        }
        Ok((inserted[0], inserted[1]))
    }
    async fn insert(
        mut self,
        tx: &mut Transaction<'_, Any>,
        cursor: &mut super::super::RequestEventCursor,
        require_capture_revision: bool,
    ) -> Result<(), AppError> {
        let postgres = tx.as_mut().backend_name() == "PostgreSQL";
        loop {
            self.draft.event_id.clone_from(&cursor.event_id);
            self.draft.event_at = cursor.event_at;
            if postgres {
                // Only a successful locator claim can feed the event insert.
                // A suppressed event must fail, not retry with a leaked locator.
                let row = self.draft.bind(sqlx::query(
                    "WITH claimed AS (
                        INSERT INTO request_event_locators (id,created_at,tenant_id,key_id,request_id)
                        VALUES ($1,$5,$2,$3,$4) ON CONFLICT(id) DO NOTHING RETURNING 1
                     ), inserted AS (
                        INSERT INTO request_events (event_id,tenant_id,key_id,request_id,event_at,event_kind,protocol,model,status_code,duration_ms,input_tokens,output_tokens,cost_micros,error_code)
                        SELECT $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14 FROM claimed RETURNING 1
                     ) SELECT EXISTS(SELECT FROM claimed), EXISTS(SELECT FROM inserted)"
                )).fetch_one(&mut **tx).await?;
                if row.try_get::<bool, _>(0)? {
                    if !row.try_get::<bool, _>(1)? {
                        return Err(AppError::storage("history_event_insert_missing"));
                    }
                    break;
                }
            } else if cursor
                .claim(
                    tx,
                    &self.draft.tenant_id,
                    &self.draft.key_id,
                    &self.draft.request_id,
                )
                .await?
            {
                self.draft.bind(sqlx::query("INSERT INTO request_events (event_id,tenant_id,key_id,request_id,event_at,event_kind,protocol,model,status_code,duration_ms,input_tokens,output_tokens,cost_micros,error_code) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)"))
                    .execute(&mut **tx).await?;
                break;
            }
            cursor.advance()?;
        }
        // prepare() fixes the history mode in this write transaction (PG row
        // share lock / SQLite write serialization). Off-mode event triggers
        // do not enqueue an export. Do not touch the export relation while
        // holding the cross-tenant commit-order cursor for an ordinary SSE row.
        let Some((mut payload, archive_identity)) = self.capture else {
            return Ok(());
        };
        if let Some(payload) = payload.as_object_mut() {
            payload.insert(
                "event_id".into(),
                Value::String(self.draft.event_id.clone()),
            );
            payload.insert("event_at".into(), self.draft.event_at.into());
        }
        let identity = crate::request_history::HistoryIdentity {
            source: "event".into(),
            request_id: parse_uuid(self.draft.event_id.clone())?,
            tenant_id: parse_uuid(self.draft.tenant_id.clone())?,
            key_id: parse_uuid(self.draft.key_id.clone())?,
            created_at: self.draft.event_at,
        };
        // json! serializes interpolated Values recursively. Move the frozen
        // trees into their original positions instead of copying them here.
        let mut envelope = serde_json::json!({
            "originals":{"event":self.draft},"version":1,"source":"event","revision":null,
            "request_id":identity.request_id,"tenant_id":identity.tenant_id,"key_id":identity.key_id,
            "created_at":identity.created_at,"payload":null,"read_model":null,"statistics":null,
            "filter_cost_micros":null,"archive_identity":null
        });
        envelope["payload"] = payload;
        envelope["archive_identity"] = archive_identity;
        if postgres {
            return insert_postgres_capture(tx, &identity, &envelope, require_capture_revision)
                .await;
        }
        let revision: Option<i64> = sqlx::query_scalar(EVENT_REVISION)
            .bind(&self.draft.event_id)
            .bind(self.draft.event_at)
            .fetch_optional(&mut **tx)
            .await?;
        let Some(revision) = revision else {
            return missing_revision(require_capture_revision);
        };
        envelope["revision"] = revision.into();
        insert_envelope_in_transaction(tx, &identity, revision, &envelope).await
    }
}

const EVENT_REVISION: &str = "SELECT revision FROM request_history_export WHERE source='event' AND request_id=$1 AND created_at=$2 AND EXISTS(SELECT 1 FROM request_history_state WHERE id=1 AND mode<>'off')";

fn missing_revision(required: bool) -> Result<(), AppError> {
    if required {
        return Err(AppError::storage(
            "history_operational_event_revision_missing",
        ));
    }
    Ok(())
}

// The AFTER trigger's export is visible in the statement following the event.
// Pass only its revision through the CTEs, never materialize the snapshot twice.
static PG_CAPTURE: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    let owner = identity_upsert_sql("SELECT 'event',$1,$3,$4,$2,revision FROM exported");
    let frozen = immutable_envelope_insert_from(
        "SELECT revision,'event',$1,$3,$4,$2,concat($5::text,revision::text,$6::text)
         FROM exported WHERE EXISTS (SELECT FROM owned)",
    );
    format!(
        "WITH exported AS ({EVENT_REVISION}),
              owned AS ({owner} RETURNING 1),
              frozen AS ({frozen} RETURNING 1)
         SELECT (SELECT revision FROM exported), EXISTS(SELECT FROM owned), EXISTS(SELECT FROM frozen)"
    )
});

async fn insert_postgres_capture(
    tx: &mut Transaction<'_, Any>,
    identity: &crate::request_history::HistoryIdentity,
    envelope: &Value,
    required: bool,
) -> Result<(), AppError> {
    let (bytes, split) = revision_parts(envelope)
        .map_err(|_| AppError::storage("history_envelope_serialization"))?;
    let (before, after) = bytes.split_at(split);
    let (exported, owned, frozen): (Option<i64>, bool, bool) =
        sqlx::query_as(sqlx::AssertSqlSafe(PG_CAPTURE.as_str()))
            .bind(identity.request_id.to_string())
            .bind(identity.created_at)
            .bind(identity.tenant_id.to_string())
            .bind(identity.key_id.to_string())
            .bind(before)
            .bind(after)
            .fetch_one(&mut **tx)
            .await?;
    let Some(revision) = exported else {
        return missing_revision(required);
    };
    if !owned {
        return Err(AppError::storage("history_identity_changed"));
    }
    if !frozen {
        verify_envelope_retry(
            tx,
            identity,
            revision,
            &format!("{before}{revision}{after}"),
        )
        .await?;
    }
    Ok(())
}

// Preserve serde_json's exact key order and escaping. Split structurally at
// the top-level revision, even if nested payloads contain identical keys.
fn revision_parts(envelope: &Value) -> serde_json::Result<(String, usize)> {
    let mut bytes = vec![b'{'];
    let mut split = None;
    for (index, (key, value)) in envelope
        .as_object()
        .expect("event envelope")
        .iter()
        .enumerate()
    {
        if index != 0 {
            bytes.push(b',');
        }
        serde_json::to_writer(&mut bytes, key)?;
        bytes.push(b':');
        if key == "revision" {
            split = Some(bytes.len());
        } else {
            serde_json::to_writer(&mut bytes, value)?;
        }
    }
    bytes.push(b'}');
    Ok((
        String::from_utf8(bytes).expect("JSON is UTF-8"),
        split.expect("event revision"),
    ))
}

#[cfg(test)]
mod tests;
