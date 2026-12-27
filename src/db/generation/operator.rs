use super::super::*;
use super::jobs::{JOB_COLUMNS, generation_job_view};

fn operator_job_query(filter: &'static str) -> String {
    format!(
        "SELECT {JOB_COLUMNS}, j.key_id, t.external_id AS tenant_external_id,
                COALESCE(k.alias, '__retired_credential__') AS key_alias,
                COALESCE(k.currency, facts.currency, '') AS currency
           FROM generation_jobs j
           JOIN tenants t ON t.id = j.tenant_id
      LEFT JOIN key_records k ON k.id = j.key_id AND k.tenant_id = j.tenant_id
      LEFT JOIN generation_stats_facts facts ON facts.job_id = j.id
            AND facts.tenant_id = j.tenant_id AND facts.key_id = j.key_id
          {filter}"
    )
}

impl Database {
    pub async fn operator_generation_jobs(
        &self,
        tenant_external_id: Option<&str>,
        limit: i64,
    ) -> Result<Vec<OperatorGenerationJobView>, AppError> {
        let sql = operator_job_query(if tenant_external_id.is_some() {
            "WHERE t.external_id = $1 ORDER BY j.created_at DESC, j.id DESC LIMIT $2"
        } else {
            "ORDER BY j.created_at DESC, j.id DESC LIMIT $1"
        });
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
        if let Some(tenant) = tenant_external_id {
            query = query.bind(tenant);
        }
        let rows = query.bind(limit).fetch_all(&self.pool).await?;
        rows.into_iter().map(operator_generation_job_view).collect()
    }

    pub async fn operator_generation_job(
        &self,
        tenant_external_id: Option<&str>,
        job_id: Uuid,
    ) -> Result<OperatorGenerationJobView, AppError> {
        let sql = operator_job_query(if tenant_external_id.is_some() {
            "WHERE j.id = $1 AND t.external_id = $2"
        } else {
            "WHERE j.id = $1"
        });
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(job_id.to_string());
        if let Some(tenant) = tenant_external_id {
            query = query.bind(tenant);
        }
        let row = query
            .fetch_optional(&self.pool)
            .await?
            .ok_or(AppError::NotFound)?;
        operator_generation_job_view(row)
    }
}

fn operator_generation_job_view(row: AnyRow) -> Result<OperatorGenerationJobView, AppError> {
    let tenant_external_id = row.try_get("tenant_external_id")?;
    let key_id = parse_uuid(row.try_get("key_id")?)?;
    let key_alias = row.try_get("key_alias")?;
    let currency = row.try_get("currency")?;
    Ok(OperatorGenerationJobView {
        job: generation_job_view(row)?,
        tenant_external_id,
        key_id,
        key_alias,
        currency,
    })
}
