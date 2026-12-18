//! Host execution of signed amount-window mappings. No supplier-specific
//! destinations, credentials, or reset schedules belong here.
use super::*;
use crate::plugin::provider_forward::QuotaWindows;

fn amount(value: &Value) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| value.as_str()?.parse().ok())
        .filter(|value| value.is_finite() && *value >= 0.0)
}

fn integer(value: &Value) -> Option<i64> {
    value
        .as_i64()
        .or_else(|| value.as_str()?.parse().ok())
        .filter(|value| *value >= 0)
}

fn absolute_millis(value: &Value) -> Option<i64> {
    normalize::timestamp(value).or_else(|| {
        let value = integer(value)?;
        if value >= 100_000_000_000 {
            Some(value)
        } else {
            value.checked_mul(1000)
        }
    })
}

impl QuotaWindows {
    pub(super) fn decode(
        &self,
        payload: &Value,
        now: i64,
        source: &'static str,
    ) -> Result<Vec<QuotaWindow>, &'static str> {
        let mut rows = Vec::new();
        if let Some(limits) = payload.get(self.windows.as_str()) {
            let limits = limits.as_array().ok_or("quota_invalid_payload")?;
            if limits.len() > 32 {
                return Err("quota_too_many_windows");
            }
            for (index, item) in limits.iter().enumerate() {
                rows.push(self.row(format!("limit-{index}"), item, now, source)?);
            }
        }
        if let Some(usage) = payload.get(self.summary.as_str()) {
            rows.push(self.row("summary".into(), usage, now, source)?);
        }
        if rows.is_empty() {
            return Err("quota_invalid_payload");
        }
        Ok(rows)
    }

    fn row(
        &self,
        mut id: String,
        item: &Value,
        now: i64,
        source: &'static str,
    ) -> Result<QuotaWindow, &'static str> {
        let detail = item.get(self.detail.as_str()).unwrap_or(item);
        if !detail.is_object() {
            return Err("quota_invalid_payload");
        }
        let limit = amount(&detail["limit"]);
        let mut used = amount(&detail["used"]);
        let mut remaining = amount(&detail["remaining"]);
        if used.is_none() {
            used = limit
                .zip(remaining)
                .filter(|(limit, remaining)| remaining <= limit)
                .map(|(limit, remaining)| limit - remaining);
        }
        if remaining.is_none() {
            remaining = limit.zip(used).map(|(limit, used)| (limit - used).max(0.0));
        }
        let used_percent = used
            .zip(limit)
            .filter(|(_, limit)| *limit > 0.0)
            .map(|(used, limit)| used / limit * 100.0)
            .filter(|value| value.is_finite());
        let absolute = ["reset_at", "resetAt", "reset_time", "resetTime"]
            .iter()
            .find_map(|key| absolute_millis(&detail[*key]));
        let relative = ["reset_in", "resetIn", "ttl"].iter().find_map(|key| {
            integer(&detail[*key])
                .and_then(|value| value.checked_mul(1000))
                .and_then(|value| now.checked_add(value))
        });
        let mut labels = ["name", "title", "scope"]
            .into_iter()
            .flat_map(|key| [&item[key], &detail[key]])
            .filter_map(Value::as_str)
            .filter(|s| !s.trim().is_empty() && s.len() <= 160 && !s.chars().any(char::is_control));
        let matches = |aliases: &[String]| {
            labels.clone().any(|s| {
                aliases
                    .iter()
                    .any(|alias| s.trim().eq_ignore_ascii_case(alias))
            })
        };
        let metadata = [&item["window"], item, detail];
        let raw_unit = metadata.iter().find_map(|value| value.get("timeUnit"));
        let raw_duration = metadata.iter().find_map(|value| value.get("duration"));
        let duration = raw_duration.and_then(integer).filter(|value| *value > 0);
        let unit = raw_unit
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_ascii_uppercase();
        let unit = unit.strip_prefix("TIME_UNIT_").unwrap_or(&unit);
        let multiplier = match unit {
            "" if raw_unit.is_none() => Some(self.duration_unit_seconds),
            "SECOND" | "SECONDS" => Some(1),
            "MINUTE" | "MINUTES" => Some(60),
            "HOUR" | "HOURS" => Some(3600),
            "DAY" | "DAYS" => Some(86400),
            "WEEK" | "WEEKS" => Some(604800),
            _ => None,
        };
        // A distinct scope is not proof of an account-wide allowance.
        let scope = if self.account_wide_totals
            && [item, detail]
                .iter()
                .filter_map(|value| value.get("scope"))
                .all(|value| {
                    value.as_str().is_some_and(|scope| {
                        self.total_labels
                            .iter()
                            .chain(&self.calendar_month_labels)
                            .any(|label| scope.trim().eq_ignore_ascii_case(label))
                    })
                }) {
            "account:"
        } else {
            ""
        };
        let period_seconds = if matches!(unit, "MONTH" | "MONTHS") && duration == Some(1)
            || raw_duration.is_none() && raw_unit.is_none() && matches(&self.calendar_month_labels)
        {
            id = format!("calendar_month:{scope}{id}");
            None
        } else if raw_duration.is_none() && raw_unit.is_none() && matches(&self.total_labels) {
            id = format!("total:{scope}{id}");
            None
        } else if id == "summary" && raw_duration.is_none() && raw_unit.is_none() {
            Some(self.summary_seconds)
        } else {
            duration
                .zip(multiplier)
                .and_then(|(n, scale)| n.checked_mul(scale))
        };
        Ok(QuotaWindow {
            label: labels.next().unwrap_or(&id).to_owned(),
            id,
            used_percent,
            used,
            remaining,
            limit,
            unit: None,
            reset_at: absolute.or(relative),
            period_seconds,
            source,
            reset_is_estimated: absolute.is_none() && relative.is_some(),
            allowed: None,
            // A zero balance is evidence even when the supplier omits the
            // denominator. A positive balance is not permission to execute.
            limit_reached: (remaining == Some(0.0)
                || used_percent.is_some_and(|used| used >= 100.0))
            .then_some(true),
        })
    }
}
