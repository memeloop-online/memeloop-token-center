use super::*;

pub(crate) const CONFIG_KEY: &str = "model_catalog_binding";

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogRefresh {
    pub(crate) provider_id: String,
    api_version: CatalogRefreshVersion,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
enum CatalogRefreshVersion {
    #[serde(rename = "model-catalog-refresh-v1")]
    V1,
}

mod bindings {
    wasmtime::component::bindgen!({
        world: "upstream-read-plugin",
        path: "wit/upstream-read",
    });
}

mod quota {
    wasmtime::component::bindgen!({
        world: "period-usage-plugin",
        path: "wit/upstream-read",
    });
}

#[cfg(test)]
pub(crate) use quota::exports::memeloop::upstream_read::period_usage::Window;
pub(crate) use quota::exports::memeloop::upstream_read::period_usage::{Evidence, Source, Usage};

#[derive(Clone)]
pub(super) struct Prepared {
    catalog: bindings::UpstreamReadPluginPre<StoreLimits>,
    period_usage: Option<quota::PeriodUsagePluginPre<StoreLimits>>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct UpstreamReadContribution {
    pub drivers: Vec<String>,
    pub operations: Vec<Operation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connect: Option<ConnectRead>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ConnectRead {
    pub source_import: crate::oauth::SourceImport,
    pub protocol: String,
    pub catalog_path: String,
    pub usage_path: String,
    pub plan_path: String,
    pub headers: BTreeMap<String, String>,
    pub fields: ReadFields,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ReadFields {
    pub models: u32,
    pub model_id: u32,
    pub plan: u32,
    pub plan_name: u32,
    pub plan_end: u32,
    pub period_end: u32,
    pub usage: u32,
    pub amounts: Vec<u32>,
    pub percentages: Vec<u32>,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Operation {
    ModelCatalog,
    PeriodUsage,
}

impl UpstreamReadContribution {
    pub(crate) fn period_usage(&self) -> bool {
        self.operations == [Operation::ModelCatalog, Operation::PeriodUsage]
    }
}

pub(super) fn validate(manifest: &PluginManifest) -> Result<(), AppError> {
    let contributions = &manifest.contributions;
    if contributions
        .providers
        .iter()
        .any(|p| p.id == crate::oauth::LEGACY_READ_DRIVER)
        && contributions
            .upstream_read
            .as_ref()
            .is_none_or(|read| read.connect.is_none())
    {
        return Err(AppError::BadRequest(
            "legacy read accounts require a verified read provider".into(),
        ));
    }
    if let Some(refresh) = &contributions.model_catalog_refresh {
        let driver = &refresh.provider_id;
        let native = contributions
            .provider_forward
            .as_ref()
            .is_some_and(|forward| {
                &forward.provider_id == driver
                    && contributions
                        .managed_oauth_refresh
                        .iter()
                        .any(|recipe| &recipe.provider_id == driver)
            });
        let component = manifest.wasm.is_some()
            && contributions
                .providers
                .iter()
                .any(|provider| &provider.id == driver && provider.component_adapter.is_some());
        if !native && !component {
            return Err(AppError::BadRequest(
                "catalog refresh requires a matching managed or component provider".into(),
            ));
        }
    }
    let Some(contribution) = &manifest.contributions.upstream_read else {
        return Ok(());
    };
    if manifest.wit_version != "0.3.0"
        || manifest.wasm.is_none()
        || !manifest.capabilities.is_empty()
        || contribution.drivers.is_empty()
        || contribution.drivers.len() > 32
        || contribution
            .drivers
            .iter()
            .any(|driver| !safe_plugin_token(driver, MAX_PLUGIN_ID_BYTES))
        || contribution.drivers.iter().collect::<BTreeSet<_>>().len() != contribution.drivers.len()
        || !(contribution.operations == [Operation::ModelCatalog] || contribution.period_usage())
        || contribution.connect.is_some() != contribution.period_usage()
    {
        return Err(AppError::BadRequest(
            "invalid upstream read contribution".into(),
        ));
    }
    if let Some(rpc) = &contribution.connect {
        let invalid = || AppError::BadRequest("invalid Connect read provider".into());
        let [provider] = contributions.providers.as_slice() else {
            return Err(invalid());
        };
        let origin = provider
            .config_schema
            .pointer("/properties/base_url/const")
            .and_then(Value::as_str)
            .ok_or_else(invalid)?;
        let endpoint = reqwest::Url::parse(origin).map_err(|_| invalid())?;
        if contribution.drivers != [provider.id.as_str()]
            || !rpc.source_import.valid(provider)
            || rpc
                .fields
                .amounts
                .iter()
                .any(|field| rpc.fields.percentages.contains(field))
            || provider.component_adapter.is_some()
            || provider.generation_adapter.is_some()
            || provider.oauth_adapter.as_ref().is_none_or(|oauth| {
                oauth.flow_kind != crate::provider::OAuthFlowKind::PollingPkce
                    || oauth
                        .polling
                        .as_ref()
                        .is_none_or(|wire| !wire.valid() || wire.identity_fields.is_empty())
                    || [&oauth.login_url, &oauth.poll_url, &oauth.refresh_url]
                        .iter()
                        .any(|raw| {
                            !reqwest::Url::parse(raw).is_ok_and(|url| {
                                url.scheme() == "https"
                                    && url.query().is_none()
                                    && url.as_str() == raw.as_str()
                            })
                        })
                    || !oauth.refresh_url.starts_with(&format!("{origin}/"))
                    || !oauth.poll_url.starts_with(&format!("{origin}/"))
            })
            || endpoint.scheme() != "https"
            || endpoint.origin().ascii_serialization() != origin
            || rpc.protocol.is_empty()
            || !rpc
                .protocol
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
            || [&rpc.catalog_path, &rpc.usage_path, &rpc.plan_path]
                .iter()
                .any(|path| {
                    let parts: Vec<_> = path.split('/').collect();
                    parts.len() != 3
                        || !parts[0].is_empty()
                        || parts[1..].iter().any(|part| {
                            part.is_empty()
                                || part.starts_with('.')
                                || !part
                                    .bytes()
                                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_'))
                        })
                })
            || rpc
                .headers
                .keys()
                .any(|key| !key.starts_with("x-") || key == "x-request-id")
            || validate_provider_headers(&rpc.headers, true).is_err()
        {
            return Err(invalid());
        }
    }
    Ok(())
}

pub(super) fn prepare(
    engine: &Engine,
    manifest: &PluginManifest,
    component: Option<&Component>,
) -> Result<Option<Prepared>, AppError> {
    let Some(read) = &manifest.contributions.upstream_read else {
        return Ok(None);
    };
    fn invalid<T>(_: T) -> AppError {
        AppError::BadRequest("incompatible upstream read ABI".into())
    }
    let component = component.ok_or_else(|| {
        AppError::BadRequest("upstream read contribution requires a component".into())
    })?;
    let pre = Linker::<StoreLimits>::new(engine)
        .instantiate_pre(component)
        .map_err(invalid)?;
    let period_usage = read
        .period_usage()
        .then(|| quota::PeriodUsagePluginPre::new(pre.clone()))
        .transpose()
        .map_err(invalid)?;
    Ok(Some(Prepared {
        catalog: bindings::UpstreamReadPluginPre::new(pre).map_err(invalid)?,
        period_usage,
    }))
}

impl PluginRuntime {
    fn read_component(
        &self,
        package: &str,
        driver: &str,
    ) -> Result<(&Prepared, Store<StoreLimits>), &'static str> {
        let plugin = self
            .plugins
            .iter()
            .find(|plugin| {
                plugin.manifest.id == package
                    && plugin
                        .manifest
                        .contributions
                        .upstream_read
                        .as_ref()
                        .is_some_and(|reader| {
                            reader.drivers.iter().any(|value| value == driver)
                                && reader.operations.contains(&Operation::ModelCatalog)
                        })
            })
            .ok_or("model_catalog_plugin_unavailable")?;
        let pre = plugin
            .upstream_read_component
            .as_ref()
            .ok_or("model_catalog_plugin_unavailable")?;
        let engine = self
            .engine
            .as_ref()
            .ok_or("model_catalog_plugin_unavailable")?;
        let limits = StoreLimitsBuilder::new()
            .memory_size(64 * 1024 * 1024)
            .table_elements(PLUGIN_TABLE_ELEMENTS)
            .instances(8)
            .tables(2)
            .memories(2)
            .build();
        let mut store = Store::new(engine, limits);
        store.limiter(|limits| limits);
        store.set_epoch_deadline(epoch_deadline_ticks(self.execution_timeout));
        store
            .set_fuel(self.fuel)
            .map_err(|_| "model_catalog_plugin_unavailable")?;
        Ok((pre, store))
    }

    pub(crate) fn decode_period_usage(
        &self,
        package: &str,
        driver: &str,
        fields: &Evidence,
    ) -> Result<Usage, &'static str> {
        let (pre, mut store) = self
            .read_component(package, driver)
            .map_err(|_| "quota_plugin_unavailable")?;
        let bindings = pre
            .period_usage
            .as_ref()
            .ok_or("quota_plugin_unavailable")?
            .instantiate(&mut store)
            .map_err(|_| "quota_plugin_unavailable")?;
        bindings
            .memeloop_upstream_read_period_usage()
            .call_decode_period(&mut store, fields)
            .map_err(|_| "quota_plugin_unavailable")
    }

    pub(crate) fn decode_model_catalog(
        &self,
        package: &str,
        driver: &str,
        ids: &[String],
    ) -> Result<Vec<u32>, &'static str> {
        let (pre, mut store) = self.read_component(package, driver)?;
        let bindings = pre
            .catalog
            .instantiate(&mut store)
            .map_err(|_| "model_catalog_plugin_unavailable")?;
        let selection = bindings
            .memeloop_upstream_read_catalog()
            .call_decode_model_catalog(&mut store, ids)
            .map_err(|_| "model_catalog_plugin_unavailable")?
            .map_err(|()| "invalid_response")?;
        if selection.len() > ids.len() || selection.iter().any(|&index| index as usize >= ids.len())
        {
            return Err("invalid_response");
        }
        Ok(selection)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires the external Cursor component compiled by CI"]
    async fn cursor_catalog_external_component() {
        let package = std::env::var("MTC_CURSOR_READ_PACKAGE").expect("external component path");
        let plugins = PluginRuntime::load_with_database(Some(&package), None).unwrap();
        let ids = ["z", "a", "z"].map(str::to_owned);
        assert_eq!(
            plugins.decode_model_catalog("mtc-cursor-read", "cursor", &ids),
            Ok(vec![1, 0])
        );
        assert_eq!(
            plugins.decode_model_catalog("mtc-cursor-read", "other", &ids),
            Err("model_catalog_plugin_unavailable")
        );
    }
}
