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
        world: "cursor-quota-plugin",
        path: "wit/upstream-read",
    });
}

pub(crate) use quota::exports::memeloop::upstream_read::cursor_quota::{Evidence, Usage};

#[derive(Clone)]
pub(super) struct Prepared {
    catalog: bindings::UpstreamReadPluginPre<StoreLimits>,
    cursor_quota: Option<quota::CursorQuotaPluginPre<StoreLimits>>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct UpstreamReadContribution {
    pub drivers: Vec<String>,
    pub operations: Vec<Operation>,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Operation {
    ModelCatalog,
    CursorQuota,
}

impl UpstreamReadContribution {
    pub(crate) fn cursor_quota(&self) -> bool {
        self.drivers == [crate::cursor_native::DRIVER]
            && self.operations == [Operation::ModelCatalog, Operation::CursorQuota]
    }
}

pub(super) fn validate(manifest: &PluginManifest) -> Result<(), AppError> {
    let contributions = &manifest.contributions;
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
        || !(contribution.operations == [Operation::ModelCatalog] || contribution.cursor_quota())
    {
        return Err(AppError::BadRequest(
            "invalid upstream read contribution".into(),
        ));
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
    let cursor_quota = read
        .cursor_quota()
        .then(|| quota::CursorQuotaPluginPre::new(pre.clone()))
        .transpose()
        .map_err(invalid)?;
    Ok(Some(Prepared {
        catalog: bindings::UpstreamReadPluginPre::new(pre).map_err(invalid)?,
        cursor_quota,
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

    pub(crate) fn decode_cursor_quota(
        &self,
        package: &str,
        fields: &Evidence,
    ) -> Result<Usage, &'static str> {
        let (pre, mut store) = self
            .read_component(package, crate::cursor_native::DRIVER)
            .map_err(|_| "quota_plugin_unavailable")?;
        let bindings = pre
            .cursor_quota
            .as_ref()
            .ok_or("quota_plugin_unavailable")?
            .instantiate(&mut store)
            .map_err(|_| "quota_plugin_unavailable")?;
        bindings
            .memeloop_upstream_read_cursor_quota()
            .call_decode_period(&mut store, *fields)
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
