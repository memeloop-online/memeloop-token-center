#!/usr/bin/env node
/** Focused regression tests for the Rust route extractor and product contract. */

import assert from "node:assert/strict";
import { mkdtempSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import test from "node:test";
import { parse } from "yaml";
import { ContractFailure, readRustSource, sourceRoutes, validateProductContracts } from "./check-openapi-contract.ts";

type Obj = Record<string, any>;
const repository = resolve(dirname(fileURLToPath(import.meta.url)), "../..");
const originalDocument = parse(readFileSync(`${repository}/openapi/openapi.yaml`, "utf8")) as Obj;
const cloneDocument = (): Obj => structuredClone(originalDocument) as Obj;

test("route creation publishes the owned idempotency replay contract", () => {
  const { paths, components } = originalDocument;
  const create = paths["/internal/v1/model-routes"].post;
  assert.ok(create.parameters.some((parameter: Obj) =>
    parameter.$ref === "#/components/parameters/RouteCreateIdempotencyKey"));
  const key = components.parameters.RouteCreateIdempotencyKey;
  assert.equal(key.name, "Idempotency-Key");
  assert.equal(key.in, "header");
  assert.equal(key.required, false);
  assert.equal(key.schema.type, "string");
  assert.equal(key.schema.minLength, 1);
  assert.equal(key.schema.maxLength, 200);

  for (const [status, component, values] of [
    ["201", "RouteCreateCreatedDisposition", ["created", "equivalent_unowned"]],
    ["200", "RouteCreateReusedDisposition", ["reused"]],
  ] as const) {
    assert.equal(create.responses[status].headers["X-MTC-Route-Create-Disposition"].$ref,
      `#/components/headers/${component}`);
    assert.equal(components.headers[component].schema.type, "string");
    assert.deepEqual(new Set(components.headers[component].schema.enum), new Set(values));
  }
  assert.equal(create.responses["409"].$ref, "#/components/responses/Conflict");

  assert.equal(create.requestBody.content["application/json"].schema.$ref,
    "#/components/schemas/CreateModelRouteRequest");
  const enabled = components.schemas.CreateModelRouteRequest.properties.enabled;
  assert.equal(enabled.type, "boolean");
  assert.equal(enabled.default, true);
});

// Evaluate the JSON Schema keywords used by the health payload contract.
// This validates values (including negative cases), not only document parity.
function healthPayloadMatches(document: Obj, schema: Obj, value: any): boolean {
  if (schema.$ref) return healthPayloadMatches(document, document.components.schemas[schema.$ref.split("/").at(-1)], value);
  if (schema.allOf && !schema.allOf.every((part: Obj) => healthPayloadMatches(document, part, value))) return false;
  if (schema.anyOf && !schema.anyOf.some((part: Obj) => healthPayloadMatches(document, part, value))) return false;
  if (schema.not && healthPayloadMatches(document, schema.not, value)) return false;
  if (schema.enum && !schema.enum.includes(value)) return false;
  if (schema.type) {
    const types = Array.isArray(schema.type) ? schema.type : [schema.type];
    const type = value === null ? "null" : Array.isArray(value) ? "array" : typeof value;
    if (!types.includes(type) && !(type === "number" && Number.isInteger(value) && types.includes("integer"))) return false;
  }
  if (typeof value === "number" && ((schema.minimum !== undefined && value < schema.minimum) || (schema.maximum !== undefined && value > schema.maximum))) return false;
  if (typeof value === "string" && schema.format === "uuid" && !/^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/iu.test(value)) return false;
  if (value !== null && typeof value === "object" && !Array.isArray(value)) {
    if (schema.required?.some((key: string) => !(key in value))) return false;
    if (schema.additionalProperties === false && Object.keys(value).some(key => !(key in (schema.properties ?? {})))) return false;
    for (const [key, child] of Object.entries(schema.properties ?? {})) {
      if (key in value && !healthPayloadMatches(document, child as Obj, value[key])) return false;
    }
  }
  return true;
}

test("health GET and POST payloads validate against both published contracts", () => {
  const jsonDocument = JSON.parse(readFileSync(`${repository}/openapi/openapi.json`, "utf8"));
  const path = "/internal/v1/upstreams/{account_id}/health";
  for (const name of ["UpstreamHealthResult", "UpstreamProbeAttempt", "UpstreamProbeResult"]) {
    assert.deepEqual(jsonDocument.components.schemas[name], originalDocument.components.schemas[name]);
  }
  assert.deepEqual(jsonDocument.paths[path], originalDocument.paths[path]);
  const healthy = {
    account_id: "00000000-0000-0000-0000-000000000001", status: "healthy",
    source: "model_probe", checked_at: 1002, started_at: 1000, trigger: "manual",
    credential_generation: 7, transport_revision: 999, selected_model: "exact",
    actual_model: "exact", request_id: "00000000-0000-0000-0000-000000000002",
    error_code: null, upstream_status: 200, latency_ms: 2, status_origin: "provider",
  };
  const failed = { ...healthy, status: "unhealthy", error_code: "quota_exhausted", upstream_status: 429, reset_at: null, reset_source: "unknown" };
  const skipped = { ...healthy, status: "skipped", error_code: "probe_admission_skipped", actual_model: null, upstream_status: null, status_origin: "mtc" };
  const disabled = { account_id: healthy.account_id, status: "skipped", source: "model_probe", error_code: "probe_account_unavailable", checked_at: 1003 };
  const legacy = { account_id: healthy.account_id, status: "unknown", source: "legacy_unverified", checked_at: 1, historical_result: { status: "healthy", error_code: null, latency_ms: 17, checked_at: 1 }, last_attempt: null };
  for (const document of [originalDocument, jsonDocument]) {
    const get = document.paths[path].get.responses["200"].content["application/json"].schema;
    const post = document.paths[path].post.responses["200"].content["application/json"].schema;
    for (const payload of [healthy, failed, skipped, disabled]) assert.ok(healthPayloadMatches(document, post, payload));
    for (const payload of [null, legacy, { ...healthy, last_attempt: healthy }, { ...skipped, last_result: healthy }, { ...skipped, last_result: null }]) {
      assert.ok(healthPayloadMatches(document, get, payload), JSON.stringify(payload));
    }
    for (const payload of [
      { ...healthy, upstream_status: 99 },
      { ...failed, error_code: "raw provider message" },
      { ...healthy, credential: "must not be exposed" },
      { ...skipped, last_result: skipped },
      { ...healthy, last_attempt: { ...healthy, last_attempt: healthy } },
    ]) assert.equal(healthPayloadMatches(document, get, payload), false);
  }
});

test("accepted reset readback uses the existing fresh-read interface without a second consume", () => {
  const source = readFileSync(`${repository}/src/upstream_quota/reset.rs`, "utf8");
  const confirm = source.slice(source.indexOf("pub(crate) async fn confirm("), source.indexOf("pub(crate) async fn reconcile("));
  assert.equal(confirm.match(/dispatch_once\(/gu)?.length, 1);
  const accepted = confirm.slice(confirm.indexOf("if accepted {"));
  assert.match(accepted, /\.read_fresh\(\s*state,\s*account,\s*credential,\s*tenant,\s*QuotaReadTrigger::ResetWorkflow/su);
  assert.doesNotMatch(accepted, /fresh_snapshot\(|dispatch_once\(/u);
  assert.match(confirm, /let dispatch_credential = &selection.credential/u);
  assert.doesNotMatch(confirm, /let credential = &selection.credential/u);
});

test("statistics cache metadata matches the serialized Rust coverage contract", () => {
  const schemas = cloneDocument().components.schemas;
  assert.ok(schemas.StatisticsSummary.required.includes("cache_usage"));
  assert.equal(schemas.StatisticsSummary.properties.cache_usage.$ref, "#/components/schemas/CacheStats");
  const rust = readFileSync(`${repository}/src/model.rs`, "utf8");
  const fields = [...rust.match(/pub struct CacheStats \{([^}]+)\}/u)![1]!.matchAll(/pub (\w+):/gu)].map((match) => match[1]!).sort();
  const cache = schemas.CacheStats;
  assert.deepEqual(Object.keys(cache.properties).sort(), fields);
  assert.deepEqual([...cache.required].sort(), fields);
  for (const field of fields.filter((field) => field !== "hit_rate")) {
    assert.equal(cache.properties[field].type, "integer");
    assert.equal(cache.properties[field].format, "int64");
    assert.equal(cache.properties[field].minimum, 0);
  }
  assert.deepEqual(cache.properties.hit_rate.oneOf, [{ type: "number", minimum: 0, maximum: 1 }, { type: "null" }]);
  assert.match(cache.properties.reported_read_tokens.description, /Unknown when reported_requests is zero/u);
  assert.match(cache.properties.known_input_tokens.description, /same eligible_requests/u);
  assert.match(cache.properties.hit_rate.description, /otherwise null/u);
});

test("catalog sync has a complete POST-only response with required pricing outcome", () => {
  const document = cloneDocument();
  const catalog = document.components.schemas.UpstreamModelCatalog;
  const sync = document.components.schemas.UpstreamModelCatalogSyncResponse;
  const managed = document.components.schemas.ManagedUpstreamModelSyncResponse;
  const managedOperation = document.paths["/internal/v1/upstreams/{account_id}/models/sync-routes"].post;
  assert.equal(document.paths["/internal/v1/upstreams/{account_id}/models"].get.responses["200"].content["application/json"].schema.$ref, "#/components/schemas/UpstreamModelCatalog");
  assert.equal(document.paths["/internal/v1/upstreams/{account_id}/models/sync"].post.responses["200"].content["application/json"].schema.$ref, "#/components/schemas/UpstreamModelCatalogSyncResponse");
  assert.ok(sync.required.includes("price_sync"));
  assert.ok(!("price_sync" in catalog.properties));
  assert.equal(catalog.properties.models.maxItems, 10000);
  assert.equal(catalog.properties.disabled_models.maxItems, 10000);
  assert.equal(managed.properties.price_sync.$ref, "#/components/schemas/UpstreamModelPriceSyncResult");
  assert.deepEqual(managedOperation["x-price-sync-contract"], {
    authority: "server-verified-catalog",
    "model-set": "current-complete-discovery",
    currency: "USD",
    "caller-supplied-models": "forbidden",
    "caller-supplied-sources": "forbidden",
    "caller-supplied-prices": "forbidden",
  });
});

test("plugin descriptor export declares global write authority and the complete observation-only response", () => {
  const document = cloneDocument();
  const path = "/internal/v1/plugin-runtime/descriptor";
  const operation = document.paths[path].post;
  assert.deepEqual(Object.keys(document.paths[path]), ["post"]);
  assert.deepEqual(operation.security, [{ serviceBearer: [] }]);
  assert.equal(operation["x-required-scope"], "plugins:write");
  assert.equal(operation["x-global-operator-only"], true);
  assert.equal(operation["x-experimental-feature"], "experimental-plugin-revisions");
  assert.deepEqual(operation.parameters ?? [], []);
  assert.equal(operation.requestBody.required, true);
  assert.equal(operation.requestBody.content["application/json"].schema.$ref, "#/components/schemas/PluginDescriptorExportRequest");
  const schemas = document.components.schemas;
  const request = schemas.PluginDescriptorExportRequest;
  assert.equal(request.additionalProperties, false);
  assert.deepEqual(request.required, ["expected_revision"]);
  assert.deepEqual(Object.keys(request.properties).sort(), ["expected_revision", "inventory_id"]);
  assert.deepEqual(request.properties.inventory_id.type, ["string", "null"]);
  assert.match(request.properties.inventory_id.description, /existence assertion, never a filter/);
  assert.equal(request.properties.expected_revision.minimum, 0);
  assert.match(operation.description, /observation consistency, not a CAS reservation/);
  assert.match(operation.description, /not gateway readiness or publication approval/);
  assert.match(operation.description, /without staging or granting capabilities/);
  const response = operation.responses["200"];
  assert.equal(response.headers["Cache-Control"].schema.const, "private, no-store");
  assert.equal(response.content["application/json"].schema.$ref, "#/components/schemas/PluginDescriptorExport");
  for (const status of ["400", "401", "403", "404", "409", "413", "415", "422", "500", "503"]) {
    assert.ok(status in operation.responses);
  }
  const exported = schemas.PluginDescriptorExport;
  assert.equal(exported.additionalProperties, false);
  assert.deepEqual(exported.required, ["descriptor", "descriptor_digest", "observed_head"]);
  assert.equal(exported.properties.descriptor.$ref, "#/components/schemas/PluginInventoryDescriptor");
  assert.equal(exported.properties.descriptor_digest.pattern, "^[0-9a-f]{64}$");
  assert.deepEqual(exported.properties.observed_head.oneOf, [{ $ref: "#/components/schemas/ApplicationPluginRevision" }, { type: "null" }]);
  const descriptor = schemas.PluginInventoryDescriptor;
  assert.equal(descriptor.additionalProperties, false);
  assert.deepEqual(descriptor.required, ["format_version", "inventories"]);
  assert.equal(descriptor.properties.format_version.const, 1);
  assert.equal(descriptor.properties.inventories.maxProperties, undefined);
  assert.equal(descriptor.properties.inventories.minProperties, undefined);
  assert.equal(descriptor.properties.inventories.additionalProperties.$ref, "#/components/schemas/PluginDescriptorInventory");
  const inventory = schemas.PluginDescriptorInventory;
  assert.equal(inventory.additionalProperties, false);
  assert.deepEqual(inventory.required, ["inventory", "packages", "identity_digest", "contract_digest"]);
  assert.equal(inventory.properties.inventory.additionalProperties, false);
  assert.deepEqual(inventory.properties.inventory.required, ["root", "grants"]);
  assert.equal(inventory.properties.inventory.properties.grants.additionalProperties.items.$ref, "#/components/schemas/PluginDescriptorGrant");
  assert.equal(inventory.properties.packages.additionalProperties.$ref, "#/components/schemas/PluginDescriptorPackageIdentity");
  assert.deepEqual(schemas.PluginDescriptorGrant.required, ["version", "capabilities", "manifest_digest", "identity"]);
  assert.equal(schemas.PluginDescriptorGrant.additionalProperties, false);
  assert.equal(schemas.PluginDescriptorGrant.properties.identity.$ref, "#/components/schemas/PluginPackageIdentity");
  assert.equal(schemas.PluginDescriptorPackageIdentity.additionalProperties, false);
  assert.deepEqual(schemas.PluginDescriptorPackageIdentity.properties.component_sha256.type, ["string", "null"]);
  const provenance = schemas.PluginDescriptorPackageIdentity.properties.provenance.allOf;
  assert.equal(provenance[0].$ref, "#/components/schemas/PluginInstallProvenance");
  assert.deepEqual(provenance[1].properties.signature_policy.enum, ["cosign-public-key", "cosign-keyless"]);
  assert.deepEqual(schemas.PluginDescriptorCapability.oneOf[0].properties.kind.enum, ["log", "kv", "group_routing_quota"]);
  assert.deepEqual(schemas.PluginDescriptorCapability.oneOf[1].required, ["kind", "allowed_origins"]);
  const routes = sourceRoutes(readRustSource(`${repository}/src/api`)).filter((route) => route.path === path);
  assert.equal(routes.length, 1);
  const route = routes[0];
  assert.ok(route);
  assert.equal(route.method, "post");
  assert.equal(route.source_role, "control");
});

function sourceWith(controlExtra = "", gatewayExtra = "", commonExtra = ""): string {
  return `
fn router_for_role(state: AppState, role: RuntimeRole) -> Router {
    let mut application = Router::new()
        .route("/livez", get(liveness));
    // .route("/ghost", get(comment_must_not_be_parsed));
    if matches!(role, RuntimeRole::Control | RuntimeRole::All) {
        application = application.route("/metrics", get(metrics));
    }
    application = application.merge(control_router(state.clone()));${commonExtra}
    application = application.merge(gateway_router(state));
    application
}
fn control_router(state: AppState) -> Router<AppState> {
    Router::new().route("/internal/v1/example", get(example))${controlExtra}
}
fn gateway_router(state: AppState) -> Router<AppState> {
    Router::new().route("/v1/example", get(example))${gatewayExtra}
}`;
}

test("source directory is combined in stable relative path order", () => {
  const root = mkdtempSync(`${tmpdir()}/mtc-route-contract-`); mkdirSync(`${root}/nested`); writeFileSync(`${root}/z.rs`, "fn z() {}\n"); writeFileSync(`${root}/nested/a.rs`, "fn a() {}\n");
  const source = readRustSource(root); assert.ok(source.indexOf("nested/a.rs") < source.indexOf("z.rs"));
});

test("comments are ignored and control guard is classified", () => {
  const routes = sourceRoutes(sourceWith()); assert.ok(!routes.some((route) => route.path === "/ghost")); assert.equal(routes.find((route) => route.path === "/metrics")?.source_role, "control"); assert.equal(routes.length, 4);
});
test("gateway metrics guard excludes worker and preserves control classification", () => {
  const routes = sourceRoutes(sourceWith("", "", 'if matches!(role, RuntimeRole::Gateway | RuntimeRole::Control | RuntimeRole::All) { application = application.route("/gateway-metrics", get(metrics)); }'));
  assert.equal(routes.find((route) => route.path === "/gateway-metrics")?.source_role, "observability");
  assert.equal(routes.find((route) => route.path === "/metrics")?.source_role, "control");
});
test("shared web guard exposes portal on control and gateway without workers", () => {
  const routes = sourceRoutes(sourceWith("", "", 'if role.serves_control() || role.serves_gateway() { application = application.route("/portal", get(portal)); }'));
  assert.equal(routes.find((route) => route.path === "/portal")?.source_role, "web");
});
test("route_service fails closed", () => assert.throws(() => sourceRoutes(sourceWith("", '.route_service("/opaque", service)')), /route_service/u));
test("handler comments do not add methods", () => assert.deepEqual(sourceRoutes(sourceWith("", '.route("/v1/comment", post(handler) \/\* get(fake) \*\/)')).filter((route) => route.path === "/v1/comment").map((route) => route.method), ["post"]));
test("fallback fails closed", () => assert.throws(() => sourceRoutes(sourceWith("", ".fallback(handler)")), /fallback/u));
test("lifetime apostrophe is not parsed as a character literal", () => assert.equal(sourceRoutes(sourceWith("", "", ".layer(foo::<'static>())")).length, 4));
test("explicit human and machine control groups preserve source coverage", () => {
  assert.equal(sourceRoutes(sourceWith(".merge(human_management).merge(machine_integrations)")).length, 4);
  const actual = sourceRoutes(readRustSource(`${repository}/src/api`));
  const boundaries = JSON.parse(readFileSync(`${repository}/openapi/route-boundaries.json`, "utf8"));
  for (const [path, boundary] of [["/", "control-operator-shell"], ["/operator/auth/session", "operator-browser-oidc"]]) {
    assert.deepEqual(actual.filter((route) => route.path === path), [{ method: "get", path, source_role: "control" }]);
    const rule = boundaries.rules.find((rule: Obj) => rule.name === boundary);
    assert.ok(rule.exact_paths.includes(path));
    assert.deepEqual(rule.runtime_roles, ["control", "all"]);
    assert.equal(rule.exposure, "private-only");
    assert.equal(rule.in_openapi, false);
  }
});
test("unknown merged router fails closed", () => assert.throws(() => sourceRoutes(sourceWith(".merge(helper_router())")), /unparsed Router/u));

test("asset and image semantics are complete", () => validateProductContracts(cloneDocument()));
test("filter assistant execution uses a dedicated billable capability", () => {
  const document = cloneDocument(); const operation = document.paths["/internal/v1/filter-assistant/plan"].post;
  assert.deepEqual(operation.security, [{ serviceBearer: [] }]);
  assert.equal(operation["x-required-scope"], "filter_assistant:execute");
  assert.ok(document.components.schemas.ServiceScope.enum.includes("filter_assistant:execute"));
  assert.deepEqual(operation.responses["429"], { $ref: "#/components/responses/UsageRejected" });
});
test("model picker query fails closed on network side effects", () => {
  const document = cloneDocument(); const operation = document.paths["/internal/v1/model-picker-options"].get;
  operation["x-projection-contract"]["provider-network-io"] = "allowed";
  assert.throws(() => validateProductContracts(document), /model picker query gained side effects/u);
});
test("plugin operator host exposes typed data and versioned component slots", () => {
  const document = cloneDocument(); const operation = document.paths["/internal/v1/plugins/{plugin_id}/data/{endpoint_id}"].get;
  assert.deepEqual(operation.security, [{ serviceBearer: [] }]);
  assert.equal(operation["x-required-scope"], "plugins:read");
  assert.equal(operation["x-manifest-required-scope"], true);
  assert.equal(operation["x-collection-contract"]["execution-role"], "worker");
  assert.deepEqual(operation["x-collection-contract"].adapters, ["https-json", "component-v1"]);
  assert.equal(operation.responses["200"].content["application/json"].schema.$ref, "#/components/schemas/PluginServiceDataResponse");
  const contribution = document.components.schemas.PluginOperatorUiContribution;
  assert.deepEqual(contribution.properties.slot.enum, ["operator.sidebar.tab", "operator.overview.card", "operator.page.before", "operator.page.after"]);
  assert.deepEqual(contribution.properties.renderer.enum, ["typed_data_v1", "component_v1"]);
  assert.ok(contribution.properties.module_entry);
  assert.equal(contribution.properties.module_sha256.readOnly, true);
  assert.ok(contribution.properties.component_id);
  assert.ok(contribution.properties.target_route.enum.includes("providers"));
  assert.ok(contribution.properties.target_route.enum.includes("system-settings"));
  assert.equal(contribution.properties.target_route.enum.includes("settings"), false);
  assert.ok(document.components.schemas.PluginServiceDataEndpoint.properties.required_scope.enum.includes("metrics:read"));
});
test("Responses WebSocket negotiation remains an authenticated temporary fallback", () => {
  const document = cloneDocument(); const operation = document.paths["/v1/responses"].get; assert.deepEqual(operation.security, [{ clientBearer: [] }]); assert.deepEqual(operation.responses["426"], { $ref: "#/components/responses/ResponsesWebSocketUpgradeRequired" }); assert.equal(operation["x-transport-negotiation"]["native-websocket-planned"], true); validateProductContracts(document);
  delete operation["x-transport-negotiation"]["native-websocket-planned"]; assert.throws(() => validateProductContracts(document), /native WebSocket direction/u);
});
test("audio transcription stays multipart, bounded, and request-id correlated", () => {
  const document = cloneDocument(); const operation = document.paths["/v1/audio/transcriptions"].post; assert.deepEqual(operation.security, [{ clientBearer: [] }]); assert.equal(operation.requestBody.content["multipart/form-data"].schema.$ref, "#/components/schemas/OpenAIAudioTranscriptionRequest"); assert.equal(operation.responses["200"].headers["X-MTC-Request-Id"].$ref, "#/components/headers/RequestId"); assert.deepEqual(Object.keys(operation.responses), ["200", "400", "401", "403", "408", "413", "415", "424", "429", "502", "503"]); const request = document.components.schemas.OpenAIAudioTranscriptionRequest; assert.deepEqual(request.required, ["file", "model"]); assert.deepEqual(request.properties.response_format.enum, ["json", "verbose_json"]); assert.deepEqual([request.properties.temperature.minimum, request.properties.temperature.maximum], [0, 1]); const verbose = document.components.schemas.OpenAIAudioTranscriptionVerboseJson; assert.ok(verbose.properties.task && verbose.properties.language && verbose.properties.words); assert.ok(verbose.properties.segments.items.properties.tokens); validateProductContracts(document);
  delete request.properties.temperature.maximum; assert.throws(() => validateProductContracts(document), /temperature must remain bounded/u);
});
test("audio routing uses the dedicated openai-audio protocol", () => { const document = cloneDocument(); const expected = ["openai", "anthropic", "openai-audio", "generation"]; for (const name of ["CreateModelRouteRequest", "ReplaceModelRouteRequest", "ModelRoute"]) assert.deepEqual(document.components.schemas[name].properties.protocol.enum, expected); assert.deepEqual(document.components.schemas.ProviderType.properties.protocols.items.enum, expected); validateProductContracts(document); });
test("self limit snapshot security regression fails closed", () => { const document = cloneDocument(); document.paths["/self/v1/key/limits"].get.security = [{ serviceBearer: [] }]; assert.throws(() => validateProductContracts(document), /credential security/u); });
test("usage limit reason regression fails closed", () => { const document = cloneDocument(); const required: string[] = document.components.schemas.UsageLimitErrorResponse.properties.error.required; required.splice(required.indexOf("retryable"), 1); assert.throws(() => validateProductContracts(document), /reason\/retryable/u); });
test("asset range response regression fails closed", () => { const document = cloneDocument(); delete document.paths["/self/v1/requests/{request_id}/assets/{asset_id}"].get.responses["416"]; assert.throws(() => validateProductContracts(document), /must retain responses/u); });
test("synchronous image namespace regression fails closed", () => { const document = cloneDocument(); document.paths["/v1/images/generations"].post["x-idempotency-contract"].namespace = "raw-client-secret"; assert.throws(() => validateProductContracts(document), /idempotency contract/u); });
test("cloud subscription policy rollback regression fails closed", () => { const document = cloneDocument(); document.paths["/internal/v1/integrations/memeloop-cloud/subscription"].put["x-idempotency-contract"]["policy-update"] = "unversioned"; assert.throws(() => validateProductContracts(document), /Cloud ordered idempotency contract/u); });
test("cloud subscription hmac regression fails closed", () => { const document = cloneDocument(); document.paths["/internal/v1/integrations/memeloop-cloud/subscription"].put.security = [{ serviceBearer: [] }]; assert.throws(() => validateProductContracts(document), /lost HMAC security/u); });

test("usage analysis contract is currency safe and canonical", () => {
  const document = cloneDocument(); const operation = document.paths["/internal/v1/usage-analysis"].get; assert.equal(operation["x-required-scope"], "requests:read"); const parameters = Object.fromEntries(operation.parameters.filter((item: Obj) => "name" in item).map((item: Obj) => [item.name, item]));
  assert.deepEqual(parameters.granularity.schema.enum, ["auto", "hour", "day"]); assert.deepEqual(parameters.protocol.schema.enum, ["openai", "anthropic", "openai-image", "audio-transcription", "generation"]); assert.deepEqual(parameters.status.schema.enum, ["success", "error"]); assert.deepEqual(parameters.upstream_account_id.schema.oneOf, [{ type: "string", format: "uuid" }, { type: "string", const: "unassigned" }]); assert.deepEqual(document.components.parameters.UpstreamAccountFilter.schema, { type: "string", format: "uuid" });
  const metrics = document.components.schemas.UsageAnalysisMetrics; for (const field of ["requests", "success", "failed", "cached_input_tokens", "cache_write_tokens", "generation_units", "costs"]) assert.ok(metrics.required.includes(field)); assert.equal(metrics.properties.costs.type, "array"); assert.equal(metrics.properties.costs.items.$ref, "#/components/schemas/UsageAnalysisCost"); const hour = document.components.schemas.UsageAnalysisHeatmapBucket.allOf[0].properties.hour_of_week; assert.deepEqual([hour.minimum, hour.maximum], [0, 167]);
});

test("overview usage trends is an exact minimal subset of the full query contract", () => {
  const document = cloneDocument();
  const full = document.paths["/internal/v1/usage-analysis"].get;
  const trends = document.paths["/internal/v1/usage-analysis/trends"].get;
  assert.deepEqual(trends.security, full.security);
  assert.equal(trends["x-required-scope"], full["x-required-scope"]);
  const sharedParameters = (operation: Obj) => operation.parameters.filter((parameter: Obj) => parameter.name !== "projection");
  assert.deepEqual(sharedParameters(trends), sharedParameters(full));
  for (const [operation, values] of [
    [full, ["full", "overview", "trends", "dimensions", "sessions", "heatmap", "output_rate"]],
    [trends, ["full", "trends"]],
  ] as const) {
    const sectionParameters = operation.parameters.filter((parameter: Obj) => parameter.name === "projection");
    assert.equal(sectionParameters.length, 1, "each endpoint declares exactly one section selector");
    assert.equal(sectionParameters[0].in, "query");
    assert.equal(sectionParameters[0].required, false);
    assert.deepEqual(sectionParameters[0].schema, { type: "string", enum: values, default: "full" });
  }
  assert.equal(trends.responses["200"].content["application/json"].schema.$ref, "#/components/schemas/UsageAnalysisTrends");
  const schema = document.components.schemas.UsageAnalysisTrends;
  const expected = ["from_created_at", "to_created_at", "granularity", "time_zone", "p95_is_approximate", "p95_method", "summary", "time_series"];
  assert.deepEqual(schema.required, expected);
  assert.deepEqual(Object.keys(schema.properties), expected);
  assert.equal(schema.additionalProperties, false);
  assert.equal(schema.properties.summary.$ref, "#/components/schemas/UsageAnalysisMetrics");
  assert.equal(schema.properties.time_series.items.$ref, "#/components/schemas/UsageAnalysisTimeBucket");
});

test("operator monitoring snapshot has explicit scope/window and bounded terminal drilldowns", () => {
  const document = cloneDocument(); const operation = document.paths["/internal/v1/monitoring-snapshot"].get;
  assert.equal(operation["x-required-scope"], "requests:read"); assert.deepEqual(operation.security, [{ serviceBearer: [] }]);
  const parameters = Object.fromEntries(operation.parameters.map((item: Obj) => [item.name, item]));
  assert.equal(parameters.scope.required, true); assert.deepEqual(parameters.scope.schema.enum, ["tenant", "global"]);
  assert.equal(parameters.from_created_at.required, true); assert.equal(parameters.to_created_at.required, true);
  const snapshot = document.components.schemas.OperatorMonitoringSnapshot;
  assert.equal(snapshot.properties.contract_version.const, "v1"); assert.equal(snapshot.properties.top_upstream_models.maxItems, 10);
  const health = document.components.schemas.MonitoringHealth;
  assert.deepEqual(health.properties.status.enum, ["healthy", "degraded", "unhealthy", "unknown"]);
  assert.equal(health.properties.version.const, "upstream_breaker_v1");
  assert.equal(document.components.schemas.MonitoringUpstreamModel.properties.terminal_outcomes.maxItems, 5);
  const metrics = document.components.schemas.MonitoringMetrics;
  assert.ok(!metrics.required.includes("total_tokens")); assert.ok(!metrics.required.includes("cache_rate"));
  assert.equal(metrics.properties.total_tokens.type, "integer"); assert.equal(metrics.properties.total_tokens.format, "int64"); assert.equal(metrics.properties.total_tokens.minimum, 0);
  assert.deepEqual(metrics.properties.cache_rate.type, ["number", "null"]); assert.equal(metrics.properties.cache_rate.minimum, 0); assert.equal(metrics.properties.cache_rate.maximum, 1);
  assert.equal(operation["x-query-plan"]["raw-request-records"], "forbidden");
});

test("upstream availability requires both scopes and an explicit tenant/window", () => {
  const document = cloneDocument(); const operation = document.paths["/internal/v1/upstream-availability"].get;
  assert.deepEqual(operation.security, [{ serviceBearer: [] }]);
  assert.equal(operation["x-required-scope"], "providers:read");
  assert.deepEqual(operation["x-required-scopes"], ["providers:read", "requests:read"]);
  const parameters = Object.fromEntries(operation.parameters.map((item: Obj) => [item.name, item]));
  assert.deepEqual(Object.keys(parameters), ["tenant_external_id", "from_created_at", "to_created_at"]);
  for (const parameter of Object.values(parameters) as Obj[]) assert.equal(parameter.required, true);
  for (const name of ["from_created_at", "to_created_at"]) assert.equal(parameters[name].schema.minimum, 0);
  assert.equal(operation.responses["200"].headers["Cache-Control"].schema.const, "no-store");
  assert.equal(operation.responses["200"].content["application/json"].schema.$ref, "#/components/schemas/UpstreamAccountAvailabilityWindow");
  const window = document.components.schemas.UpstreamAccountAvailabilityWindow;
  assert.equal(window.properties.contract_version.const, "upstream_account_availability_v1");
  assert.deepEqual(window.properties.granularity.enum, ["hour", "day"]);
  assert.equal(window.properties.latency_is_approximate.const, true);
  assert.equal(window.properties.latency_method.const, "fixed_histogram_upper_bound_capped_60000ms");
  assert.equal(window.properties.accounts.maxItems, undefined);
  const account = document.components.schemas.UpstreamAccountAvailability;
  assert.deepEqual(account.required, ["upstream_account_id", "metrics", "terminal_outcomes"]);
  assert.equal(account.properties.metrics.$ref, "#/components/schemas/MonitoringMetrics");
  assert.equal(account.properties.terminal_outcomes.maxItems, 5);
  assert.equal(account.properties.terminal_outcomes.items.$ref, "#/components/schemas/MonitoringTerminalOutcome");
});

test("account settlements require both scopes and expose an immutable sequence cursor envelope", () => {
  const document = cloneDocument(); const operation = document.paths["/internal/v1/accounts/{account_id}/settlements"].get;
  assert.deepEqual(operation.security, [{ serviceBearer: [] }]);
  assert.equal(operation["x-required-scope"], "credits:read");
  assert.deepEqual(operation["x-required-scopes"], ["credits:read", "requests:read"]);
  assert.deepEqual(operation.parameters.map((parameter: Obj) => parameter.$ref), ["#/components/parameters/AccountId", "#/components/parameters/SettlementListLimit500", "#/components/parameters/AfterSettlementSequence", "#/components/parameters/AfterSettlementId", "#/components/parameters/SettlementRequestKind", "#/components/parameters/SettlementRequestId"]);
  assert.deepEqual(document.components.parameters.SettlementListLimit500.schema, { type: "integer", format: "int64", minimum: 1, maximum: 500, default: 100 });
  assert.deepEqual(document.components.parameters.AfterSettlementSequence.schema, { type: "integer", format: "int64", minimum: 1 });
  assert.deepEqual(document.components.parameters.AfterSettlementId.schema, { type: "string", format: "uuid" });
  assert.deepEqual(document.components.parameters.SettlementRequestKind.schema, { $ref: "#/components/schemas/AccountSettlementKind" });
  assert.deepEqual(document.components.parameters.SettlementRequestId.schema, { type: "string", format: "uuid" });
  assert.equal(operation.responses["200"].headers["Cache-Control"].schema.const, "no-store");
  assert.equal(operation.responses["200"].content["application/json"].schema.$ref, "#/components/schemas/AccountSettlementPage");
  const page = document.components.schemas.AccountSettlementPage;
  assert.equal(page.additionalProperties, false); assert.deepEqual(page.required, ["items", "next_cursor"]); assert.equal(page.properties.items.maxItems, 500); assert.equal(page.properties.items.items.$ref, "#/components/schemas/AccountSettlement"); assert.deepEqual(page.properties.next_cursor.oneOf, [{ $ref: "#/components/schemas/AccountSettlementCursor" }, { type: "null" }]);
  const cursor = document.components.schemas.AccountSettlementCursor;
  assert.equal(cursor.additionalProperties, false); assert.deepEqual(cursor.required, ["after_sequence", "after_id"]); assert.deepEqual(cursor.properties.after_sequence, { type: "integer", format: "int64" }); assert.deepEqual(cursor.properties.after_id, { type: "string", format: "uuid" });
  const item = document.components.schemas.AccountSettlement;
  assert.equal(item.additionalProperties, false); assert.deepEqual(item.required, ["settlement_id", "settlement_sequence", "request_id", "kind", "account_id", "key_id", "model", "cost", "currency", "settled_at", "completed_at", "input_tokens", "cached_input_tokens", "cache_write_tokens", "output_tokens"]); assert.deepEqual(document.components.schemas.AccountSettlementKind.enum, ["text", "generation"]); assert.deepEqual(item.properties.settlement_sequence, { type: "integer", format: "int64" }); assert.equal(item.properties.cost.$ref, "#/components/schemas/NonNegativeMoney"); for (const name of ["input_tokens", "cached_input_tokens", "cache_write_tokens", "output_tokens"]) assert.deepEqual(item.properties[name], { type: ["integer", "null"], format: "int64" });
});

test("settlement adjustments use a dedicated forward-only capability", () => {
  const document = cloneDocument(); const operation = document.paths["/internal/v1/accounts/{account_id}/settlements/{settlement_id}/adjustments"].put;
  assert.deepEqual(operation.security, [{ serviceBearer: [] }]);
  assert.equal(operation["x-required-scope"], "settlements:adjust");
  assert.deepEqual(operation.parameters.map((parameter: Obj) => parameter.$ref ?? parameter.name), ["#/components/parameters/AccountId", "settlement_id", "#/components/parameters/RequiredIdempotencyKey"]);
  assert.equal(operation.requestBody.content["application/json"].schema.$ref, "#/components/schemas/ReconcileSettlementAdjustmentRequest");
  assert.equal(operation.responses["200"].content["application/json"].schema.$ref, "#/components/schemas/SettlementAdjustmentResult");
  assert.equal(operation.responses["201"].content["application/json"].schema.$ref, "#/components/schemas/SettlementAdjustmentResult");
  assert.equal(operation.responses["200"].headers["Cache-Control"].schema.const, "no-store");
  assert.equal(operation.responses["201"].headers["Cache-Control"].schema.const, "no-store");
  for (const status of ["400", "401", "403", "404", "409"]) assert.ok(status in operation.responses);
  const request = document.components.schemas.ReconcileSettlementAdjustmentRequest;
  assert.equal(request.additionalProperties, false); assert.deepEqual(request.required, ["namespace", "request_kind", "request_id", "currency", "version", "desired_rebate", "decision_digest", "source"]);
  assert.equal(request.properties.namespace.$ref, "#/components/schemas/SettlementAdjustmentNamespace"); assert.equal(request.properties.request_kind.$ref, "#/components/schemas/AccountSettlementKind"); assert.equal(request.properties.decision_digest.$ref, "#/components/schemas/SettlementAdjustmentDecisionDigest");
  assert.equal(operation["x-idempotency-contract"].namespace, "account-id-and-idempotency-key");
  assert.equal(document.components.schemas.SettlementAdjustmentNamespace.const, "memeloop-cloud:usage-discount"); assert.equal(document.components.schemas.SettlementAdjustmentDecisionDigest.pattern, "^[a-f0-9]{64}$");
  const result = document.components.schemas.SettlementAdjustmentResult;
  assert.equal(result.additionalProperties, false); assert.deepEqual(result.required, ["adjustment_entry_id", "event_id", "account_id", "settlement_id", "namespace", "request_kind", "request_id", "currency", "desired_rebate", "applied_delta", "cumulative_rebate", "remaining_rebate", "version", "created_at", "replayed"]);
  for (const field of ["desired_rebate", "applied_delta", "cumulative_rebate", "remaining_rebate"]) assert.equal(result.properties[field].$ref, "#/components/schemas/NonNegativeMoney");
  assert.deepEqual(result.properties.adjustment_entry_id.type, ["string", "null"]);
  assert.ok(document.components.schemas.ServiceScope.enum.includes("settlements:adjust"));
});

test("OAuth reauthorization reuses the unified upstream resource", () => {
  const document = cloneDocument();
  for (const [segment, schema] of [["provider-adapter", "StartProviderAdapterOAuthRequest"], ["codex", "StartCodexOAuthRequest"]] as const) {
    const start = document.paths[`/internal/v1/oauth/${segment}/start`].post;
    const poll = document.paths[`/internal/v1/oauth/${segment}/poll`].post;
    assert.equal(start["x-required-scope"], "oauth:write");
    assert.equal(poll["x-required-scope"], "oauth:write");
    const target = document.components.schemas[schema].properties.upstream_account_id;
    assert.deepEqual([target.type, target.format], ["string", "uuid"]);
    assert.equal(poll.responses["200"].content["application/json"].schema.$ref, "#/components/schemas/UpstreamProvider");
  }
  for (const path of ["/internal/v1/oauth/cursor/start", "/internal/v1/oauth/cursor/poll", "/internal/v1/native-oauth-imports/cursor"]) {
    assert.ok(!(path in document.paths));
  }
  assert.ok(!("StartCursorOAuthRequest" in document.components.schemas));
  const source = document.paths["/internal/v1/native-oauth-imports/provider-adapter"].post;
  assert.equal(source["x-required-scope"], "upstreams:import:write");
  assert.equal(source["x-global-service-only"], true);
  assert.ok(document.components.schemas.ProviderOAuthSourceRequest.required.includes("provider_driver"));
  assert.ok(!("endpoints" in document.components.schemas.StartProviderAdapterOAuthRequest.properties));
  for (const path of ["/internal/v1/oauth/subscription-bridge/start", "/internal/v1/oauth/subscription-bridge/poll"]) assert.ok(!(path in document.paths)); for (const schema of ["StartSubscriptionBridgeRequest", "SubscriptionBridgeCredential"]) assert.ok(!(schema in document.components.schemas)); assert.equal(document.paths["/internal/v1/oauth/codex/start"].post.responses["200"].content["application/json"].schema.$ref, "#/components/schemas/CodexDeviceLoginStart"); assert.equal(document.components.schemas.CodexDeviceLoginStart.properties.security_notice.const, "only_continue_if_you_started_this_login");
});

test("native Kimi cohort import advertises the atomic v2 fail-closed contract", () => {
  const document = cloneDocument(); const base = "/internal/v1/native-oauth-imports"; const capabilities = document.paths[`${base}/capabilities`].get; const apply = document.paths[`${base}/kimi-cohort`].post;
  for (const operation of [capabilities, apply]) { assert.deepEqual(operation.security, [{ serviceBearer: [] }]); assert.equal(operation["x-required-scope"], "upstreams:import:write"); assert.equal(operation["x-global-service-only"], true); }
  const capabilitySchema = document.components.schemas.NativeOAuthImportCapabilities; assert.equal(capabilitySchema.properties.contract_version.const, 2); assert.equal(capabilitySchema.properties.source_identity_contract.const, "operator-hmac-sha256-v1"); assert.equal(capabilitySchema.properties.account_name_policies.properties.kimi.const, "neutral-server-keyed-source-suffix-v1"); assert.deepEqual(capabilitySchema.properties.atomic_cohort_contracts.prefixItems, [{ const: "atomic_kimi_cohort_v2" }]); assert.equal(capabilitySchema.properties.credential_envelope_contract.const, "chacha20poly1305-hkdf-sha256-v2-aad-v1");
  const request = document.components.schemas.NativeKimiOAuthCohortRequest; assert.deepEqual([request.properties.accounts.minItems, request.properties.accounts.maxItems], [2, 2]); assert.equal(request.additionalProperties, false); assert.equal(document.components.schemas.NativeKimiOAuthCohortAccount.additionalProperties, false); assert.ok(document.components.schemas.ServiceScope.enum.includes("upstreams:import:write"));
  const upstream = document.components.schemas.UpstreamProvider; for (const field of ["import_source_identity_hash", "import_source_document_sha256"]) assert.ok(upstream.required.includes(field));
});

test("retired migration and archive-import surfaces are absent from the public contract", () => {
  const document = cloneDocument();
  const retiredPaths = [
    "/internal/v1/migrations/" + "openai-codex/prepare",
    "/internal/v1/migrations/" + "openai-codex/apply",
    "/internal/v1/imports/" + "session-archive/quarantine",
    "/internal/v1/imports/" + "session-archive/quarantine/{quarantine_id}",
    "/internal/v1/imports/" + "session-archive/quarantine/{quarantine_id}/resolutions",
  ];
  for (const path of retiredPaths) assert.ok(!(path in document.paths));
  for (const schema of [
    "NativeCodex" + "UpgradeTarget",
    "NativeCodex" + "UpgradePrepareRequest",
    "NativeCodex" + "UpgradePlan",
    "NativeCodex" + "UpgradeApplyRequest",
    "NativeCodex" + "UpgradeResult",
    "SessionArchive" + "QuarantineRecord",
    "ResolveSessionArchive" + "QuarantineRequest",
    "SessionArchive" + "QuarantineResolution",
  ]) assert.ok(!(schema in document.components.schemas));
  const scopes: string[] = document.components.schemas.ServiceScope.enum;
  assert.ok(!scopes.some((scope) => scope.startsWith("imports:session_archive:" + "quarantine:")));
});

test("group routing strategy contracts require tenant scope and dual CAS without credential strategies", () => {
  const document = cloneDocument();
  for (const family of ["provider-groups", "route-groups"]) {
    const operation = document.paths[`/internal/v1/${family}/{group_id}/routing-strategy`].put;
    assert.deepEqual(operation.security, [{ serviceBearer: [] }]);
    assert.equal(operation["x-required-scope"], "routes:write");
    assert.equal(operation.requestBody.content["application/json"].schema.$ref, "#/components/schemas/UpdateGroupRoutingStrategyRequest");
    assert.equal(operation.responses["409"].$ref, "#/components/responses/Conflict");
    assert.equal(operation.responses["404"].$ref, "#/components/responses/NotFound");
  }
  assert.ok(!document.paths["/internal/v1/credential-groups/{group_id}/routing-strategy"]);
  const request = document.components.schemas.UpdateGroupRoutingStrategyRequest;
  assert.equal(request.additionalProperties, false);
  for (const field of ["tenant_external_id", "expected_updated_at", "expected_strategy_version", "routing_priority"]) assert.ok(request.required.includes(field));
  assert.equal(request.properties.expected_strategy_version.minimum, 0);
  assert.equal(request.properties.routing_priority.format, "int32");
  for (const field of ["routing_strategy", "routing_priority", "strategy_version"]) assert.ok(document.components.schemas.Group.required.includes(field));
  assert.deepEqual(document.components.schemas.NullableGroupRoutingStrategy.oneOf, [{ $ref: "#/components/schemas/GroupRoutingStrategy" }, { type: "null" }]);
  const catalog = document.paths["/internal/v1/plugins/group-routing-strategies"].get;
  assert.equal(catalog["x-required-scope"], "routes:read");
  assert.deepEqual(catalog.security, [{ serviceBearer: [] }]);
  assert.deepEqual(document.components.schemas.GroupRoutingStrategyCatalogEntry.required, ["id", "version", "schema", "default"]);
});

test("ContractFailure remains a distinct error type", () => assert.ok(new ContractFailure("x") instanceof Error));

test("generation quarantine has dedicated tenant-bound reconciliation authority", () => {
  const document = cloneDocument();
  const base = "/internal/v1/generations/quarantine";
  for (const [operation, scope] of [
    [document.paths[base].get, "generations:quarantine:read"],
    [document.paths[`${base}/{job_id}`].get, "generations:quarantine:read"],
    [document.paths[`${base}/{job_id}/resolutions`].post, "generations:reconcile"],
  ] as const) {
    assert.deepEqual(operation.security, [{ serviceBearer: [] }]);
    assert.equal(operation["x-required-scope"], scope);
    assert.equal(operation["x-persistent-service-only"], true);
    assert.ok(document.components.schemas.ServiceScope.enum.includes(scope));
  }
  const operation = document.paths[`${base}/{job_id}/resolutions`].post;
  assert.ok(operation.parameters.some((parameter: Obj) => parameter.$ref === "#/components/parameters/RequiredIdempotencyKey"));
  const body = operation.requestBody.content["application/json"].schema;
  assert.equal(body.additionalProperties, false);
  assert.deepEqual(body.properties.action.enum, ["confirmed_submitted"]);
  for (const field of ["expected_revision", "tenant_external_id", "evidence_digest"]) assert.ok(body.required.includes(field));
  for (const field of ["request_object", "credential", "submission_nonce"]) assert.ok(!(field in document.components.schemas.GenerationQuarantine.properties));
});

test("image quarantine reconciliation never implies successful delivery or a resend", () => {
  const document = cloneDocument();
  const base = "/internal/v1/image-generation-quarantine";
  for (const [operation, scope] of [
    [document.paths[base].get, "generations:quarantine:read"],
    [document.paths[`${base}/{request_id}`].get, "generations:quarantine:read"],
    [document.paths[`${base}/{request_id}/resolve`].post, "generations:reconcile"],
  ] as const) {
    assert.deepEqual(operation.security, [{ serviceBearer: [] }]);
    assert.equal(operation["x-required-scope"], scope);
    assert.equal(operation["x-persistent-service-only"], true);
    assert.ok(document.components.schemas.ServiceScope.enum.includes(scope));
  }
  const operation = document.paths[`${base}/{request_id}/resolve`].post;
  assert.ok(operation.parameters.some((parameter: Obj) => parameter.$ref === "#/components/parameters/RequiredIdempotencyKey"));
  assert.ok(operation.responses["409"]);
  const body = document.components.schemas.ResolveImageGenerationQuarantine;
  assert.equal(body.additionalProperties, false);
  assert.deepEqual(body.properties.action.enum, ["not_delivered", "settle_confirmed"]);
  assert.deepEqual(body.required, ["tenant_external_id", "expected_revision", "action", "confirmed_cost_micros", "currency", "evidence_digest"]);
  assert.equal(body.properties.confirmed_cost_micros.format, "int64");
  assert.equal(body.properties.confirmed_cost_micros.minimum, 0);
  assert.equal(body.properties.confirmed_cost_micros.maximum, Number.MAX_SAFE_INTEGER);
  assert.equal(document.components.schemas.ImageGenerationQuarantineResolution.properties.confirmed_cost_micros.maximum, Number.MAX_SAFE_INTEGER);
  assert.equal(body.allOf[0].then.properties.confirmed_cost_micros.const, 0);
  assert.deepEqual(document.components.schemas.ImageGenerationQuarantineResolution.properties.resulting_status.enum, ["failed"]);
  const metadata = document.components.schemas.ImageGenerationQuarantine;
  assert.equal(metadata.additionalProperties, false);
  assert.ok(metadata.required.includes("status"));
  assert.ok(metadata.required.includes("resolution"));
  assert.deepEqual(metadata.properties.status.enum, ["awaiting_confirmation", "resolved"]);
  assert.deepEqual(metadata.properties.resolution.oneOf, [
    { $ref: "#/components/schemas/ImageGenerationQuarantineResolution" },
    { type: "null" },
  ]);
  for (const field of ["credential", "request_object", "prompt", "routing_snapshot", "submission_nonce", "source_image"]) assert.ok(!(field in metadata.properties));
});

test("both quarantine APIs enforce shared tenant authority and keep separate idempotency domains", () => {
  const generation = readFileSync(`${repository}/src/api/generation_quarantine.rs`, "utf8");
  const image = readFileSync(`${repository}/src/api/image_generation_quarantine.rs`, "utf8");
  const functionBody = (source: string, name: string) => {
    const match = source.match(new RegExp(`^pub\\(super\\) (?:async )?fn ${name}\\([\\s\\S]*?\\{\\n([\\s\\S]*?)^}`, "m"));
    const body = match?.[1];
    assert.ok(body !== undefined, `missing function ${name}`);
    return body;
  };
  const actor = functionBody(generation, "actor");
  assert.match(actor, /require_service\(headers,\s*state,\s*scope\)\.await\?/);
  assert.match(actor, /if service\.tenant_external_id\.as_deref\(\) != Some\(tenant\)\s*\{\s*return Err\(AppError::Forbidden\);/);
  assert.match(actor, /service\.service_id\.ok_or\(AppError::Forbidden\)\?/);
  assert.match(actor, /service\.credential_generation\.ok_or\(AppError::Forbidden\)\?/);
  assert.match(image, /use super::generation_quarantine::\{[^}]*\bactor\b[^}]*\bidempotency_hash\b[^}]*\};/);
  assert.match(functionBody(generation, "idempotency_hash"), /blake3::derive_key\(context,\s*pepper\)/);
  assert.match(image, /const IDEMPOTENCY_CONTEXT: &str = "image-generation-quarantine-idempotency-v1";/);
  for (const [source, suffix, domain] of [
    [generation, "generation_quarantine", '"generation-quarantine-idempotency-v1"'],
    [image, "image_generation_quarantine", "IDEMPOTENCY_CONTEXT"],
  ] as const) {
    for (const operation of ["list", "get"]) {
      assert.match(functionBody(source, `${operation}_${suffix}`), /^\s*actor\(\s*&headers,\s*&state,\s*&query\.tenant_external_id,\s*"generations:quarantine:read",?\s*\)\s*\.await\?;/);
    }
    const resolve = functionBody(source, `resolve_${suffix}`);
    assert.match(resolve, /^\s*let \(actor_service_id, actor_credential_generation\) = actor\(\s*&headers,\s*&state,\s*&body\.tenant_external_id,\s*"generations:reconcile",?\s*\)\s*\.await\?;/);
    assert.match(resolve, new RegExp(`idempotency_hash\\(\\s*&headers,\\s*state\\.config\\.key_pepper\\.as_bytes\\(\\),\\s*${domain},?\\s*\\)\\?`));
    assert.match(resolve, /\bactor_service_id,\s*actor_credential_generation,\s*idempotency_hash: &idempotency_hash,/);
  }
});

// Discovery embeds the generated JSON; keep it semantically equal to YAML.
test("session context contracts expose bounded signed reads and separate title execution authority", () => {
  const document = cloneDocument();
  for (const prefix of ["/internal/v1", "/self/v1"]) {
    const base = `${prefix}/sessions/{session_id}/requests/{request_id}/context`;
    for (const suffix of ["", "/content"]) {
      const operation = document.paths[base + suffix].get;
      assert.deepEqual(operation.security, prefix === "/internal/v1" ? [{ serviceBearer: [] }] : [{ clientBearer: [] }]);
      assert.equal(operation["x-required-scope"], prefix === "/internal/v1" ? "requests:read" : undefined);
      assert.equal(operation.responses["200"].content["application/json"].schema.$ref,
        `#/components/schemas/${suffix ? "SessionContextContent" : "SessionContextPage"}`);
      assert.ok(operation.responses["404"]);
      assert.ok(operation.responses["409"]);
    }
  }
  const title = document.paths["/internal/v1/sessions/{session_id}/title"];
  assert.equal(title.get["x-required-scope"], "requests:read");
  assert.equal(title.post["x-required-scope"], "filter_assistant:execute");
  assert.deepEqual(title.post["x-additional-required-scopes"], ["requests:read"]);
  const schemas = document.components.schemas;
  assert.equal(schemas.SessionContextPage.properties.items.maxItems, 32);
  assert.equal(schemas.SessionContextContent.properties.content.maxLength, 16384);
  assert.deepEqual(schemas.SessionContextContent.properties.representation.enum, ["semantic_context", "message_text"]);
  assert.equal(schemas.SessionGeneratedTitle.properties.title.maxLength, 80);
  assert.ok(schemas.SessionContextItem.required.includes("text_cursor"));
});

test("runtime discovery JSON matches the canonical OpenAPI contract", () => {
  const embedded = JSON.parse(readFileSync(new URL("../../openapi/openapi.json", import.meta.url), "utf8"));
  assert.deepEqual(embedded, cloneDocument());
});

test("request execution completion remains distinct from unknown financial settlement", () => {
  const schemas = cloneDocument().components.schemas;
  const summary = schemas.RequestSummary;
  assert.deepEqual(summary.properties.operational_terminal.oneOf, [
    { $ref: "#/components/schemas/RequestOperationalTerminal" },
    { type: "null" },
  ]);
  // RequestEvent shares RequestSummary but does not publish this observation.
  // Do not accidentally require an unimplemented operational SSE feed.
  assert.ok(!summary.required.includes("operational_terminal"));
  assert.deepEqual(schemas.RequestEvent.allOf[0], { $ref: "#/components/schemas/RequestSummary" });
  assert.deepEqual(schemas.RequestDetail.allOf[0], { $ref: "#/components/schemas/RequestSummary" });
  assert.deepEqual(schemas.RequestEvent.allOf[1].properties.event_kind.enum,
    ["started", "finished", "projected", "archive_bound", "archive_gap"]);
  const terminal = schemas.RequestOperationalTerminal;
  assert.equal(terminal.additionalProperties, false);
  assert.deepEqual(terminal.required, ["completed_at", "stage", "financial_state"]);
  assert.deepEqual(Object.keys(terminal.properties).sort(), [...terminal.required].sort());
  assert.equal(terminal.properties.completed_at.type, "integer");
  assert.equal(terminal.properties.completed_at.format, "int64");
  assert.deepEqual(terminal.properties.stage.type, ["string", "null"]);
  assert.deepEqual(terminal.properties.stage.enum,
    ["upstream_response_headers", "upstream_response_body", "response_delivery", "buffered_response_ready", null]);
  assert.equal(terminal.properties.financial_state.$ref, "#/components/schemas/RequestFinancialState");
  assert.deepEqual(schemas.RequestFinancialState.enum, ["pending", "unknown", "applied"]);
  assert.deepEqual(summary.properties.completed_at.type, ["integer", "null"]);
  assert.match(summary.properties.completed_at.description, /May remain null after execution/u);
  assert.match(schemas.RequestFinancialState.description, /does not imply zero usage or zero cost/u);
  assert.deepEqual(summary.properties.cost.oneOf, [{ $ref: "#/components/schemas/Money" }, { type: "null" }]);
  assert.deepEqual(schemas.RequestBilling.properties.cost.oneOf,
    [{ $ref: "#/components/schemas/Money" }, { type: "null" }]);
  assert.deepEqual(schemas.RequestUsage.properties.tokens.oneOf,
    [{ $ref: "#/components/schemas/RequestTokenUsage" }, { type: "null" }]);
  // Execution metadata must not expose the private claim, receipt, or locator.
  for (const field of ["receipt_id", "fence", "owner_token", "contract_digest", "response_object", "usage", "cost"]) {
    assert.ok(!(field in terminal.properties));
  }
  assert.deepEqual(summary.properties.failure_diagnostic.oneOf,
    [{ $ref: "#/components/schemas/RequestFailureDiagnostic" }, { type: "null" }]);
  const diagnostic = schemas.RequestFailureDiagnostic;
  assert.deepEqual(diagnostic.required, ["stage", "source", "reason"]);
  assert.equal(diagnostic.additionalProperties, false);
  assert.ok(diagnostic.properties.reason.enum.includes("client_disconnected"));
  assert.deepEqual(diagnostic.properties.reason.enum,
    summary.properties.terminal_cause_code.enum.filter((value: unknown) => value !== null));
  assert.deepEqual(diagnostic.properties.stage.enum,
    ["pre_admission", ...terminal.properties.stage.enum]);
});


test("operator Responses declares SSE without relaxing other inference transports", () => {
  const document = cloneDocument();
  const responses = document.paths["/internal/v1/inference/responses"].post;
  assert.deepEqual(responses.requestBody.content["application/json"].schema.properties.request.properties.stream, { type: "boolean" });
  assert.ok(responses.responses["200"].content["application/json"]);
  assert.deepEqual(responses.responses["200"].content["text/event-stream"].schema, { type: "string" });
  assert.deepEqual(responses.security, [{ serviceBearer: [] }]);
  assert.equal(responses["x-required-scope"], "keys:write");
  for (const path of ["/internal/v1/inference/chat/completions", "/internal/v1/inference/messages"]) {
    const operation = document.paths[path].post;
    assert.deepEqual(operation.requestBody.content["application/json"].schema.properties.request.properties.stream, { type: "boolean", const: false });
    assert.equal(operation.responses["200"].content["text/event-stream"], undefined);
  }
});
