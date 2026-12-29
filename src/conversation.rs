use std::collections::{BTreeMap, BTreeSet};

use serde::de::{self, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, value::RawValue};

pub(crate) const THREAD_ID_SOURCES: [&str; 4] = [
    "header:thread-id",
    "body:client_metadata.thread_id",
    "body:metadata.thread_id",
    "body:thread_id",
];

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ConversationHints {
    pub session_id: Option<String>,
    pub turn_id: Option<String>,
    pub parent_turn_id: Option<String>,
    pub branch_id: Option<String>,
    pub compaction: bool,
    /// An explicit client assertion that this turn was spawned as a subagent.
    /// The database only honors it when `parent_turn_id` resolves to an
    /// observation no later than this turn and owned by the same tenant,
    /// principal, and stable key.
    #[serde(default)]
    pub subagent: bool,
    /// Human-readable and explicitly reported execution metadata. These
    /// values are diagnostic labels only; they never participate in tenant,
    /// credential, routing, or billing authorization.
    #[serde(default)]
    pub session_name: Option<String>,
    #[serde(default)]
    pub trace_id: Option<String>,
    #[serde(default)]
    pub span_id: Option<String>,
    #[serde(default)]
    pub parent_span_id: Option<String>,
    #[serde(default)]
    pub agent_id: Option<String>,
    #[serde(default)]
    pub parent_agent_id: Option<String>,
    #[serde(default)]
    pub task_kind: Option<String>,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
}

impl ConversationHints {
    pub fn execution_metadata(&self) -> Option<ExecutionMetadata> {
        let metadata = ExecutionMetadata {
            session_name: self.session_name.clone(),
            trace_id: self.trace_id.clone(),
            span_id: self.span_id.clone(),
            parent_span_id: self.parent_span_id.clone(),
            agent_id: self.agent_id.clone(),
            parent_agent_id: self.parent_agent_id.clone(),
            task_kind: self.task_kind.clone(),
            labels: self.labels.clone(),
            source: "declared".to_owned(),
        };
        metadata.has_values().then_some(metadata)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ExecutionMetadata {
    pub session_name: Option<String>,
    pub trace_id: Option<String>,
    pub span_id: Option<String>,
    pub parent_span_id: Option<String>,
    pub agent_id: Option<String>,
    pub parent_agent_id: Option<String>,
    pub task_kind: Option<String>,
    pub labels: BTreeMap<String, String>,
    /// `declared` means the downstream application supplied these values.
    /// Prefix-tree and relationship inference remains separately represented
    /// by conversation edges and their confidence/evidence.
    pub source: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ExecutionStructure {
    /// Stable session/thread identifier supplied by a compatible client (for
    /// example `X-Codex-Session-Id` or Responses `prompt_cache_key`).
    pub session_id: Option<String>,
    pub turn_id: Option<String>,
    pub parent_turn_id: Option<String>,
    pub response_id: Option<String>,
    pub branch_id: Option<String>,
    pub compaction: bool,
    pub client_name: Option<String>,
    /// Structural values originate in client/protocol hints. Prefix-tree and
    /// relationship inference remains represented by edges with confidence.
    pub source: String,
}

impl ExecutionStructure {
    pub fn has_values(&self) -> bool {
        self.session_id.is_some()
            || self.turn_id.is_some()
            || self.parent_turn_id.is_some()
            || self.response_id.is_some()
            || self.branch_id.is_some()
            || self.compaction
            || self.client_name.is_some()
    }
}

impl ExecutionMetadata {
    fn has_values(&self) -> bool {
        self.session_name.is_some()
            || self.trace_id.is_some()
            || self.span_id.is_some()
            || self.parent_span_id.is_some()
            || self.agent_id.is_some()
            || self.parent_agent_id.is_some()
            || self.task_kind.is_some()
            || !self.labels.is_empty()
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct SemanticAtom {
    pub role: String,
    pub kind: String,
    pub content: Value,
    pub content_hash: String,
    pub instance_hash: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct PrefixNode {
    pub node_hash: String,
    pub parent_hash: Option<String>,
    pub atom_hash: String,
    pub depth: usize,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RelationKind {
    Continues,
    Retry,
    Edit,
    Branch,
    Compacts,
    Subagent,
    Candidate,
}

pub fn extract_atoms(request: &Value) -> Vec<SemanticAtom> {
    let Some(value) = request.get("messages").or_else(|| request.get("input")) else {
        return Vec::new();
    };
    match value {
        // Clone one entry at a time. Cloning the array first keeps every
        // message alive twice while the atoms are built.
        Value::Array(values) => values.iter().cloned().map(atom_from_entry).collect(),
        Value::String(text) => {
            vec![atom_from_entry(
                serde_json::json!({"role": "user", "content": text}),
            )]
        }
        Value::Object(_) => vec![atom_from_entry(value.clone())],
        _ => Vec::new(),
    }
}

fn atom_from_entry(entry: Value) -> SemanticAtom {
    let role = entry
        .get("role")
        .and_then(Value::as_str)
        .unwrap_or("user")
        .to_owned();
    let kind = entry
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("message")
        .to_owned();
    // One canonical copy. Volatile ids are removed in place after the exact
    // hash, instead of cloning the message for a second canonical tree.
    let mut content = canonicalize(entry, false);
    let instance_hash = digest_value(&content);
    strip_volatile_ids(&mut content);
    let content_hash = digest_value(&content);
    SemanticAtom {
        role,
        kind,
        content,
        content_hash,
        instance_hash,
    }
}

fn strip_volatile_ids(value: &mut Value) {
    match value {
        Value::Array(values) => {
            for value in values {
                strip_volatile_ids(value);
            }
        }
        Value::Object(values) => {
            values.retain(|key, _| {
                !matches!(
                    key.as_str(),
                    "id" | "call_id" | "tool_call_id" | "request_id" | "created_at"
                )
            });
            for value in values.values_mut() {
                strip_volatile_ids(value);
            }
        }
        _ => {}
    }
}

pub fn build_prefix(atoms: &[SemanticAtom]) -> Vec<PrefixNode> {
    let mut parent: Option<String> = None;
    atoms
        .iter()
        .enumerate()
        .map(|(index, atom)| {
            let node_hash = digest_parts(parent.as_deref(), &atom.content_hash);
            let node = PrefixNode {
                node_hash: node_hash.clone(),
                parent_hash: parent.clone(),
                atom_hash: atom.content_hash.clone(),
                depth: index + 1,
            };
            parent = Some(node_hash);
            node
        })
        .collect()
}

pub fn infer_relation(previous: &[SemanticAtom], current: &[SemanticAtom]) -> (RelationKind, f32) {
    let shared = previous
        .iter()
        .zip(current)
        .take_while(|(left, right)| left.content_hash == right.content_hash)
        .count();
    if shared == previous.len() && shared == current.len() {
        return (RelationKind::Retry, 0.98);
    }
    if shared == previous.len() && current.len() > previous.len() {
        return (RelationKind::Continues, 0.95);
    }
    if shared > 0 && shared + 1 >= previous.len().min(current.len()) {
        return (RelationKind::Edit, 0.82);
    }
    if shared >= 2 {
        return (RelationKind::Branch, 0.72);
    }
    (RelationKind::Candidate, 0.35)
}

fn canonicalize(value: Value, remove_volatile_ids: bool) -> Value {
    match value {
        Value::Array(values) => Value::Array(
            values
                .into_iter()
                .map(|value| canonicalize(value, remove_volatile_ids))
                .collect(),
        ),
        Value::Object(values) => {
            let mut canonical = Map::new();
            let mut entries: Vec<_> = values.into_iter().collect();
            entries.sort_by(|left, right| left.0.cmp(&right.0));
            for (key, value) in entries {
                if remove_volatile_ids
                    && matches!(
                        key.as_str(),
                        "id" | "call_id" | "tool_call_id" | "request_id" | "created_at"
                    )
                {
                    continue;
                }
                canonical.insert(key, canonicalize(value, remove_volatile_ids));
            }
            Value::Object(canonical)
        }
        value => value,
    }
}

fn digest_value(value: &Value) -> String {
    let mut hasher = blake3::Hasher::new();
    // Same compact bytes as `to_vec`, without a second buffer of the message.
    serde_json::to_writer(HasherWriter(&mut hasher), value)
        .expect("serializing a JSON value cannot fail");
    hasher.finalize().to_hex().to_string()
}

struct HasherWriter<'a>(&'a mut blake3::Hasher);

impl std::io::Write for HasherWriter<'_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.update(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub(crate) enum RequestAtomError<E> {
    Json(serde_json::Error),
    Visitor(E),
}

/// Visits semantic atoms one message at a time.
///
/// `messages` wins over `input`, matching [`extract_atoms`]. Other fields,
/// including a large tool list, stay raw slices and are never parsed. The
/// callback owns each atom; dropping it releases that message before the next
/// one is parsed.
pub(crate) fn try_for_each_request_atom<E>(
    request_json: &[u8],
    mut visit: impl FnMut(SemanticAtom) -> Result<(), E>,
) -> Result<(), RequestAtomError<E>> {
    let Some(range) = select_message_field(request_json).map_err(RequestAtomError::Json)? else {
        return Ok(());
    };
    let raw = &request_json[range];
    match first_significant(raw) {
        None => Err(RequestAtomError::Json(json_error())),
        Some(b'[') => for_each_array(raw, &mut visit),
        Some(b'"') => {
            let text: String = serde_json::from_slice(raw).map_err(RequestAtomError::Json)?;
            visit(atom_from_entry(
                serde_json::json!({"role": "user", "content": text}),
            ))
            .map_err(RequestAtomError::Visitor)
        }
        Some(b'{') => {
            let value: Value = serde_json::from_slice(raw).map_err(RequestAtomError::Json)?;
            visit(atom_from_entry(value)).map_err(RequestAtomError::Visitor)
        }
        Some(_) => {
            let mut deserializer = serde_json::Deserializer::from_slice(raw);
            IgnoredAny::deserialize(&mut deserializer).map_err(RequestAtomError::Json)?;
            deserializer.end().map_err(RequestAtomError::Json)
        }
    }
}

fn for_each_array<E>(
    raw: &[u8],
    visit: &mut impl FnMut(SemanticAtom) -> Result<(), E>,
) -> Result<(), RequestAtomError<E>> {
    struct SeqVisitor<'a, F, E> {
        visit: &'a mut F,
        error: &'a mut Option<E>,
    }

    impl<'de, F, E> Visitor<'de> for SeqVisitor<'_, F, E>
    where
        F: FnMut(SemanticAtom) -> Result<(), E>,
    {
        type Value = ();

        fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
            formatter.write_str("message array")
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
            while let Some(value) = seq.next_element::<Value>()? {
                if let Err(failure) = (self.visit)(atom_from_entry(value)) {
                    *self.error = Some(failure);
                    return Err(de::Error::custom("request atom visitor failed"));
                }
            }
            Ok(())
        }
    }

    let mut visitor_error = None;
    let mut deserializer = serde_json::Deserializer::from_slice(raw);
    let parsed = deserializer.deserialize_seq(SeqVisitor {
        visit,
        error: &mut visitor_error,
    });
    if let Some(error) = visitor_error {
        return Err(RequestAtomError::Visitor(error));
    }
    parsed.map_err(RequestAtomError::Json)?;
    deserializer.end().map_err(RequestAtomError::Json)
}

fn json_error() -> serde_json::Error {
    serde_json::from_slice::<Value>(b"invalid").expect_err("invalid JSON must fail")
}

fn select_message_field(input: &[u8]) -> Result<Option<std::ops::Range<usize>>, serde_json::Error> {
    struct Selector<'a> {
        input: &'a [u8],
    }

    impl<'de> Visitor<'de> for Selector<'de> {
        type Value = Option<std::ops::Range<usize>>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
            formatter.write_str("conversation request JSON")
        }

        fn visit_bool<E: de::Error>(self, _value: bool) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_i64<E: de::Error>(self, _value: i64) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_u64<E: de::Error>(self, _value: u64) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_f64<E: de::Error>(self, _value: f64) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_str<E: de::Error>(self, _value: &str) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            while seq.next_element::<IgnoredAny>()?.is_some() {}
            Ok(None)
        }

        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            let mut messages = None;
            let mut input_field = None;
            while let Some(key) = map.next_key::<String>()? {
                let raw: &RawValue = map.next_value()?;
                let range = raw_range(self.input, raw).ok_or_else(|| {
                    de::Error::custom("semantic field is not inside the request body")
                })?;
                match key.as_str() {
                    "messages" => messages = Some(range),
                    "input" => input_field = Some(range),
                    _ => {}
                }
            }
            Ok(messages.or(input_field))
        }
    }

    let mut deserializer = serde_json::Deserializer::from_slice(input);
    let selected = deserializer.deserialize_any(Selector { input })?;
    deserializer.end()?;
    Ok(selected)
}

fn raw_range(input: &[u8], raw: &RawValue) -> Option<std::ops::Range<usize>> {
    let text = raw.get().as_bytes();
    let base = input.as_ptr() as usize;
    let start = text.as_ptr() as usize;
    let end = start.checked_add(text.len())?;
    let input_end = base.checked_add(input.len())?;
    if start < base || end > input_end {
        return None;
    }
    Some(start - base..end - base)
}

fn first_significant(input: &[u8]) -> Option<u8> {
    input.get(skip_ws(input, 0)).copied()
}

fn skip_ws(input: &[u8], mut index: usize) -> usize {
    while index < input.len() && matches!(input[index], b' ' | b'\n' | b'\r' | b'\t') {
        index += 1;
    }
    index
}

/// 会话正文里的一个片段。文本直接放在 `text` 里。
/// 媒体片段保存序号、媒体类型、字节长度、blake3 和对象 locator。
/// `media_bytes` 只在写入对象之前短暂存在，不会进入 CNPG。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionBodyPart {
    pub part_index: u32,
    pub kind: String,
    pub text: Option<String>,
    pub media_type: Option<String>,
    pub byte_length: Option<u64>,
    pub content_blake3: Option<String>,
    pub object_locator: Option<String>,
    pub call_id: Option<String>,
    pub tool_call_id: Option<String>,
    pub media_bytes: Option<Vec<u8>>,
    pub reasoning_source: Option<String>,
    pub tool_name: Option<String>,
    pub arguments: Option<Value>,
    pub arguments_text: Option<String>,
    pub arguments_encoding: Option<String>,
    pub completeness: Option<String>,
    pub result_content: Option<Value>,
    pub result_status: Option<String>,
}

/// 一轮对话。同一个用户回合里的多个片段按 `part_index` 排在一起。
/// `origin` 是 `request`（来自原始请求 JSON）或 `return`（来自原始返回 JSON）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionBodyTurn {
    pub role: String,
    pub origin: String,
    pub parts: Vec<SessionBodyPart>,
}

/// 从原始请求 JSON 和原始返回 JSON 整理出的会话正文。
/// 这不是那两份原始文档。各上游的私有字段已经去掉。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionBody {
    pub turns: Vec<SessionBodyTurn>,
}

/// 训练导出用的一轮。只包含 CNPG 里已经写下的文本和媒体 locator。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TrainingUtterance {
    pub role: String,
    pub origin: String,
    pub parts: Vec<Value>,
}

/// 会话正文归档里一条媒体引用。相同 blake3 对应一个对象。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionMediaLocator {
    pub turn_id: String,
    pub part_index: i64,
    pub media_type: String,
    pub byte_length: i64,
    pub content_blake3: String,
    pub object_locator: String,
}

const PRIVATE_PROVIDER_KEYS: &[&str] = &[
    "encrypted_content",
    "encrypted_reasoning",
    "thought_signature",
    "reasoning_opaque",
];

/// 把原始请求 JSON 和原始返回 JSON 收成会话正文。
/// 不读对象存储。媒体字节留在 `media_bytes`，由 worker 写成 blake3 对象后再填 locator。
/// 以后若 CNPG 中的会话正文需要重做，可以对已经读出的两份文档再调用这里。这里不做历史回填。
pub fn session_body_from_documents(request: &Value, return_document: &Value) -> SessionBody {
    let mut turns = Vec::new();
    append_request_turns(&mut turns, request);
    append_return_turns(&mut turns, return_document);
    SessionBody { turns }
}

/// 原始返回 JSON 的字节。JSON 直接解析；SSE 收成一份 JSON，供 [`session_body_from_documents`] 使用。
pub fn raw_return_document(bytes: &[u8]) -> Option<Value> {
    let trimmed = trim_ascii_start(bytes);
    if trimmed
        .first()
        .is_some_and(|byte| matches!(byte, b'{' | b'['))
    {
        return serde_json::from_slice(trimmed).ok();
    }
    if !bytes.windows(5).any(|window| window == b"data:") {
        return None;
    }
    let mut accumulator = ReturnDocumentAccumulator::default();
    for line in bytes.split(|byte| *byte == b'\n') {
        let line = trim_ascii(line);
        let Some(payload) = line.strip_prefix(b"data:") else {
            continue;
        };
        let payload = trim_ascii(payload);
        if payload == b"[DONE]" || payload.is_empty() {
            continue;
        }
        let Ok(value) = serde_json::from_slice::<Value>(payload) else {
            continue;
        };
        accumulator.push(value);
    }
    accumulator.finish()
}

#[derive(Default)]
pub(crate) struct ReturnDocumentAccumulator {
    completed: Option<Value>,
    text: String,
    chat_message: Map<String, Value>,
    chat_tools: BTreeMap<u64, Map<String, Value>>,
    anthropic_message: Option<Value>,
    blocks: BTreeMap<u64, Value>,
    tool_inputs: BTreeMap<u64, String>,
    responses: BTreeMap<u64, Value>,
    finished_items: BTreeSet<u64>,
    response_parts: BTreeMap<(u64, bool, u64), Value>,
}

impl ReturnDocumentAccumulator {
    pub(crate) fn push(&mut self, value: Value) {
        let Self {
            completed,
            text,
            chat_message,
            chat_tools,
            anthropic_message,
            blocks,
            tool_inputs,
            responses,
            finished_items,
            response_parts,
        } = self;
        let event = value.get("type").and_then(Value::as_str).unwrap_or("");
        if let Some(response) = value.get("response").filter(|response| {
            response.get("output").is_some() || response.get("choices").is_some()
        }) {
            if event.is_empty() || event == "response.completed" {
                *completed = Some(response.clone());
            } else if let Some(items) = response.get("output").and_then(Value::as_array) {
                for (position, item) in items.iter().enumerate() {
                    let index = item
                        .get("id")
                        .and_then(Value::as_str)
                        .and_then(|id| {
                            responses.iter().find_map(|(index, observed)| {
                                (observed.get("id").and_then(Value::as_str) == Some(id))
                                    .then_some(*index)
                            })
                        })
                        .unwrap_or(position as u64);
                    if finished_items.contains(&index) {
                        continue;
                    }
                    let target = responses
                        .entry(index)
                        .or_insert_with(|| Value::Object(Map::new()));
                    if let (Some(target), Some(snapshot)) =
                        (target.as_object_mut(), item.as_object())
                    {
                        for (key, value) in snapshot {
                            let empty = value.is_null()
                                || value.as_str().is_some_and(str::is_empty)
                                || value.as_array().is_some_and(Vec::is_empty);
                            if !empty || !target.contains_key(key) {
                                target.insert(key.clone(), value.clone());
                            }
                            if !empty && matches!(key.as_str(), "content" | "summary") {
                                let summary = key == "summary";
                                response_parts.retain(|(output, is_summary, _), _| {
                                    *output != index || *is_summary != summary
                                });
                            }
                        }
                    }
                }
            }
            return;
        }
        if value.get("output").is_some()
            || (value.get("role").is_some() && value.get("content").is_some())
        {
            *completed = Some(value);
            return;
        }
        if matches!(
            event,
            "response.output_item.added" | "response.output_item.done"
        ) {
            if let (Some(index), Some(item)) = (
                value.get("output_index").and_then(Value::as_u64),
                value.get("item"),
            ) {
                if event == "response.output_item.done" {
                    finished_items.insert(index);
                    response_parts.retain(|(output, _, _), _| *output != index);
                } else if finished_items.contains(&index) {
                    return;
                }
                responses.insert(index, item.clone());
            }
            return;
        }
        if matches!(
            event,
            "response.function_call_arguments.delta"
                | "response.reasoning_summary_text.delta"
                | "response.output_text.delta"
        ) {
            let index = value
                .get("output_index")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            if finished_items.contains(&index) {
                return;
            }
            let item = responses.entry(index).or_insert_with(|| match event {
                "response.function_call_arguments.delta" => serde_json::json!({"type":"function_call","arguments":"","status":"partial"}),
                "response.reasoning_summary_text.delta" => serde_json::json!({"type":"reasoning","summary":[],"status":"partial"}),
                _ => serde_json::json!({"type":"message","role":"assistant","content":[],"status":"partial"}),
            });
            if let Some(id) = value.get("item_id") {
                item["id"] = id.clone();
            }
            if let Some(fragment) = value.get("delta").and_then(Value::as_str) {
                if event == "response.function_call_arguments.delta" {
                    let previous = item
                        .get("arguments")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned();
                    item["arguments"] = Value::String(previous + fragment);
                } else {
                    let summary = event == "response.reasoning_summary_text.delta";
                    let position = value
                        .get(if summary {
                            "summary_index"
                        } else {
                            "content_index"
                        })
                        .and_then(Value::as_u64)
                        .unwrap_or(0);
                    let part = response_parts.entry((index, summary, position)).or_insert_with(|| {
                        serde_json::json!({"type":if summary {"summary_text"} else {"output_text"},"text":""})
                    });
                    let previous = part
                        .get("text")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned();
                    part["text"] = Value::String(previous + fragment);
                }
            }
            return;
        }
        if let Some(choices) = value.get("choices").and_then(Value::as_array) {
            for choice in choices {
                if choice.get("index").and_then(Value::as_u64).unwrap_or(0) != 0 {
                    continue;
                }
                if let Some(message) = choice.get("message").and_then(Value::as_object) {
                    *chat_message = message.clone();
                    chat_tools.clear();
                    if let Some(calls) = message.get("tool_calls").and_then(Value::as_array) {
                        for (index, call) in calls.iter().enumerate() {
                            if let Some(call) = call.as_object() {
                                chat_tools.insert(index as u64, call.clone());
                            }
                        }
                    }
                } else if let Some(delta) = choice.get("delta") {
                    if let Some(role) = delta.get("role") {
                        chat_message.insert("role".into(), role.clone());
                    }
                    append_stream_string(chat_message, "content", delta.get("content"));
                    append_stream_string(
                        chat_message,
                        "reasoning_content",
                        delta.get("reasoning_content"),
                    );
                    if let Some(calls) = delta.get("tool_calls").and_then(Value::as_array) {
                        for call in calls {
                            let Some(index) = call.get("index").and_then(Value::as_u64) else {
                                continue;
                            };
                            let target = chat_tools.entry(index).or_default();
                            append_stream_string(target, "id", call.get("id"));
                            if let Some(kind) = call.get("type") {
                                target.insert("type".into(), kind.clone());
                            }
                            let function = target
                                .entry("function")
                                .or_insert_with(|| Value::Object(Map::new()))
                                .as_object_mut()
                                .expect("tool function object");
                            append_stream_string(function, "name", call.pointer("/function/name"));
                            append_stream_string(
                                function,
                                "arguments",
                                call.pointer("/function/arguments"),
                            );
                        }
                    }
                }
            }
            return;
        }
        match value.get("type").and_then(Value::as_str) {
            Some("message_start") => {
                *anthropic_message = value.get("message").cloned();
                return;
            }
            Some("content_block_start") => {
                if let (Some(index), Some(block)) = (
                    value.get("index").and_then(Value::as_u64),
                    value.get("content_block"),
                ) {
                    blocks.insert(index, block.clone());
                }
                return;
            }
            Some("content_block_delta") => {
                if let Some(index) = value.get("index").and_then(Value::as_u64)
                    && let Some(block) = blocks.get_mut(&index).and_then(Value::as_object_mut)
                {
                    append_stream_string(block, "text", value.pointer("/delta/text"));
                    if let Some(fragment) =
                        value.pointer("/delta/partial_json").and_then(Value::as_str)
                    {
                        tool_inputs.entry(index).or_default().push_str(fragment);
                    }
                }
                return;
            }
            _ => {}
        }
        if let Some(fragment) = value.get("delta").and_then(Value::as_str) {
            text.push_str(fragment);
            return;
        }
        if let Some(fragment) = value
            .pointer("/delta/content")
            .and_then(Value::as_str)
            .or_else(|| value.pointer("/delta/text").and_then(Value::as_str))
        {
            text.push_str(fragment);
        }
    }

    pub(crate) fn try_map_strings<E>(
        &mut self,
        mut transform: impl FnMut(&mut String) -> Result<(), E>,
    ) -> Result<(), E> {
        fn walk<E>(
            value: &mut Value,
            transform: &mut impl FnMut(&mut String) -> Result<(), E>,
        ) -> Result<(), E> {
            match value {
                Value::String(text) => transform(text)?,
                Value::Array(values) => {
                    for value in values {
                        walk(value, transform)?;
                    }
                }
                Value::Object(values) => {
                    for value in values.values_mut() {
                        walk(value, transform)?;
                    }
                }
                _ => {}
            }
            Ok(())
        }
        transform(&mut self.text)?;
        if let Some(value) = &mut self.completed {
            walk(value, &mut transform)?;
        }
        if let Some(value) = &mut self.anthropic_message {
            walk(value, &mut transform)?;
        }
        for value in self.chat_message.values_mut() {
            walk(value, &mut transform)?;
        }
        for call in self.chat_tools.values_mut() {
            for value in call.values_mut() {
                walk(value, &mut transform)?;
            }
        }
        for value in self.blocks.values_mut() {
            walk(value, &mut transform)?;
        }
        for value in self
            .responses
            .values_mut()
            .chain(self.response_parts.values_mut())
        {
            walk(value, &mut transform)?;
        }
        for text in self.tool_inputs.values_mut() {
            transform(text)?;
        }
        Ok(())
    }

    pub(crate) fn finish(self) -> Option<Value> {
        self.finish_with_tool_input(|input| serde_json::from_str::<Value>(input).ok())
    }

    pub(crate) fn finish_with_tool_input(
        self,
        mut decode: impl FnMut(&str) -> Option<Value>,
    ) -> Option<Value> {
        let Self {
            completed,
            text,
            mut chat_message,
            chat_tools,
            anthropic_message,
            mut blocks,
            tool_inputs,
            mut responses,
            finished_items,
            response_parts,
        } = self;
        if let Some(mut value) = completed {
            if let Some(output) = value.get_mut("output").and_then(Value::as_array_mut)
                && output.is_empty()
            {
                output.extend(
                    finished_items
                        .into_iter()
                        .filter_map(|i| responses.remove(&i)),
                );
            }
            return Some(value);
        }
        for ((index, summary, _), part) in response_parts {
            if let Some(item) = responses.get_mut(&index) {
                let field = if summary { "summary" } else { "content" };
                if !item.get(field).is_some_and(Value::is_array) {
                    item[field] = Value::Array(Vec::new());
                }
                item[field].as_array_mut().unwrap().push(part);
            }
        }
        if !responses.is_empty() {
            return Some(
                serde_json::json!({"output":responses.into_values().collect::<Vec<_>>(),"status":"partial"}),
            );
        }
        if !chat_message.is_empty() || !chat_tools.is_empty() {
            chat_message
                .entry("role")
                .or_insert_with(|| "assistant".into());
            if !chat_tools.is_empty() {
                chat_message.insert(
                    "tool_calls".into(),
                    chat_tools.into_values().map(Value::Object).collect(),
                );
            }
            return Some(serde_json::json!({"choices": [{"message": chat_message}]}));
        }
        if anthropic_message.is_some() || !blocks.is_empty() {
            let mut message =
                anthropic_message.unwrap_or_else(|| serde_json::json!({"role": "assistant"}));
            for (index, input) in tool_inputs {
                if let Some(block) = blocks.get_mut(&index) {
                    if let Some(decoded) = decode(&input) {
                        block["input"] = decoded;
                    } else {
                        block["input"] = Value::String(input);
                        block["status"] = "partial".into();
                    }
                }
            }
            if !blocks.is_empty() {
                message["content"] = blocks.into_values().collect();
            }
            return Some(message);
        }
        if text.is_empty() {
            return None;
        }
        Some(serde_json::json!({
            "output": [{
                "type": "message",
                "role": "assistant",
                "content": [{"type": "output_text", "text": text}]
            }]
        }))
    }
}

fn append_stream_string(target: &mut Map<String, Value>, key: &str, fragment: Option<&Value>) {
    let Some(fragment) = fragment.and_then(Value::as_str) else {
        return;
    };
    let value = target
        .entry(key)
        .or_insert_with(|| Value::String(String::new()));
    if !value.is_string() {
        *value = Value::String(String::new());
    }
    if let Value::String(text) = value {
        text.push_str(fragment);
    }
}

impl SessionBody {
    /// Consume the request before the worker loads the (potentially larger) reply.
    pub(crate) fn from_request_document(mut request: Value) -> Self {
        let mut body = Self { turns: Vec::new() };
        let value = if request.get("messages").is_some() {
            request.get_mut("messages")
        } else {
            request.get_mut("input")
        };
        if let Some(value) = value {
            match value.take() {
                Value::String(text) => body.turns.push(turn_from_owned_content(
                    "user".into(),
                    "request",
                    Value::String(text),
                    None,
                    None,
                )),
                Value::Array(items) => append_owned_entry_turns(&mut body.turns, items, "request"),
                value @ Value::Object(_) => {
                    body.turns.push(turn_from_owned_entry(value, "request"))
                }
                _ => {}
            }
        }
        body
    }

    pub(crate) fn append_return_document(&mut self, mut document: Value) {
        if let Some(output) = document.get_mut("output").and_then(Value::as_array_mut)
            && !output.is_empty()
        {
            append_owned_entry_turns(&mut self.turns, std::mem::take(output), "return");
        } else if let Some(message) = document.pointer_mut("/choices/0/message") {
            self.turns
                .push(turn_from_owned_entry(message.take(), "return"));
        } else if document.get("role").is_some() || document.get("content").is_some() {
            self.turns.push(turn_from_owned_entry(document, "return"));
        }
    }

    /// 取出尚未写入对象存储的媒体字节。序号用于把 locator 填回对应片段。
    pub fn take_media_bytes(&mut self) -> Vec<(usize, usize, Vec<u8>)> {
        let mut pending = Vec::new();
        for (turn_index, turn) in self.turns.iter_mut().enumerate() {
            for (part_index, part) in turn.parts.iter_mut().enumerate() {
                if let Some(bytes) = part.media_bytes.take() {
                    pending.push((turn_index, part_index, bytes));
                }
            }
        }
        pending
    }

    pub fn set_media_locator(&mut self, turn_index: usize, part_index: usize, locator: String) {
        if let Some(part) = self
            .turns
            .get_mut(turn_index)
            .and_then(|turn| turn.parts.get_mut(part_index))
        {
            part.object_locator = Some(locator);
        }
    }

    /// 前缀按回合的内容哈希连接。相同文本回合只占一次。
    pub fn into_prefix(&self) -> (Vec<SemanticAtom>, Vec<PrefixNode>) {
        let atoms: Vec<SemanticAtom> = self.turns.iter().map(atom_from_turn).collect();
        let nodes = build_prefix(&atoms);
        (atoms, nodes)
    }

    /// Moves text into archive atoms and releases the body before SQL serialization.
    pub(crate) fn into_archive_parts(
        mut self,
    ) -> (Vec<SemanticAtom>, Vec<PrefixNode>, Vec<SessionMediaLocator>) {
        let atoms: Vec<SemanticAtom> = self
            .turns
            .iter_mut()
            .map(|turn| {
                let parts = turn
                    .parts
                    .iter_mut()
                    .map(|part| {
                        let text = part.text.take();
                        part_value(part, text)
                    })
                    .collect();
                atom_from_turn_content(turn.role.clone(), turn_value(turn, parts))
            })
            .collect();
        let media = self.media_locators(&atoms);
        let nodes = build_prefix(&atoms);
        (atoms, nodes, media)
    }

    pub fn media_locators(&self, atoms: &[SemanticAtom]) -> Vec<SessionMediaLocator> {
        self.turns
            .iter()
            .zip(atoms)
            .flat_map(|(turn, atom)| {
                turn.parts.iter().filter_map(|part| {
                    let content_blake3 = part.content_blake3.as_deref()?;
                    let object_locator = part.object_locator.as_deref()?;
                    let media_type = part
                        .media_type
                        .as_deref()
                        .unwrap_or("application/octet-stream");
                    let byte_length = i64::try_from(part.byte_length.unwrap_or(0)).ok()?;
                    Some(SessionMediaLocator {
                        turn_id: atom.content_hash.clone(),
                        part_index: i64::from(part.part_index),
                        media_type: media_type.to_owned(),
                        byte_length,
                        content_blake3: content_blake3.to_owned(),
                        object_locator: object_locator.to_owned(),
                    })
                })
            })
            .collect()
    }
}

/// 训练导出只看已经写进 CNPG 的回合 JSON。不打开对象存储。
pub fn training_dialogue(turns: &[Value]) -> Vec<TrainingUtterance> {
    turns
        .iter()
        .filter_map(|turn| {
            let role = turn.get("role")?.as_str()?.to_owned();
            let origin = turn
                .get("origin")
                .and_then(Value::as_str)
                .unwrap_or("request")
                .to_owned();
            let parts = turn
                .get("parts")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            Some(TrainingUtterance {
                role,
                origin,
                parts,
            })
        })
        .collect()
}

fn append_request_turns(turns: &mut Vec<SessionBodyTurn>, request: &Value) {
    let Some(value) = request.get("messages").or_else(|| request.get("input")) else {
        return;
    };
    match value {
        Value::String(text) => turns.push(text_turn("user", "request", text)),
        Value::Array(items) => append_entry_turns(turns, items, "request"),
        Value::Object(_) => turns.push(turn_from_entry(value, "request")),
        _ => {}
    }
}

fn append_return_turns(turns: &mut Vec<SessionBodyTurn>, document: &Value) {
    if let Some(output) = document.get("output").and_then(Value::as_array)
        && !output.is_empty()
    {
        append_entry_turns(turns, output, "return");
        return;
    }
    if let Some(message) = document.pointer("/choices/0/message") {
        turns.push(turn_from_entry(message, "return"));
        return;
    }
    if document.get("role").is_some() || document.get("content").is_some() {
        turns.push(turn_from_entry(document, "return"));
    }
}

fn append_entry_turns(turns: &mut Vec<SessionBodyTurn>, items: &[Value], origin: &str) {
    let mut bare_parts = Vec::new();
    for item in items {
        if is_bare_content_part(item) {
            bare_parts.push(item);
            continue;
        }
        flush_bare_parts(turns, &mut bare_parts, origin);
        turns.push(turn_from_entry(item, origin));
    }
    flush_bare_parts(turns, &mut bare_parts, origin);
}

fn flush_bare_parts(turns: &mut Vec<SessionBodyTurn>, parts: &mut Vec<&Value>, origin: &str) {
    if parts.is_empty() {
        return;
    }
    let content = Value::Array(parts.iter().map(|part| (*part).clone()).collect());
    turns.push(turn_from_content("user", origin, &content, None, None));
    parts.clear();
}

fn is_bare_content_part(value: &Value) -> bool {
    value.get("role").is_none()
        && value
            .get("type")
            .and_then(Value::as_str)
            .is_some_and(|kind| {
                matches!(
                    kind,
                    "text"
                        | "input_text"
                        | "output_text"
                        | "input_image"
                        | "image"
                        | "image_url"
                        | "input_audio"
                        | "audio"
                        | "input_video"
                        | "video"
                        | "input_file"
                        | "file"
                )
            })
}

fn append_owned_entry_turns(turns: &mut Vec<SessionBodyTurn>, items: Vec<Value>, origin: &str) {
    let mut bare_parts = Vec::new();
    for item in items {
        if is_bare_content_part(&item) {
            bare_parts.push(item);
            continue;
        }
        flush_owned_bare_parts(turns, &mut bare_parts, origin);
        turns.push(turn_from_owned_entry(item, origin));
    }
    flush_owned_bare_parts(turns, &mut bare_parts, origin);
}

fn flush_owned_bare_parts(turns: &mut Vec<SessionBodyTurn>, parts: &mut Vec<Value>, origin: &str) {
    if !parts.is_empty() {
        turns.push(turn_from_owned_content(
            "user".into(),
            origin,
            Value::Array(std::mem::take(parts)),
            None,
            None,
        ));
    }
}

pub(crate) fn is_compaction_event(kind: &str) -> bool {
    matches!(kind, "compaction_trigger" | "compaction")
}

fn turn_from_owned_entry(mut entry: Value, origin: &str) -> SessionBodyTurn {
    let mut reasoning = Vec::new();
    if push_reasoning_part(&mut reasoning, &entry) {
        return SessionBodyTurn {
            role: "assistant".into(),
            origin: origin.to_owned(),
            parts: reasoning,
        };
    }
    let kind = entry.get("type").and_then(Value::as_str).unwrap_or("");
    let role = entry
        .get("role")
        .and_then(Value::as_str)
        .unwrap_or(
            if matches!(kind, "function_call" | "function_call_output") {
                "tool"
            } else if origin == "return" {
                "assistant"
            } else {
                "user"
            },
        )
        .to_owned();
    // Entry-level tool fields retain the existing protocol-specific serialization.
    if is_compaction_event(kind)
        || matches!(kind, "function_call" | "function_call_output")
        || role == "tool"
    {
        return turn_from_entry(&entry, origin);
    }
    let call_id = entry
        .get("call_id")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let tool_call_id = entry
        .get("tool_call_id")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let content = entry
        .get_mut("content")
        .map(Value::take)
        .unwrap_or(Value::Null);
    let mut turn = if content.is_null() {
        SessionBodyTurn {
            role,
            origin: origin.to_owned(),
            parts: Vec::new(),
        }
    } else {
        turn_from_owned_content(role, origin, content, call_id, tool_call_id)
    };
    if let Some(text) = entry
        .get("reasoning_content")
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
    {
        turn.parts.insert(
            0,
            SessionBodyPart {
                kind: "reasoning".into(),
                reasoning_source: Some("chat.reasoning_content".into()),
                text: Some(text.to_owned()),
                ..empty_part()
            },
        );
        for (index, part) in turn.parts.iter_mut().enumerate() {
            part.part_index = index as u32;
        }
    }
    if let Some(calls) = entry.get("tool_calls").and_then(Value::as_array) {
        for call in calls {
            turn.parts
                .push(tool_call_part(turn.parts.len() as u32, call));
        }
    }
    turn
}

fn turn_from_owned_content(
    role: String,
    origin: &str,
    content: Value,
    call_id: Option<String>,
    tool_call_id: Option<String>,
) -> SessionBodyTurn {
    let mut parts = Vec::new();
    match content {
        Value::Array(items) => {
            for item in items {
                push_owned_content_part(&mut parts, item, call_id.clone(), tool_call_id.clone());
            }
        }
        other => push_owned_content_part(&mut parts, other, call_id, tool_call_id),
    }
    SessionBodyTurn {
        role,
        origin: origin.to_owned(),
        parts,
    }
}

fn push_owned_content_part(
    parts: &mut Vec<SessionBodyPart>,
    mut item: Value,
    call_id: Option<String>,
    tool_call_id: Option<String>,
) {
    // Only tool payloads serialize nested JSON. Normal text/media reads fixed
    // public fields, so recursively copying/cleaning their entire item is wasteful.
    if matches!(
        item.get("type").and_then(Value::as_str),
        Some("tool_use" | "tool_result")
    ) {
        item = strip_private_provider_fields(item);
        if item.get("type").and_then(Value::as_str) == Some("tool_use") {
            parts.push(tool_call_part(parts.len() as u32, &item));
        } else {
            parts.push(SessionBodyPart {
                part_index: parts.len() as u32,
                kind: "tool_result".into(),
                result_content: item.get("content").cloned(),
                result_status: Some(
                    if item.get("is_error").and_then(Value::as_bool) == Some(true) {
                        "error"
                    } else {
                        "observed"
                    }
                    .into(),
                ),
                text: None,
                tool_call_id: item
                    .get("tool_use_id")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                ..empty_part()
            });
        }
        return;
    }
    if push_reasoning_part(parts, &item) {
        return;
    }
    if part_is_private_only(&item) {
        return;
    }
    let index = parts.len() as u32;
    if let Some((media_type, bytes)) = media_bytes_from_part(&item) {
        parts.push(SessionBodyPart {
            part_index: index,
            kind: media_kind(&media_type),
            content_blake3: Some(blake3::hash(&bytes).to_hex().to_string()),
            byte_length: Some(bytes.len() as u64),
            media_type: Some(media_type),
            media_bytes: Some(bytes),
            call_id,
            tool_call_id,
            ..empty_part()
        });
        return;
    }
    let is_string = item.is_string();
    let text = match item {
        Value::String(text) => Some(text),
        Value::Object(mut map) => {
            let key = if map.get("text").is_some_and(Value::is_string) {
                "text"
            } else {
                "content"
            };
            match map.remove(key) {
                Some(Value::String(text)) => Some(text),
                _ => None,
            }
        }
        _ => None,
    };
    if text.as_deref().is_none_or(str::is_empty) && !is_string {
        return;
    }
    parts.push(SessionBodyPart {
        part_index: index,
        kind: "text".into(),
        text,
        call_id,
        tool_call_id,
        ..empty_part()
    });
}

fn turn_from_entry(entry: &Value, origin: &str) -> SessionBodyTurn {
    let mut reasoning = Vec::new();
    if push_reasoning_part(&mut reasoning, entry) {
        return SessionBodyTurn {
            role: "assistant".into(),
            origin: origin.to_owned(),
            parts: reasoning,
        };
    }
    let kind = entry.get("type").and_then(Value::as_str).unwrap_or("");
    let role = entry.get("role").and_then(Value::as_str).unwrap_or(
        if matches!(kind, "function_call" | "function_call_output") {
            "tool"
        } else if kind == "compaction" || origin == "return" {
            "assistant"
        } else {
            "user"
        },
    );
    if is_compaction_event(kind) {
        // Keep only the event discriminator, never checkpoint data or provider IDs.
        return SessionBodyTurn {
            role: role.into(),
            origin: origin.into(),
            parts: vec![SessionBodyPart {
                kind: kind.into(),
                ..empty_part()
            }],
        };
    }
    let call_id = entry
        .get("call_id")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let tool_call_id = entry
        .get("tool_call_id")
        .and_then(Value::as_str)
        .map(str::to_owned);
    if kind == "function_call" {
        return tool_call_turn(origin, entry, call_id);
    }
    if matches!(kind, "function_call_output") || role == "tool" {
        return SessionBodyTurn {
            role: "tool".into(),
            origin: origin.to_owned(),
            parts: vec![SessionBodyPart {
                part_index: 0,
                kind: "tool_result".into(),
                result_content: entry
                    .get("output")
                    .or_else(|| entry.get("content"))
                    .cloned(),
                result_status: Some("observed".into()),
                text: None,
                call_id,
                tool_call_id,
                ..empty_part()
            }],
        };
    }
    let content = entry.get("content").cloned().unwrap_or(Value::Null);
    let mut turn = if content.is_null() {
        SessionBodyTurn {
            role: role.to_owned(),
            origin: origin.to_owned(),
            parts: Vec::new(),
        }
    } else {
        turn_from_content(role, origin, &content, call_id, tool_call_id)
    };
    if let Some(text) = entry
        .get("reasoning_content")
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
    {
        turn.parts.insert(
            0,
            SessionBodyPart {
                kind: "reasoning".into(),
                reasoning_source: Some("chat.reasoning_content".into()),
                text: Some(text.to_owned()),
                ..empty_part()
            },
        );
        for (index, part) in turn.parts.iter_mut().enumerate() {
            part.part_index = index as u32;
        }
    }
    if let Some(calls) = entry.get("tool_calls").and_then(Value::as_array) {
        for call in calls {
            let index = turn.parts.len() as u32;
            turn.parts.push(tool_call_part(index, call));
        }
    }
    turn
}

fn tool_call_turn(origin: &str, entry: &Value, call_id: Option<String>) -> SessionBodyTurn {
    SessionBodyTurn {
        role: "assistant".into(),
        origin: origin.to_owned(),
        parts: vec![tool_call_part(0, entry).with_call_id(call_id)],
    }
}

fn tool_call_part(part_index: u32, call: &Value) -> SessionBodyPart {
    let call_id = call
        .get("call_id")
        .or_else(|| call.get("id"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let name = call
        .get("name")
        .and_then(Value::as_str)
        .or_else(|| call.pointer("/function/name").and_then(Value::as_str))
        .unwrap_or("");
    let arguments = call
        .get("arguments")
        .or_else(|| call.pointer("/function/arguments"))
        .or_else(|| call.get("input"))
        .map(value_text)
        .unwrap_or_default();
    SessionBodyPart {
        part_index,
        kind: "tool_call".into(),
        text: None,
        tool_name: Some(name.to_owned()),
        arguments: serde_json::from_str(&arguments).ok(),
        arguments_text: serde_json::from_str::<Value>(&arguments)
            .is_err()
            .then(|| arguments.clone()),
        arguments_encoding: Some(
            if serde_json::from_str::<Value>(&arguments).is_ok() {
                "json"
            } else {
                "text"
            }
            .into(),
        ),
        completeness: Some(
            call.get("status")
                .and_then(Value::as_str)
                .unwrap_or("observed")
                .to_owned(),
        ),
        call_id,
        ..empty_part()
    }
}

fn text_turn(role: &str, origin: &str, text: &str) -> SessionBodyTurn {
    SessionBodyTurn {
        role: role.to_owned(),
        origin: origin.to_owned(),
        parts: vec![SessionBodyPart {
            part_index: 0,
            kind: "text".into(),
            text: Some(text.to_owned()),
            ..empty_part()
        }],
    }
}

fn turn_from_content(
    role: &str,
    origin: &str,
    content: &Value,
    call_id: Option<String>,
    tool_call_id: Option<String>,
) -> SessionBodyTurn {
    let mut parts = Vec::new();
    match content {
        Value::String(text) => parts.push(SessionBodyPart {
            part_index: 0,
            kind: "text".into(),
            text: Some(text.clone()),
            call_id: call_id.clone(),
            tool_call_id: tool_call_id.clone(),
            ..empty_part()
        }),
        Value::Array(items) => {
            for item in items {
                push_content_part(&mut parts, item, call_id.clone(), tool_call_id.clone());
            }
        }
        other => push_content_part(&mut parts, other, call_id, tool_call_id),
    }
    SessionBodyTurn {
        role: role.to_owned(),
        origin: origin.to_owned(),
        parts,
    }
}

fn push_content_part(
    parts: &mut Vec<SessionBodyPart>,
    item: &Value,
    call_id: Option<String>,
    tool_call_id: Option<String>,
) {
    let cleaned = strip_private_provider_fields(item.clone());
    match cleaned.get("type").and_then(Value::as_str) {
        Some("tool_use") => {
            parts.push(tool_call_part(parts.len() as u32, &cleaned));
            return;
        }
        Some("tool_result") => {
            parts.push(SessionBodyPart {
                part_index: parts.len() as u32,
                kind: "tool_result".into(),
                result_content: cleaned.get("content").cloned(),
                result_status: Some(
                    if cleaned.get("is_error").and_then(Value::as_bool) == Some(true) {
                        "error"
                    } else {
                        "observed"
                    }
                    .into(),
                ),
                text: None,
                tool_call_id: cleaned
                    .get("tool_use_id")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                ..empty_part()
            });
            return;
        }
        _ => {}
    }
    if push_reasoning_part(parts, &cleaned) {
        return;
    }
    if part_is_private_only(&cleaned) {
        return;
    }
    let index = parts.len() as u32;
    if let Some((media_type, bytes)) = media_bytes_from_part(&cleaned) {
        let content_blake3 = blake3::hash(&bytes).to_hex().to_string();
        let byte_length = bytes.len() as u64;
        parts.push(SessionBodyPart {
            part_index: index,
            kind: media_kind(&media_type),
            media_type: Some(media_type),
            byte_length: Some(byte_length),
            content_blake3: Some(content_blake3),
            media_bytes: Some(bytes),
            call_id,
            tool_call_id,
            ..empty_part()
        });
        return;
    }
    let text = match &cleaned {
        Value::String(text) => Some(text.clone()),
        Value::Object(map) => map
            .get("text")
            .and_then(Value::as_str)
            .or_else(|| map.get("content").and_then(Value::as_str))
            .map(str::to_owned),
        _ => None,
    };
    if text.as_deref().is_none_or(str::is_empty) && !cleaned.is_string() {
        return;
    }
    parts.push(SessionBodyPart {
        part_index: index,
        kind: "text".into(),
        text,
        call_id,
        tool_call_id,
        ..empty_part()
    });
}

fn push_reasoning_part(parts: &mut Vec<SessionBodyPart>, value: &Value) -> bool {
    if !matches!(
        value.get("type").and_then(Value::as_str),
        Some("reasoning" | "thinking")
    ) {
        return false;
    }
    let mut texts = Vec::new();
    for key in ["text", "thinking", "content", "summary"] {
        match value.get(key) {
            Some(Value::String(text)) if !text.is_empty() => texts.push(text.clone()),
            Some(Value::Array(items)) => {
                for item in items {
                    if let Some(text) = item
                        .get("text")
                        .and_then(Value::as_str)
                        .filter(|text| !text.is_empty())
                    {
                        texts.push(text.to_owned());
                    }
                }
            }
            _ => {}
        }
    }
    for text in texts {
        parts.push(SessionBodyPart {
            part_index: parts.len() as u32,
            kind: "reasoning".into(),
            reasoning_source: Some(
                if value.get("summary").is_some() {
                    "responses.summary"
                } else {
                    "protocol.plaintext_reasoning"
                }
                .into(),
            ),
            text: Some(text),
            ..empty_part()
        });
    }
    true
}

fn part_is_private_only(value: &Value) -> bool {
    value
        .get("type")
        .and_then(Value::as_str)
        .is_some_and(|kind| matches!(kind, "reasoning" | "compaction"))
        && value.get("text").is_none()
        && value.get("content").is_none()
}

fn media_kind(media_type: &str) -> String {
    if media_type.starts_with("audio/") {
        "audio".into()
    } else if media_type.starts_with("video/") {
        "video".into()
    } else if media_type.starts_with("image/") {
        "image".into()
    } else {
        "file".into()
    }
}

pub(crate) const INPUT_AUDIO_FORMATS: [(&str, &str); 2] =
    [("wav", "audio/wav"), ("mp3", "audio/mpeg")];

pub(crate) fn input_audio_mime(audio: &Value) -> Option<&'static str> {
    let format = audio.get("format")?.as_str()?;
    INPUT_AUDIO_FORMATS
        .into_iter()
        .find_map(|(key, mime)| (key == format).then_some(mime))
}

fn media_bytes_from_part(value: &Value) -> Option<(String, Vec<u8>)> {
    let kind = value.get("type").and_then(Value::as_str).unwrap_or("");
    if kind == "input_audio" {
        if let Some(url) = value.get("audio_url").and_then(Value::as_str) {
            // Only decode inline audio; references must never trigger a fetch.
            return decode_media_payload(url, None).filter(|(mime, _)| mime.starts_with("audio/"));
        }
        if let Some(audio) = value.get("input_audio") {
            let mime = input_audio_mime(audio)?;
            let bytes = decode_base64(audio.get("data")?.as_str()?)?;
            return (!bytes.is_empty()).then(|| (mime.to_owned(), bytes));
        }
    }
    let declared = kind_media_type(kind);
    let candidates = [
        value.get("image_url").and_then(Value::as_str),
        value.pointer("/image_url/url").and_then(Value::as_str),
        value.get("url").and_then(Value::as_str),
        value.get("data").and_then(Value::as_str),
        value.pointer("/source/data").and_then(Value::as_str),
        value.get("file_data").and_then(Value::as_str),
        value.get("result").and_then(Value::as_str),
        value.get("b64_json").and_then(Value::as_str),
    ];
    for candidate in candidates.into_iter().flatten() {
        if let Some(decoded) = decode_media_payload(candidate, declared) {
            return Some(decoded);
        }
    }
    if declared.is_some()
        && let Some(nested) = value.get("content").and_then(Value::as_str)
    {
        return decode_media_payload(nested, declared);
    }
    None
}

fn kind_media_type(kind: &str) -> Option<&'static str> {
    match kind {
        "input_image" | "image" | "image_url" | "image_generation_call" => Some("image/png"),
        "input_audio" | "audio" => Some("audio/wav"),
        "input_video" | "video" => Some("video/mp4"),
        "input_file" | "file" => Some("application/octet-stream"),
        _ => None,
    }
}

fn decode_media_payload(payload: &str, fallback_type: Option<&str>) -> Option<(String, Vec<u8>)> {
    let payload = payload.trim();
    if let Some(rest) = payload.strip_prefix("data:") {
        let (header, data) = rest.split_once(',')?;
        let media_type = header
            .split(';')
            .next()
            .filter(|value| !value.is_empty())
            .unwrap_or("application/octet-stream");
        if !header_is_media(media_type) && fallback_type.is_none() {
            return None;
        }
        let bytes = decode_base64(data.trim())?;
        if bytes.is_empty() {
            return None;
        }
        return Some((media_type.to_owned(), bytes));
    }
    let media_type = fallback_type?;
    if payload.len() < 16 {
        return None;
    }
    let bytes = decode_base64(payload)?;
    if bytes.is_empty() {
        return None;
    }
    Some((media_type.to_owned(), bytes))
}

fn header_is_media(media_type: &str) -> bool {
    let media_type = media_type.split(';').next().unwrap_or(media_type);
    media_type.starts_with("image/")
        || media_type.starts_with("audio/")
        || media_type.starts_with("video/")
        || media_type == "application/octet-stream"
        || media_type.starts_with("application/pdf")
}

fn decode_base64(payload: &str) -> Option<Vec<u8>> {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD
        .decode(payload)
        .or_else(|_| base64::engine::general_purpose::STANDARD_NO_PAD.decode(payload))
        .or_else(|_| base64::engine::general_purpose::URL_SAFE.decode(payload))
        .or_else(|_| base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(payload))
        .ok()
}

fn value_text(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

fn empty_part() -> SessionBodyPart {
    SessionBodyPart {
        part_index: 0,
        kind: String::new(),
        text: None,
        media_type: None,
        byte_length: None,
        content_blake3: None,
        object_locator: None,
        call_id: None,
        tool_call_id: None,
        media_bytes: None,
        reasoning_source: None,
        tool_name: None,
        arguments: None,
        arguments_text: None,
        arguments_encoding: None,
        completeness: None,
        result_content: None,
        result_status: None,
    }
}

impl SessionBodyPart {
    fn with_call_id(mut self, call_id: Option<String>) -> Self {
        if self.call_id.is_none() {
            self.call_id = call_id;
        }
        self
    }
}

fn atom_from_turn(turn: &SessionBodyTurn) -> SemanticAtom {
    let parts = turn
        .parts
        .iter()
        .map(|part| part_value(part, part.text.clone()))
        .collect();
    atom_from_turn_content(turn.role.clone(), turn_value(turn, parts))
}

fn atom_from_turn_content(role: String, mut content: Value) -> SemanticAtom {
    // 前缀身份只看角色和片段。客户端回放的助手回合来源是 request，
    // 上一轮归档时来源是 return。文本相同就应接上，origin 仍留在入库 JSON 里。
    let origin = content
        .as_object_mut()
        .expect("turn object")
        .remove("origin");
    let instance_hash = digest_value(&content);
    // turn_value/part_value emit only fixed keys and scalar leaves. None of
    // those keys is id/request_id/created_at, so strip_instance_ids is a no-op.
    // call_id/tool_call_id remain in both the hash and the stored JSON.
    let content_hash = instance_hash.clone();
    if let Some(origin) = origin {
        content
            .as_object_mut()
            .expect("turn object")
            .insert("origin".into(), origin);
    }
    SemanticAtom {
        role,
        kind: "turn".into(),
        content,
        content_hash,
        instance_hash,
    }
}

fn turn_value(turn: &SessionBodyTurn, parts: Vec<Value>) -> Value {
    let mut map = Map::new();
    map.insert("role".into(), Value::String(turn.role.clone()));
    map.insert("origin".into(), Value::String(turn.origin.clone()));
    map.insert("parts".into(), Value::Array(parts));
    Value::Object(map)
}

fn part_value(part: &SessionBodyPart, text: Option<String>) -> Value {
    let mut map = Map::new();
    map.insert("part_index".into(), Value::from(part.part_index));
    map.insert("kind".into(), Value::String(part.kind.clone()));
    if let Some(text) = text {
        map.insert("text".into(), Value::String(text));
    }
    if let Some(media_type) = &part.media_type {
        map.insert("media_type".into(), Value::String(media_type.clone()));
    }
    if let Some(byte_length) = part.byte_length {
        map.insert("byte_length".into(), Value::from(byte_length));
    }
    if let Some(hash) = &part.content_blake3 {
        map.insert("content_blake3".into(), Value::String(hash.clone()));
    }
    if let Some(locator) = &part.object_locator {
        map.insert("object_locator".into(), Value::String(locator.clone()));
    }
    if let Some(call_id) = &part.call_id {
        map.insert("call_id".into(), Value::String(call_id.clone()));
    }
    if let Some(tool_call_id) = &part.tool_call_id {
        map.insert("tool_call_id".into(), Value::String(tool_call_id.clone()));
    }
    if let Some(value) = &part.reasoning_source {
        map.insert("reasoning_source".into(), Value::String(value.clone()));
    }
    if let Some(value) = &part.tool_name {
        map.insert("tool_name".into(), Value::String(value.clone()));
    }
    if let Some(value) = &part.arguments {
        map.insert("arguments".into(), value.clone());
    }
    if let Some(value) = &part.arguments_text {
        map.insert("arguments_text".into(), Value::String(value.clone()));
    }
    if let Some(value) = &part.arguments_encoding {
        map.insert("arguments_encoding".into(), Value::String(value.clone()));
    }
    if let Some(value) = &part.completeness {
        map.insert("completeness".into(), Value::String(value.clone()));
    }
    if let Some(value) = &part.result_content {
        map.insert("result_content".into(), value.clone());
    }
    if let Some(value) = &part.result_status {
        map.insert("result_status".into(), Value::String(value.clone()));
    }
    Value::Object(map)
}

fn strip_private_provider_fields(mut value: Value) -> Value {
    // Provider-owned opaque fields are removed only from their protocol item.
    // Tool arguments/results and user objects may legally use the same names.
    if matches!(
        value.get("type").and_then(Value::as_str),
        Some("reasoning" | "compaction")
    ) && let Some(map) = value.as_object_mut()
    {
        for key in PRIVATE_PROVIDER_KEYS {
            map.remove(*key);
        }
    }
    value
}

#[cfg(test)]
fn strip_instance_ids(value: &mut Value) {
    match value {
        Value::Array(items) => {
            for item in items {
                strip_instance_ids(item);
            }
        }
        Value::Object(map) => {
            map.retain(|key, _| !matches!(key.as_str(), "id" | "request_id" | "created_at"));
            for child in map.values_mut() {
                strip_instance_ids(child);
            }
        }
        _ => {}
    }
}

fn trim_ascii_start(bytes: &[u8]) -> &[u8] {
    let start = bytes
        .iter()
        .position(|byte| !byte.is_ascii_whitespace())
        .unwrap_or(bytes.len());
    &bytes[start..]
}

fn trim_ascii(bytes: &[u8]) -> &[u8] {
    let start = bytes
        .iter()
        .position(|byte| !byte.is_ascii_whitespace())
        .unwrap_or(bytes.len());
    let end = bytes
        .iter()
        .rposition(|byte| !byte.is_ascii_whitespace())
        .map(|index| index + 1)
        .unwrap_or(start);
    &bytes[start..end]
}

pub fn digest_parts(parent: Option<&str>, atom: &str) -> String {
    let mut hash = blake3::Hasher::new();
    hash.update(parent.unwrap_or("root").as_bytes());
    hash.update(&[0]);
    hash.update(atom.as_bytes());
    hash.finalize().to_hex().to_string()
}

#[cfg(test)]
mod return_stream_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine;
    use serde_json::json;

    #[test]
    fn replayed_history_reuses_the_same_merkle_prefix() {
        let first = extract_atoms(&json!({
            "messages": [
                {"role": "user", "content": "one"},
                {"role": "assistant", "content": "two", "id": "volatile-a"}
            ]
        }));
        let second = extract_atoms(&json!({
            "messages": [
                {"role": "user", "content": "one"},
                {"role": "assistant", "content": "two", "id": "volatile-b"},
                {"role": "user", "content": "three"}
            ]
        }));
        let first_nodes = build_prefix(&first);
        let second_nodes = build_prefix(&second);

        assert_eq!(first_nodes[0].node_hash, second_nodes[0].node_hash);
        assert_eq!(first_nodes[1].node_hash, second_nodes[1].node_hash);
        assert_ne!(first[1].instance_hash, second[1].instance_hash);
        assert_eq!(
            infer_relation(&first, &second),
            (RelationKind::Continues, 0.95)
        );
    }

    #[test]
    fn echoed_assistant_text_continues_the_return_turn() {
        let first = session_body_from_documents(
            &json!({"messages": [{"role": "user", "content": "one"}]}),
            &json!({"choices": [{"message": {"role": "assistant", "content": "hello"}}]}),
        );
        let second = session_body_from_documents(
            &json!({
                "messages": [
                    {"role": "user", "content": "one"},
                    {"role": "assistant", "content": "hello"},
                    {"role": "user", "content": "three"}
                ]
            }),
            &json!({"choices": [{"message": {"role": "assistant", "content": "next"}}]}),
        );
        let (first_atoms, first_nodes) = first.into_prefix();
        let (second_atoms, second_nodes) = second.into_prefix();
        assert_eq!(first_atoms[1].content["origin"], "return");
        assert_eq!(second_atoms[1].content["origin"], "request");
        assert_eq!(first_atoms[1].content_hash, second_atoms[1].content_hash);
        assert_eq!(first_nodes[0].node_hash, second_nodes[0].node_hash);
        assert_eq!(first_nodes[1].node_hash, second_nodes[1].node_hash);
    }

    #[test]
    fn consuming_archive_matches_legacy_content_hashes_nodes_and_media() {
        let tool_text = r#"{"id":"keep","request_id":"keep","created_at":1}"#;
        let body = SessionBody {
            turns: vec![
                SessionBodyTurn {
                    role: "user".into(),
                    origin: "request".into(),
                    parts: vec![
                        SessionBodyPart {
                            kind: "text".into(),
                            text: Some("文本\n\"quoted\" \\".into()),
                            ..empty_part()
                        },
                        SessionBodyPart {
                            part_index: 7,
                            kind: "image".into(),
                            text: Some(String::new()),
                            media_type: Some("image/png".into()),
                            byte_length: Some(9),
                            content_blake3: Some("image-hash".into()),
                            object_locator: Some("objects/image".into()),
                            call_id: Some("original-call".into()),
                            tool_call_id: Some("original-tool-call".into()),
                            media_bytes: Some(b"png-bytes".to_vec()),
                            ..empty_part()
                        },
                        SessionBodyPart {
                            part_index: 8,
                            kind: "file".into(),
                            content_blake3: Some("default-hash".into()),
                            object_locator: Some("objects/default".into()),
                            ..empty_part()
                        },
                        SessionBodyPart {
                            part_index: 9,
                            kind: "file".into(),
                            byte_length: Some(u64::MAX),
                            content_blake3: Some("overflow-hash".into()),
                            object_locator: Some("objects/overflow".into()),
                            ..empty_part()
                        },
                        SessionBodyPart {
                            part_index: 10,
                            kind: "file".into(),
                            content_blake3: Some("pending-hash".into()),
                            ..empty_part()
                        },
                    ],
                },
                SessionBodyTurn {
                    role: "assistant".into(),
                    origin: "return".into(),
                    parts: vec![SessionBodyPart {
                        kind: "tool_call".into(),
                        text: Some(tool_text.into()),
                        call_id: Some("original-call".into()),
                        tool_call_id: Some("original-tool-call".into()),
                        ..empty_part()
                    }],
                },
                SessionBodyTurn {
                    role: "custom".into(),
                    origin: String::new(),
                    parts: vec![],
                },
            ],
        };
        let contents = vec![
            json!({"role": "user", "origin": "request", "parts": [
                {"part_index": 0, "kind": "text", "text": "文本\n\"quoted\" \\"},
                {"part_index": 7, "kind": "image", "text": "", "media_type": "image/png",
                 "byte_length": 9, "content_blake3": "image-hash", "object_locator": "objects/image",
                 "call_id": "original-call", "tool_call_id": "original-tool-call"},
                {"part_index": 8, "kind": "file", "content_blake3": "default-hash", "object_locator": "objects/default"},
                {"part_index": 9, "kind": "file", "byte_length": u64::MAX,
                 "content_blake3": "overflow-hash", "object_locator": "objects/overflow"},
                {"part_index": 10, "kind": "file", "content_blake3": "pending-hash"}
            ]}),
            json!({"role": "assistant", "origin": "return", "parts": [
                {"part_index": 0, "kind": "tool_call", "text": tool_text,
                 "call_id": "original-call", "tool_call_id": "original-tool-call"}
            ]}),
            json!({"role": "custom", "origin": "", "parts": []}),
        ];
        // Reproduce the former clone/remove/strip algorithm from explicit JSON,
        // independently of the production turn and part serializers.
        let expected: Vec<_> = contents
            .into_iter()
            .map(|content| {
                let mut identity = content.clone();
                identity.as_object_mut().unwrap().remove("origin");
                let instance_hash = blake3::hash(&serde_json::to_vec(&identity).unwrap())
                    .to_hex()
                    .to_string();
                let before_strip = identity.clone();
                strip_instance_ids(&mut identity);
                // Every optional schema field is exercised above. JSON-looking
                // text stays a scalar, and call IDs are not stripped.
                assert_eq!(identity, before_strip);
                let content_hash = blake3::hash(&serde_json::to_vec(&identity).unwrap())
                    .to_hex()
                    .to_string();
                SemanticAtom {
                    role: content["role"].as_str().unwrap().into(),
                    kind: "turn".into(),
                    content,
                    content_hash,
                    instance_hash,
                }
            })
            .collect();
        let expected_nodes = build_prefix(&expected);
        let expected_media = vec![
            SessionMediaLocator {
                turn_id: expected[0].content_hash.clone(),
                part_index: 7,
                media_type: "image/png".into(),
                byte_length: 9,
                content_blake3: "image-hash".into(),
                object_locator: "objects/image".into(),
            },
            SessionMediaLocator {
                turn_id: expected[0].content_hash.clone(),
                part_index: 8,
                media_type: "application/octet-stream".into(),
                byte_length: 0,
                content_blake3: "default-hash".into(),
                object_locator: "objects/default".into(),
            },
        ];
        assert_eq!(
            body.into_prefix(),
            (expected.clone(), expected_nodes.clone())
        );
        assert_eq!(body.media_locators(&expected), expected_media);
        let text_ptr = body.turns[0].parts[0].text.as_ref().unwrap().as_ptr();
        let (atoms, nodes, media) = body.into_archive_parts();
        assert_eq!(
            atoms[0].content["parts"][0]["text"]
                .as_str()
                .unwrap()
                .as_ptr(),
            text_ptr
        );
        for (atom, expected) in atoms.iter().zip(&expected) {
            assert_eq!(
                serde_json::to_vec(&atom.content).unwrap(),
                serde_json::to_vec(&expected.content).unwrap()
            );
        }
        assert_eq!(
            (atoms, nodes, media),
            (expected, expected_nodes, expected_media)
        );
        assert_eq!(
            SessionBody { turns: vec![] }.into_archive_parts(),
            (vec![], vec![], vec![])
        );
    }

    #[test]
    fn consuming_archive_keeps_original_call_ids_in_identity() {
        let body = session_body_from_documents(
            &json!({"input": []}),
            &json!({"output": [
                {"type": "function_call", "call_id": "original", "name": "lookup", "arguments": "{}"},
                {"type": "function_call_output", "call_id": "original", "tool_call_id": "original", "output": "ok"}
            ]}),
        );
        let mut changed = body.clone();
        changed.turns[0].parts[0].call_id = Some("changed".into());
        changed.turns[1].parts[0].tool_call_id = Some("changed".into());
        let mut replay = body.clone();
        for turn in &mut replay.turns {
            turn.origin = "request".into();
        }
        let (original, original_nodes, _) = body.into_archive_parts();
        let (changed, changed_nodes, _) = changed.into_archive_parts();
        let (replay, replay_nodes, _) = replay.into_archive_parts();
        assert_eq!(original[0].content["parts"][0]["call_id"], "original");
        assert_eq!(original[1].content["parts"][0]["tool_call_id"], "original");
        for (original, changed) in original.iter().zip(&changed) {
            assert_ne!(original.instance_hash, changed.instance_hash);
            assert_ne!(original.content_hash, changed.content_hash);
        }
        assert_ne!(original_nodes, changed_nodes);
        assert_eq!(original_nodes, replay_nodes);
        for (original, replay) in original.iter().zip(&replay) {
            assert_eq!(original.instance_hash, replay.instance_hash);
            assert_eq!(original.content_hash, replay.content_hash);
            assert_eq!(original.content["origin"], "return");
            assert_eq!(replay.content["origin"], "request");
        }
    }

    #[test]
    fn consuming_documents_match_borrowed_protocol_media_and_tool_semantics() {
        let media = base64::engine::general_purpose::STANDARD.encode(b"media-bytes-long-enough");
        let samples = [
            (json!({"input": "plain\n文本"}), json!({})),
            (
                json!({"messages": null, "input": "ignored"}),
                json!({"output": [], "choices": [{"message": null}], "content": "ignored"}),
            ),
            (
                json!({"input": {"content": "object", "call_id": "c", "tool_call_id": "t"}}),
                json!({"role": "custom", "content": "direct"}),
            ),
            (
                json!({"messages": [
                    {"role": "user", "content": ""},
                    {"role": "assistant", "content": null, "tool_calls": [
                        {"id": "chat-call", "function": {"name": "lookup", "arguments": {"encrypted_content": "entry-keeps-private", "q": 1}}}
                    ]},
                    {"role": "tool", "tool_call_id": "chat-call", "content": {"encrypted_reasoning": "entry-keeps-private", "result": [1, 2]}}
                ]}),
                json!({"choices": [{"message": {"role": "assistant", "content": "chat reply"}}]}),
            ),
            (
                json!({"input": [
                    {"type": "input_text", "text": "bare one"},
                    {"type": "input_image", "image_url": {"url": format!("data:image/png;base64,{media}")}},
                    {"role": "user", "content": "boundary"},
                    {"type": "input_text", "text": "bare two"},
                    {"type": "input_audio", "data": media},
                    {"type": "input_video", "content": media},
                    {"type": "input_file", "file_data": media},
                    1, true, null, "entry string"
                ]}),
                json!({"output": [
                {"type": "function_call", "call_id": "response-call", "id": "other-id", "name": "lookup", "arguments": {"thought_signature": "entry-keeps-private", "q": 2}},
                {"type": "function_call_output", "call_id": "response-call", "tool_call_id": "t", "output": ["ok", {"reasoning_opaque": "entry-keeps-private"}]},
                {"type": "message", "content": [{"type": "output_text", "text": "response reply", "encrypted_content": "drop"}]}
            ], "choices": [{"message": {"content": "ignored"}}]}),
            ),
            (
                json!({"messages": [{"role": "user", "call_id": "parent", "tool_call_id": "parent-tool", "content": [
                    "", "scalar", {"text": "", "content": "ignored"}, {"text": 1, "content": "fallback"},
                    {"type": "reasoning", "encrypted_content": "drop"},
                    {"type": "compaction", "content": "public", "reasoning_opaque": "drop"},
                    {"type": "image", "source": {"data": media, "thought_signature": "drop"}},
                    {"type": "image", "url": "invalid", "text": "media fallback"},
                    {"type": "image_generation_call", "result": media},
                    {"b64_json": format!("data:application/pdf;base64,{media}")}
                ]}]}),
                json!({"role": "assistant", "content": [
                    {"type": "tool_use", "id": "anthropic-call", "name": "lookup", "input": {"keep": [{"text": "yes", "encrypted_content": "drop", "encrypted_reasoning": "drop", "thought_signature": "drop", "reasoning_opaque": "drop"}]}},
                    {"type": "tool_result", "tool_use_id": "anthropic-call", "content": [{"text": "result", "encrypted_reasoning": "drop"}]},
                    {"type": "text", "text": "anthropic reply", "thought_signature": "drop"}
                ]}),
            ),
            (
                json!([]),
                json!({"output": [{"type": "output_text", "text": "bare return"}]}),
            ),
        ];
        for (request, response) in samples {
            let mut borrowed = session_body_from_documents(&request, &response);
            let mut consumed = SessionBody::from_request_document(request);
            consumed.append_return_document(response);
            assert_eq!(consumed, borrowed);
            let media = borrowed.take_media_bytes();
            assert_eq!(consumed.take_media_bytes(), media);
            for (turn, part, _) in media {
                let locator = format!("objects/{turn}/{part}");
                borrowed.set_media_locator(turn, part, locator.clone());
                consumed.set_media_locator(turn, part, locator);
            }
            let (expected_atoms, expected_nodes) = borrowed.into_prefix();
            let expected_media = borrowed.media_locators(&expected_atoms);
            let (atoms, nodes, media) = consumed.into_archive_parts();
            for (atom, expected) in atoms.iter().zip(&expected_atoms) {
                assert_eq!(
                    serde_json::to_vec(&atom.content).unwrap(),
                    serde_json::to_vec(&expected.content).unwrap()
                );
            }
            assert_eq!(
                (atoms, nodes, media),
                (expected_atoms, expected_nodes, expected_media)
            );
        }
    }

    #[test]
    fn consuming_documents_move_request_and_response_text_buffers() {
        let input = "input text ".repeat(128);
        let reply = "reply 文本 ".repeat(128);
        for request in [
            json!({"input": input}),
            json!({"messages": [{"role": "user", "content": input}]}),
            json!({"input": [{"type": "input_text", "text": input}]}),
        ] {
            let input_ptr = request
                .pointer("/input")
                .and_then(Value::as_str)
                .or_else(|| {
                    request
                        .pointer("/messages/0/content")
                        .and_then(Value::as_str)
                })
                .or_else(|| request.pointer("/input/0/text").and_then(Value::as_str))
                .unwrap()
                .as_ptr();
            let mut body = SessionBody::from_request_document(request);
            assert_eq!(
                body.turns[0].parts[0].text.as_ref().unwrap().as_ptr(),
                input_ptr
            );
            for (response, pointer) in [
                (
                    json!({"choices": [{"message": {"content": reply}}]}),
                    "/choices/0/message/content",
                ),
                (
                    json!({"output": [{"type": "message", "content": [{"type": "output_text", "text": reply}]}]}),
                    "/output/0/content/0/text",
                ),
                (
                    json!({"role": "assistant", "content": [{"type": "text", "text": reply}]}),
                    "/content/0/text",
                ),
            ] {
                let reply_ptr = response
                    .pointer(pointer)
                    .unwrap()
                    .as_str()
                    .unwrap()
                    .as_ptr();
                body.append_return_document(response);
                assert_eq!(
                    body.turns.last().unwrap().parts[0]
                        .text
                        .as_ref()
                        .unwrap()
                        .as_ptr(),
                    reply_ptr
                );
            }
        }
    }

    #[test]
    fn responses_output_text_delta_is_the_return_document() {
        let bytes = concat!(
            "event: response.output_text.delta\n",
            "data: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\n",
            "event: response.completed\n",
            "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-1\",\"usage\":{\"output_tokens\":1}}}\n\n"
        );
        let document = raw_return_document(bytes.as_bytes()).expect("delta text");
        let body = session_body_from_documents(&json!({"input": "parent"}), &document);
        assert_eq!(body.turns.len(), 2);
        assert_eq!(body.turns[1].role, "assistant");
        assert_eq!(body.turns[1].parts[0].text.as_deref(), Some("hello"));
    }

    #[test]
    fn unrelated_histories_remain_candidates_instead_of_forced_merges() {
        let first = extract_atoms(&json!({"messages": [{"role": "user", "content": "alpha"}]}));
        let second = extract_atoms(&json!({"messages": [{"role": "user", "content": "beta"}]}));

        assert_eq!(
            infer_relation(&first, &second),
            (RelationKind::Candidate, 0.35)
        );
    }

    #[test]
    fn digest_matches_compact_json_bytes() {
        let value = json!({"z": 1, "a": "line\n", "nested": {"text": "keep"}});
        let bytes = serde_json::to_vec(&value).unwrap();
        assert_eq!(
            digest_value(&value),
            blake3::hash(&bytes).to_hex().to_string()
        );
    }

    #[test]
    fn stripping_volatile_ids_matches_canonical_rebuild() {
        let entry = json!({
            "role": "assistant",
            "id": "outer",
            "content": [
                {"type": "text", "text": "keep", "call_id": "c"},
                {"type": "tool", "id": "inner", "created_at": 4, "request_id": "r"}
            ],
            "tool_call_id": "t"
        });
        let mut stripped = canonicalize(entry.clone(), false);
        strip_volatile_ids(&mut stripped);
        assert_eq!(stripped, canonicalize(entry, true));
    }

    #[test]
    fn streamed_request_atoms_match_extracted_atoms() {
        let samples = [
            json!({}),
            json!({"model": "x", "tools": [{"name": "big", "schema": {"a": [1, 2, {"b": "}"}]}}], "messages": [
                {"role": "user", "content": "one", "id": "volatile"},
                {"role": "assistant", "content": [{"type": "text", "text": "two", "call_id": "c"}], "tool_call_id": "t"}
            ]}),
            json!({"input": "plain text"}),
            json!({"input": {"role": "user", "content": "object", "created_at": 9}}),
            json!({"messages": null, "input": [{"role": "user", "content": "ignored"}]}),
            json!({"messages": [1, true, null, "x", {"role": "user", "content": "keep [}{] \"quotes\"", "created_at": 1}]}),
            json!([]),
            json!(1),
            json!("hi"),
            json!({"messages": []}),
        ];
        for sample in samples {
            let bytes = serde_json::to_vec(&sample).unwrap();
            assert_eq!(
                streamed_atoms(&bytes).unwrap(),
                extract_atoms(&sample),
                "{sample}"
            );
        }
        let duplicate = br#"{"input":[{"role":"user","content":"in"}],"tools":[1,2,{"x":"[}]"}],"messages":[{"role":"user","content":"first"}],"messages":[{"role":"assistant","content":"second","id":"z"}]}"#;
        let value: serde_json::Value = serde_json::from_slice(duplicate).unwrap();
        assert_eq!(streamed_atoms(duplicate).unwrap(), extract_atoms(&value));
        let pretty = b"{\n  \"messages\" : [\n    { \"role\" : \"user\", \"content\" : \" spaced \", \"id\": \"gone\" }\n  ]\n}";
        let pretty_value: serde_json::Value = serde_json::from_slice(pretty).unwrap();
        assert_eq!(
            streamed_atoms(pretty).unwrap(),
            extract_atoms(&pretty_value)
        );
        assert!(streamed_atoms(b"{").is_err());
        assert!(streamed_atoms(b"{\"messages\":[1,]}").is_err());
        assert!(streamed_atoms(b"{\"messages\":[1}").is_err());
    }

    #[test]
    fn replayed_checkpoint_extends_the_return_prefix_without_changing_its_role() {
        let trigger = json!({"type":"compaction_trigger"});
        let checkpoint = json!({"type":"compaction","encrypted_content":"private"});
        let first = session_body_from_documents(
            &json!({"input":[trigger]}),
            &json!({"output":[checkpoint]}),
        );
        let replay = SessionBody::from_request_document(json!({"input":[
            trigger, checkpoint, {"role":"user","content":"next"}
        ]}));
        let (original, prefix) = first.into_prefix();
        let (echo, nodes, _) = replay.into_archive_parts();
        assert_eq!(original[0].role, "user");
        assert_eq!(original[1].role, "assistant");
        assert_eq!(echo[1].role, "assistant");
        assert_eq!(original[1].content["origin"], "return");
        assert_eq!(echo[1].content["origin"], "request");
        let legacy = digest_value(&json!({"role":"assistant","parts":[]}));
        assert_ne!(original[1].content_hash, legacy);
        assert_eq!(prefix, nodes[..2]);
        assert_eq!(infer_relation(&original, &echo).0, RelationKind::Continues);
    }

    #[test]
    fn compaction_events_keep_only_their_kind_in_both_archive_paths() {
        let checkpoint = json!({"type":"compaction","id":"private","encrypted_content":"secret"});
        let request =
            json!({"input":[{"type":"compaction_trigger"},checkpoint,{"type":"message"}]});
        let response = json!({"output":[checkpoint]});
        let borrowed = session_body_from_documents(&request, &response);
        let mut owned = SessionBody::from_request_document(request);
        owned.append_return_document(response);
        assert_eq!(owned, borrowed);
        let (atoms, _, _) = owned.into_archive_parts();
        for (index, kind) in [
            (0, "compaction_trigger"),
            (1, "compaction"),
            (3, "compaction"),
        ] {
            assert_eq!(
                atoms[index].content["parts"],
                json!([{"part_index":0,"kind":kind}])
            );
        }
        assert_eq!(atoms[2].content["parts"], json!([]));
    }

    #[test]
    fn native_and_sdk_audio_are_archived_as_media_without_base64_text() {
        let request = json!({"input":[{"role":"user","content":[
            {"type":"input_audio","audio_url":"data:audio/ogg;base64,QQ=="},
            {"type":"input_audio","input_audio":{"format":"mp3","data":"Qg=="}},
            {"type":"input_audio","input_audio":{"format":"wav","data":"Qw=="}},
            {"type":"input_audio","file_id":"file-clip"},
            {"type":"input_audio","audio_url":"https://example.invalid/clip.wav"}
        ]}]});
        let mut body = SessionBody::from_request_document(request.clone());
        assert_eq!(body, session_body_from_documents(&request, &json!({})));
        let parts = &body.turns[0].parts;
        assert_eq!(parts.len(), 3);
        for (index, mime) in ["audio/ogg", "audio/mpeg", "audio/wav"].iter().enumerate() {
            let part = &parts[index];
            assert_eq!(part.kind, "audio");
            assert_eq!(part.media_type.as_deref(), Some(*mime));
            assert_eq!(part.media_bytes.as_deref(), Some(&b"ABC"[index..=index]));
            assert!(part.text.is_none());
        }
        assert_eq!(body.take_media_bytes().len(), 3);
        assert!(body.take_media_bytes().is_empty());
    }

    #[test]
    fn session_body_keeps_one_user_turn_tool_ids_and_the_return_reply() {
        let png = general_purpose_png();
        let request = json!({
            "messages": [
                {
                    "role": "user",
                    "content": [
                        {"type": "input_text", "text": "第一段\n第二段"},
                        {"type": "input_image", "image_url": format!("data:image/png;base64,{png}")},
                        {"type": "input_text", "text": "接着说", "encrypted_content": "secret"}
                    ]
                },
                {"role": "user", "content": "另一回合"}
            ]
        });
        let return_document = json!({
            "output": [
                {
                    "type": "function_call",
                    "call_id": "call-1",
                    "name": "lookup",
                    "arguments": "{\"q\":1}"
                },
                {
                    "type": "function_call_output",
                    "call_id": "call-1",
                    "output": "ok"
                },
                {
                    "type": "message",
                    "role": "assistant",
                    "content": [{"type": "output_text", "text": "这是本轮回复", "encrypted_content": "hidden"}]
                }
            ]
        });
        let mut body = session_body_from_documents(&request, &return_document);
        assert_eq!(body.turns[0].role, "user");
        assert_eq!(body.turns[0].parts.len(), 3);
        assert_eq!(
            body.turns[0].parts[0].text.as_deref(),
            Some("第一段\n第二段")
        );
        assert!(body.turns[0].parts[1].media_bytes.is_some());
        assert!(body.turns[0].parts.iter().all(|part| {
            part.text.as_deref() != Some("secret") && part.text.as_deref() != Some("hidden")
        }));
        assert_eq!(body.turns[1].parts[0].text.as_deref(), Some("另一回合"));
        let image = &mut body.turns[0].parts[1];
        image.object_locator = Some("objects/blake3/ab/hash".into());
        let (atoms, nodes) = body.into_prefix();
        assert_eq!(atoms.len(), 5);
        assert_eq!(nodes.len(), 5);
        let stored = atoms[0].content.to_string();
        assert!(!stored.contains("png-bytes") && !stored.contains("secret"));
        assert!(stored.contains("content_blake3"));
        assert!(atoms[2].content.to_string().contains("call-1"));
        assert_eq!(atoms[4].role, "assistant");
        let dialogue = training_dialogue(
            &atoms
                .iter()
                .map(|atom| atom.content.clone())
                .collect::<Vec<_>>(),
        );
        assert_eq!(dialogue.len(), 5);
        assert!(dialogue[0].parts[1].get("object_locator").is_some());
        assert!(dialogue[0].parts[1].get("media_bytes").is_none());
    }

    fn general_purpose_png() -> String {
        base64::engine::general_purpose::STANDARD.encode(b"png-bytes")
    }

    fn streamed_atoms(bytes: &[u8]) -> Result<Vec<SemanticAtom>, serde_json::Error> {
        let mut atoms = Vec::new();
        try_for_each_request_atom(bytes, |atom| {
            atoms.push(atom);
            Ok::<(), serde_json::Error>(())
        })
        .map_err(|error| match error {
            RequestAtomError::Json(error) | RequestAtomError::Visitor(error) => error,
        })?;
        Ok(atoms)
    }
}

#[cfg(test)]
mod semantic_reasoning_tool_contracts {
    use super::*;
    use serde_json::json;

    #[test]
    fn chat_stream_preserves_fragmented_plaintext_reasoning() {
        let bytes = b"data: {\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"reasoning_content\":\"first \"}}]}\n\ndata: {\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"second\",\"content\":\"answer\"}}]}\n\ndata: [DONE]\n\n";
        let response = raw_return_document(bytes).unwrap();
        let body = session_body_from_documents(&json!({}), &response);
        assert!(
            body.turns
                .iter()
                .flat_map(|t| &t.parts)
                .any(|p| p.kind == "reasoning" && p.text.as_deref() == Some("first second"))
        );
        assert!(
            body.turns
                .iter()
                .flat_map(|t| &t.parts)
                .any(|p| p.text.as_deref() == Some("answer"))
        );
    }

    #[test]
    fn responses_summary_uses_real_document_owned_and_completed_stream_entries() {
        let response = json!({"output":[{"type":"reasoning","encrypted_content":"opaque","summary":[{"type":"summary_text","text":"actual summary"}]}]});
        let borrowed = session_body_from_documents(&json!({}), &response);
        let mut owned = SessionBody::from_request_document(json!({}));
        owned.append_return_document(response.clone());
        let wire = format!(
            "data: {}\n\ndata: [DONE]\n\n",
            json!({"type":"response.completed","response":response})
        );
        let streamed = raw_return_document(wire.as_bytes()).unwrap();
        let streamed = session_body_from_documents(&json!({}), &streamed);
        for body in [borrowed, owned, streamed] {
            assert_eq!(body.turns.len(), 1);
            assert_eq!(body.turns[0].role, "assistant");
            assert_eq!(
                body.turns[0].parts[0].text.as_deref(),
                Some("actual summary")
            );
            assert_eq!(
                body.turns[0].parts[0].reasoning_source.as_deref(),
                Some("responses.summary")
            );
        }
    }

    #[test]
    fn summary_is_readable_and_user_owned_encrypted_keys_survive() {
        let reasoning = json!({"type":"reasoning","encrypted_content":"opaque-provider","summary":[{"type":"summary_text","text":"visible summary"}]});
        let mut parts = Vec::new();
        push_content_part(&mut parts, &reasoning, None, None);
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0].kind, "reasoning");
        assert_eq!(parts[0].text.as_deref(), Some("visible summary"));
        let call = json!({"type":"tool_use","id":"call-1","name":"inspect","input":{"encrypted_content":"user value","nested":{"encrypted_reasoning":"ordinary data"}}});
        push_content_part(&mut parts, &call, None, None);
        assert_eq!(parts[1].tool_name.as_deref(), Some("inspect"));
        assert_eq!(parts[1].call_id.as_deref(), Some("call-1"));
        assert_eq!(
            parts[1].arguments.as_ref().unwrap()["encrypted_content"],
            "user value"
        );
        assert_eq!(
            parts[1].arguments.as_ref().unwrap()["nested"]["encrypted_reasoning"],
            "ordinary data"
        );
        let result = json!({"type":"tool_result","tool_use_id":"call-1","content":[{"type":"text","text":"tool reply"}],"is_error":false});
        push_content_part(&mut parts, &result, None, None);
        assert_eq!(parts[2].tool_call_id.as_deref(), Some("call-1"));
        assert_eq!(parts[2].result_content.as_ref(), result.get("content"));
        assert_eq!(parts[2].result_status.as_deref(), Some("observed"));
        let encoded = part_value(&parts[1], parts[1].text.clone());
        assert_eq!(encoded["tool_name"], "inspect");
        assert!(encoded["arguments"].is_object());
        assert!(encoded.get("text").is_none());
        assert!(encoded.get("arguments_text").is_none());
        let encoded_result = part_value(&parts[2], parts[2].text.clone());
        assert!(encoded_result.get("text").is_none());
        assert_eq!(encoded_result["result_content"], result["content"]);
    }
}

#[cfg(test)]
mod semantic_partial_stream_contracts {
    use super::*;
    use serde_json::json;

    fn accumulate(events: Vec<Value>) -> Value {
        let mut accumulator = ReturnDocumentAccumulator::default();
        for event in events {
            accumulator.push(event);
        }
        accumulator.finish().expect("observed stream is retained")
    }

    #[test]
    fn interrupted_responses_preserve_ordered_tools_reasoning_and_text() {
        let events = vec![
            json!({"type":"response.created","response":{"status":"in_progress","output":[]}}),
            json!({"type":"response.in_progress","response":{"status":"in_progress","output":[]}}),
            json!({"type":"response.output_item.added","output_index":0,"item":{"type":"reasoning","id":"reason-1","summary":[]}}),
            json!({"type":"response.reasoning_summary_text.delta","output_index":0,"summary_index":0,"delta":"visible "}),
            json!({"type":"response.reasoning_summary_text.delta","output_index":0,"summary_index":0,"delta":"thought"}),
            json!({"type":"response.output_item.added","output_index":1,"item":{"type":"function_call","id":"item-1","call_id":"call-1","name":"inspect","arguments":"","status":"in_progress"}}),
            json!({"type":"response.output_item.added","output_index":2,"item":{"type":"function_call","id":"item-2","call_id":"call-2","name":"read","arguments":"","status":"in_progress"}}),
            json!({"type":"response.function_call_arguments.delta","output_index":2,"delta":"{\"path\":\"b"}),
            json!({"type":"response.function_call_arguments.delta","output_index":1,"delta":"{\"path\":\"a\"}"}),
            json!({"type":"response.output_text.delta","output_index":3,"content_index":1000000000,"delta":"partial answer"}),
            json!({"type":"response.failed","response":{"status":"failed","output":[]}}),
        ];
        let wire = events
            .into_iter()
            .map(|event| format!("data: {event}\n\n"))
            .collect::<String>();
        let response = raw_return_document(wire.as_bytes()).expect("partial SSE is retained");
        assert_eq!(response["status"], "partial");
        let body = session_body_from_documents(&json!({}), &response);
        let parts: Vec<_> = body.turns.iter().flat_map(|turn| &turn.parts).collect();
        assert_eq!(parts[0].kind, "reasoning");
        assert_eq!(parts[0].text.as_deref(), Some("visible thought"));
        assert_eq!(parts[1].call_id.as_deref(), Some("call-1"));
        assert_eq!(parts[1].arguments.as_ref().unwrap()["path"], "a");
        assert_eq!(parts[2].call_id.as_deref(), Some("call-2"));
        assert_eq!(parts[2].arguments_text.as_deref(), Some("{\"path\":\"b"));
        assert!(parts[2].arguments.is_none());
        assert_eq!(parts[3].text.as_deref(), Some("partial answer"));
    }

    #[test]
    fn incomplete_snapshot_keeps_observed_items_and_adds_nonempty_terminal_content() {
        let events = vec![
            json!({"type":"response.output_item.added","output_index":0,"item":{"type":"message","id":"message-a","role":"assistant","content":[]}}),
            json!({"type":"response.output_item.added","output_index":1,"item":{"type":"function_call","id":"item-tool","call_id":"call-kept","name":"inspect","arguments":"{\"x\":1}"}}),
            json!({"type":"response.incomplete","response":{"status":"incomplete","output":[{"type":"message","id":"message-a","role":"assistant","content":[{"type":"output_text","text":"observed final fragment"}]}]}}),
        ];
        let wire = events
            .into_iter()
            .map(|event| format!("data: {event}\n\n"))
            .collect::<String>();
        let response = raw_return_document(wire.as_bytes()).unwrap();
        let body = session_body_from_documents(&json!({}), &response);
        let parts: Vec<_> = body.turns.iter().flat_map(|turn| &turn.parts).collect();
        assert_eq!(parts.len(), 2);
        assert_eq!(parts[0].text.as_deref(), Some("observed final fragment"));
        assert_eq!(parts[1].call_id.as_deref(), Some("call-kept"));
        assert_eq!(parts[1].arguments.as_ref().unwrap()["x"], 1);
        assert_eq!(response["status"], "partial");
    }

    #[test]
    fn empty_completed_output_keeps_finished_items_but_not_drafts() {
        let item = json!({"type":"message","role":"assistant","content":[{"type":"output_text","text":"final answer"}]});
        let response = accumulate(vec![
            json!({"type":"response.output_text.delta","output_index":0,"delta":"draft"}),
            json!({"type":"response.output_item.done","output_index":1,"item":item}),
            json!({"type":"response.output_item.added","output_index":1,"item":{"type":"message","content":[]}}),
            json!({"type":"response.completed","response":{"output":[],"status":"completed"}}),
        ]);
        assert_eq!(response, json!({"output":[item],"status":"completed"}));
    }

    #[test]
    fn completed_response_supersedes_observed_deltas_without_duplicates() {
        let response = accumulate(vec![
            json!({"type":"response.output_text.delta","output_index":0,"content_index":0,"delta":"old prefix"}),
            json!({"type":"response.completed","response":{"output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"final answer"}]}],"status":"completed"}}),
        ]);
        let body = session_body_from_documents(&json!({}), &response);
        assert_eq!(body.turns.len(), 1);
        assert_eq!(body.turns[0].parts.len(), 1);
        assert_eq!(body.turns[0].parts[0].text.as_deref(), Some("final answer"));
        assert_eq!(response["status"], "completed");
    }

    #[test]
    fn interrupted_anthropic_tool_retains_invalid_json_fragment() {
        let response = accumulate(vec![
            json!({"type":"message_start","message":{"role":"assistant"}}),
            json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"call-a","name":"inspect","input":{}}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"path\":"}}),
        ]);
        let body = session_body_from_documents(&json!({}), &response);
        let part = &body.turns[0].parts[0];
        assert_eq!(part.call_id.as_deref(), Some("call-a"));
        assert_eq!(part.arguments_text.as_deref(), Some("{\"path\":"));
        assert_eq!(part.completeness.as_deref(), Some("partial"));
        assert!(part.arguments.is_none());
    }
}
