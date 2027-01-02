//! Incremental carrier-backed compact translation with a RAM metadata index.
use crate::json_source::{CHUNK, DiskNodes, Kind, Node, Result, Scanner, Span, index};
#[cfg(test)]
use std::fs::File;
use std::io::{BufWriter, Cursor, Read, Seek, SeekFrom, Write};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

#[derive(Clone, Copy)]
enum Capture {
    Root,
    Output,
    Item,
    Content,
    Part,
    Usage,
    UsageDetails,
    UsageEnvelope,
    Skip,
}

fn recognized_key(capture: Capture, key: &str) -> bool {
    match capture {
        Capture::Root => matches!(
            key,
            "id" | "error"
                | "status"
                | "incomplete_details"
                | "output"
                | "usage"
                | "message"
                | "response"
                | "service_tier"
        ),
        Capture::Item => matches!(
            key,
            "id" | "type" | "status" | "incomplete_details" | "encrypted_content" | "content"
        ),
        Capture::Part => matches!(key, "type" | "text"),
        Capture::UsageEnvelope => matches!(key, "usage" | "service_tier"),
        Capture::Usage | Capture::UsageDetails => matches!(
            key,
            "service_tier"
                | "input_tokens"
                | "prompt_tokens"
                | "output_tokens"
                | "completion_tokens"
                | "prompt_cache_hit_tokens"
                | "prompt_cache_miss_tokens"
                | "input_tokens_details"
                | "prompt_tokens_details"
                | "cache_read_input_tokens"
                | "cache_creation_input_tokens"
                | "cache_creation"
                | "cached_tokens"
                | "ephemeral_5m_input_tokens"
                | "ephemeral_1h_input_tokens"
                | "cache_read_observed"
                | "cache_usage_complete"
        ),
        _ => false,
    }
}

impl crate::json_source::CapturePolicy for Capture {
    fn field(self, key: &str) -> Self {
        match (self, key) {
            (Self::Root, "output") => Self::Output,
            (Self::Root | Self::UsageEnvelope, "usage") => Self::Usage,
            (Self::Root, "message" | "response") => Self::UsageEnvelope,
            (Self::Usage, "input_tokens_details" | "prompt_tokens_details" | "cache_creation") => {
                Self::UsageDetails
            }
            (Self::Item, "content") => Self::Content,
            _ => Self::Skip,
        }
    }
    fn element(self) -> Self {
        match self {
            Self::Output => Self::Item,
            Self::Content => Self::Part,
            _ => Self::Skip,
        }
    }
    fn retain_field(self, key: &str) -> bool {
        recognized_key(self, key)
            && matches!(
                self,
                Self::Root
                    | Self::Item
                    | Self::Part
                    | Self::Usage
                    | Self::UsageDetails
                    | Self::UsageEnvelope
            )
    }
    fn retain_elements(self) -> bool {
        matches!(self, Self::Output | Self::Content)
    }
    fn retain_raw_fields(self) -> bool {
        matches!(self, Self::Root)
    }
    fn retain_raw_field(self, key: &str) -> bool {
        matches!(self, Self::Root)
            && !matches!(key, "id" | "object" | "status" | "error" | "output")
    }
}

fn completed(scanner: &mut Scanner, node: &Node) -> Result<()> {
    if node
        .get("incomplete_details")
        .is_some_and(|n| !matches!(n.kind, Kind::Null))
    {
        return Err("provider_not_completed");
    }
    if let Some(status) = node.get("status")
        && !matches!(status.kind, Kind::Null)
        && !scanner.equals(status, "completed")?
    {
        return Err("provider_not_completed");
    }
    Ok(())
}

fn write(out: &mut impl Write, bytes: &[u8]) -> Result<()> {
    out.write_all(bytes).map_err(|_| "compact_file_io")
}

fn legacy_text(scanner: &mut Scanner, item: &Node) -> Result<bool> {
    let Some(content) = item.get("content") else {
        return Ok(false);
    };
    if content.string() {
        return Ok(content.nonempty_string());
    }
    let Kind::Array(parts) = &content.kind else {
        return Ok(false);
    };
    let mut at = parts.head;
    let mut nonempty = false;
    while let Some(part) = scanner.disk_node(&mut at)? {
        if let Some(kind) = part.get("type")
            && kind.string()
            && !scanner.equals(kind, "output_text")?
            && !scanner.equals(kind, "input_text")?
            && !scanner.equals(kind, "text")?
        {
            return Ok(false);
        }
        let Some(text) = part.get("text").filter(|n| n.string()) else {
            return Ok(false);
        };
        nonempty |= text.nonempty_string();
    }
    Ok(nonempty)
}

#[derive(Clone, Copy)]
pub(super) struct CompactOutput {
    pub sse: bool,
    pub summary: bool,
}

fn emit_text(
    scanner: &mut Scanner,
    item: &Node,
    mut emit: impl FnMut(&[u8]) -> Result<()>,
) -> Result<()> {
    let content = item.get("content").ok_or("output_item_malformed")?;
    if content.string() {
        scanner.seek(content.span.start)?;
        scanner.string(&mut emit)?;
    } else if let Kind::Array(parts) = &content.kind {
        let mut at = parts.head;
        while let Some(part) = scanner.disk_node(&mut at)? {
            let text = part.get("text").ok_or("output_item_malformed")?;
            scanner.seek(text.span.start)?;
            scanner.string(&mut emit)?;
        }
    }
    Ok(())
}

enum CheckpointText<'a> {
    Message(&'a Node),
    Summary(DiskNodes),
}

fn emit_checkpoint(
    scanner: &mut Scanner,
    out: &mut impl Write,
    root: &Node,
    source: CheckpointText<'_>,
    suffix: Option<usize>,
) -> Result<()> {
    write(out, br#"{"id":"cmp_"#)?;
    if let Some(id) = root.get("id").filter(|n| n.string()) {
        // Copy the interior verbatim: JSON escapes remain escapes, even for very large IDs.
        scanner.seek(id.span.start + 1)?;
        let mut remaining = id.span.end - id.span.start - 2;
        let mut buffer = [0; CHUNK];
        while remaining > 0 {
            scanner.check_cancelled()?;
            let length = remaining.min(CHUNK as u64) as usize;
            scanner
                .reader
                .read_exact(&mut buffer[..length])
                .map_err(|_| "compact_file_io")?;
            write(out, &buffer[..length])?;
            remaining -= length as u64;
        }
    } else {
        write(out, b"compact")?;
    }
    if let Some(index) = suffix {
        write!(out, "_{index}").map_err(|_| "compact_file_io")?;
    }
    write(
        out,
        br#"","type":"compaction","encrypted_content":"mtc-compact-v1."#,
    )?;
    {
        let mut encoder = base64::write::EncoderWriter::new(
            &mut *out,
            &base64::engine::general_purpose::URL_SAFE_NO_PAD,
        );
        // Keep one encoder across all parts: base64 boundaries follow concatenated UTF-8.
        match source {
            CheckpointText::Message(item) => {
                emit_text(scanner, item, |bytes| write(&mut encoder, bytes))?
            }
            CheckpointText::Summary(items) => {
                let mut at = items.head;
                let mut bytes_written = 0usize;
                let mut append = |bytes: &[u8]| {
                    bytes_written += bytes.len();
                    if bytes_written
                        > crate::api::responses_via_chat::responses::MAX_ACCUMULATED_BYTES
                    {
                        return Err("compaction_text_too_large");
                    }
                    write(&mut encoder, bytes)
                };
                let mut found = false;
                while let Some(item) = scanner.disk_node(&mut at)? {
                    let kind = item.get("type").ok_or("output_item_malformed")?;
                    if scanner.equals(kind, "reasoning")? {
                        continue;
                    }
                    if !scanner.equals(kind, "message")? || !legacy_text(scanner, &item)? {
                        return Err("compaction_text_missing");
                    }
                    if found {
                        append(b"\n")?;
                    }
                    emit_text(scanner, &item, &mut append)?;
                    found = true;
                }
                if !found {
                    return Err("compaction_text_missing");
                }
            }
        }
        encoder.finish().map_err(|_| "compact_file_io")?;
    }
    write(out, br#""}"#)
}

const COMPLETED_PREFIX: &[u8] =
    b"event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":";

struct ResponseLayout {
    status: Span,
    output_start: u64,
    items: DiskNodes,
    end: u64,
}

fn position(out: &mut (impl Write + Seek)) -> Result<u64> {
    out.stream_position().map_err(|_| "compact_file_io")
}

fn emit_response(
    scanner: &mut Scanner,
    out: &mut (impl Write + Seek),
    root: &Node,
    items: DiskNodes,
    native: bool,
    summary: bool,
) -> Result<ResponseLayout> {
    write(out, b"{")?;
    let mut field = root.raw_fields.map(|fields| fields.head).unwrap_or(0);
    while field != 0 {
        scanner.check_cancelled()?;
        let (span, next) = scanner
            .index
            .as_mut()
            .ok_or("compact_file_io")?
            .span(field)?;
        scanner.copy(span, out)?;
        write(out, b",")?;
        field = next;
    }
    write(out, br#""id":"#)?;
    if let Some(id) = root.get("id").filter(|n| n.string()) {
        scanner.copy(id.span, out)?;
    } else {
        write(out, br#""resp_compact""#)?;
    }
    write(out, br#","object":"response","error":null,"status":"#)?;
    let status_start = position(out)?;
    write(out, br#""completed""#)?;
    let status = Span {
        start: status_start,
        end: position(out)?,
    };
    write(out, br#","output":["#)?;
    let output_start = position(out)?;
    let mut item_spans = DiskNodes { head: 0, count: 0 };
    let mut span_tail = 0;
    let mut at = items.head;
    let mut index = 0;
    while let Some(item) = scanner.disk_node(&mut at)? {
        if summary
            && native
            && !scanner.equals(
                item.get("type").ok_or("output_item_malformed")?,
                "compaction",
            )?
        {
            continue;
        }
        if index != 0 {
            write(out, b",")?;
        }
        let start = position(out)?;
        if summary && !native {
            emit_checkpoint(scanner, out, root, CheckpointText::Summary(items), None)?;
            at = 0;
        } else if !native
            && scanner.equals(item.get("type").ok_or("output_item_malformed")?, "message")?
            && legacy_text(scanner, &item)?
        {
            emit_checkpoint(
                scanner,
                out,
                root,
                CheckpointText::Message(&item),
                (items.count != 1).then_some(index),
            )?;
        } else {
            scanner.copy(item.span, out)?;
        }
        let span = Span {
            start,
            end: position(out)?,
        };
        let record = scanner
            .index
            .as_mut()
            .ok_or("compact_file_io")?
            .append_span(&mut span_tail, span)?;
        if item_spans.head == 0 {
            item_spans.head = record;
        }
        item_spans.count += 1;
        index += 1;
    }
    write(out, b"]}")?;
    Ok(ResponseLayout {
        status,
        output_start,
        items: item_spans,
        end: position(out)?,
    })
}

/// Host evidence, constructed only after the complete compact response has been
/// validated and the corresponding output file has been written successfully.
/// It cannot be supplied through HTTP headers or provider JSON fields.
#[derive(Clone)]
pub(in crate::api) struct ValidatedCompact {
    usage: Option<crate::model::TokenUsage>,
    usage_invalid: bool,
    response_id: Option<String>,
    body_bytes: u64,
    first_billable_byte_end: u64,
}

impl ValidatedCompact {
    pub(in crate::api::proxy) fn summary(
        &self,
    ) -> crate::api::proxy::sse_capture::ResponsesSseSummary {
        crate::api::proxy::sse_capture::ResponsesSseSummary {
            outcome: crate::api::proxy::sse_capture::ResponsesSseOutcome::Completed {
                response_id: self.response_id.clone(),
            },
            supplier_rate_limited: false,
            supplier_reason: None,
            supplier_overload_code: false,
            usage: self.usage.clone(),
            usage_invalid: self.usage_invalid,
            observed_protocol_invalid: false,
            independently_observed_protocol_invalid: false,
            protocol_invalid: false,
        }
    }

    pub(in crate::api::proxy) fn first_billable_byte_end(&self) -> u64 {
        self.first_billable_byte_end
    }

    pub(in crate::api::proxy) fn expected_body_bytes(&self) -> u64 {
        self.body_bytes
    }
}

pub(super) struct TranslatedCompact<T, P = Cursor<Vec<u8>>> {
    // Production consumes only evidence and replay pieces; file fixtures also
    // read the generic translated output directly. Keep its ownership intact.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "translated output is read by file-based test fixtures"
        )
    )]
    pub(super) file: T,
    pub(super) pieces: P,
    pub(super) physical_body_bytes: u64,
    pub(super) evidence: ValidatedCompact,
}

pub(super) struct PreparedCompact<W> {
    file: W,
    index: index::Index,
    layout: ResponseLayout,
    evidence: ValidatedCompact,
}
impl<W> PreparedCompact<W> {
    pub(super) fn close_output(self) -> PreparedCompact<()> {
        drop(self.file);
        PreparedCompact {
            file: (),
            index: self.index,
            layout: self.layout,
            evidence: self.evidence,
        }
    }
    pub(super) fn finish<P: Write + Seek>(
        mut self,
        plan: P,
        sse: bool,
        cancelled: &AtomicBool,
    ) -> Result<TranslatedCompact<W, P>> {
        let physical_body_bytes = self.layout.end;
        let (pieces, body_bytes, first_billable_byte_end) =
            response_pieces(self.layout, sse, &mut self.index, cancelled, plan)?;
        self.evidence.body_bytes = body_bytes;
        self.evidence.first_billable_byte_end = first_billable_byte_end;
        Ok(TranslatedCompact {
            file: self.file,
            pieces,
            physical_body_bytes,
            evidence: self.evidence,
        })
    }
}

pub(super) enum CompactPiece {
    Range(std::ops::Range<u64>),
    Bytes(Vec<u8>),
}

fn response_pieces<P: Write + Seek>(
    layout: ResponseLayout,
    sse: bool,
    index: &mut index::Index,
    cancelled: &AtomicBool,
    mut plan: P,
) -> Result<(P, u64, u64)> {
    use CompactPiece::{Bytes, Range};
    plan.seek(SeekFrom::Start(0))
        .map_err(|_| "compact_file_io")?;
    let mut out = BufWriter::with_capacity(CHUNK, &mut plan);
    let mut total = 0u64;
    let mut emit = |piece: CompactPiece| -> Result<()> {
        if cancelled.load(Ordering::Relaxed) {
            return Err("compact_cancelled");
        }
        let length = match piece {
            Range(range) => {
                write(&mut out, &[0])?;
                write(&mut out, &range.start.to_le_bytes())?;
                write(&mut out, &range.end.to_le_bytes())?;
                range.end - range.start
            }
            Bytes(bytes) => {
                write(&mut out, &[1])?;
                write(&mut out, &(bytes.len() as u64).to_le_bytes())?;
                write(&mut out, &bytes)?;
                bytes.len() as u64
            }
        };
        total = total.checked_add(length).ok_or("compact_file_io")?;
        Ok(())
    };
    let mut first_billable = 0;
    if !sse {
        emit(Range(0..layout.end))?;
    } else {
        emit(Bytes(
            b"event: response.created\ndata: {\"type\":\"response.created\",\"response\":".to_vec(),
        ))?;
        emit(Range(0..layout.status.start))?;
        emit(Bytes(br#""in_progress""#.to_vec()))?;
        emit(Range(layout.status.end..layout.output_start))?;
        emit(Bytes(b"]}}\n\n".to_vec()))?;
        let mut at = layout.items.head;
        let mut item_index = 0usize;
        // Track the boundary without borrowing the closure's running total.
        let mut added_lengths = 0u64;
        while at != 0 {
            let (item, next) = index.span(at)?;
            for event in ["response.output_item.added", "response.output_item.done"] {
                let prefix = format!("event: {event}\ndata: {{\"type\":\"{event}\",\"output_index\":{item_index},\"item\":").into_bytes();
                if item_index == 0 && event == "response.output_item.added" {
                    added_lengths = prefix.len() as u64 + item.end - item.start + 3;
                }
                emit(Bytes(prefix))?;
                emit(Range(item.start..item.end))?;
                emit(Bytes(b"}\n\n".to_vec()))?;
            }
            at = next;
            item_index += 1;
        }
        if layout.items.count != 0 {
            first_billable =
                b"event: response.created\ndata: {\"type\":\"response.created\",\"response\":".len()
                    as u64
                    + layout.status.start
                    + br#""in_progress""#.len() as u64
                    + layout.output_start
                    - layout.status.end
                    + b"]}}\n\n".len() as u64
                    + added_lengths;
        }
        emit(Bytes(COMPLETED_PREFIX.to_vec()))?;
        emit(Range(0..layout.end))?;
        emit(Bytes(b"}\n\n".to_vec()))?;
    }
    out.flush().map_err(|_| "compact_file_io")?;
    drop(out);
    plan.seek(SeekFrom::Start(0))
        .map_err(|_| "compact_file_io")?;
    Ok((
        plan,
        total,
        if first_billable == 0 {
            total
        } else {
            first_billable
        },
    ))
}

#[cfg(test)]
fn read_piece(input: &mut impl Read) -> Result<Option<CompactPiece>> {
    let mut tag = [0];
    if input.read(&mut tag).map_err(|_| "compact_file_io")? == 0 {
        return Ok(None);
    }
    let mut word = [0; 8];
    input.read_exact(&mut word).map_err(|_| "compact_file_io")?;
    let first = u64::from_le_bytes(word);
    match tag[0] {
        0 => {
            input.read_exact(&mut word).map_err(|_| "compact_file_io")?;
            Ok(Some(CompactPiece::Range(first..u64::from_le_bytes(word))))
        }
        1 => {
            let mut buffer = [0; 256];
            let length = usize::try_from(first).map_err(|_| "compact_file_io")?;
            let bytes = buffer.get_mut(..length).ok_or("compact_file_io")?;
            input.read_exact(bytes).map_err(|_| "compact_file_io")?;
            Ok(Some(CompactPiece::Bytes(bytes.to_vec())))
        }
        _ => Err("compact_file_io"),
    }
}

fn small_string(scanner: &mut Scanner, node: &Node, maximum: usize) -> Result<Option<String>> {
    if !node.string() {
        return Ok(None);
    }
    scanner.seek(node.span.start)?;
    let mut value = Vec::new();
    let mut overflowed = false;
    scanner.string(|bytes| {
        if !overflowed && value.len().saturating_add(bytes.len()) <= maximum {
            value.extend_from_slice(bytes);
        } else {
            overflowed = true;
            value.clear();
        }
        Ok(())
    })?;
    Ok((!overflowed).then(|| String::from_utf8(value).expect("scanner validates UTF-8")))
}

fn response_identity(scanner: &mut Scanner, node: &Node) -> Result<Option<String>> {
    scanner.seek(node.span.start)?;
    let mut value = String::new();
    let mut pending = String::new();
    let mut pending_overflow = false;
    let mut invalid = false;
    scanner.string(|bytes| {
        for character in std::str::from_utf8(bytes)
            .map_err(|_| "invalid_json")?
            .chars()
        {
            if invalid {
                continue;
            }
            if character.is_whitespace() {
                if !value.is_empty() {
                    if pending.len() + character.len_utf8() <= 256 {
                        pending.push(character);
                    } else {
                        pending_overflow = true;
                    }
                }
            } else if pending_overflow
                || character.is_control()
                || pending.chars().any(char::is_control)
                || value.len() + pending.len() + character.len_utf8() > 256
            {
                invalid = true;
            } else {
                value.push_str(&pending);
                pending.clear();
                value.push(character);
            }
        }
        Ok(())
    })?;
    Ok((!invalid && !value.is_empty()).then_some(value))
}

/// Project only billing fields; unknown metadata remains in the output spans.
/// Invalid types remain invalid rather than being turned into absent counters.
fn usage_section(scanner: &mut Scanner, node: &Node) -> Result<serde_json::Value> {
    use serde_json::{Map, Value};
    Ok(match &node.kind {
        Kind::Null => Value::Null,
        Kind::Bool(value) => Value::Bool(*value),
        Kind::Number => {
            // Only an integral i64 can be a valid reported counter. Longer
            // spellings cannot become a valid integer under the existing parser.
            let length = node.span.end - node.span.start;
            if length > 20 {
                Value::Null
            } else {
                scanner.seek(node.span.start)?;
                let mut bytes = vec![0; length as usize];
                scanner
                    .reader
                    .read_exact(&mut bytes)
                    .map_err(|_| "compact_file_io")?;
                serde_json::from_slice(&bytes).unwrap_or(Value::Null)
            }
        }
        Kind::String(_) => Value::String(
            small_string(scanner, node, 256)?
                .unwrap_or_else(|| "invalid_oversized_field".to_owned()),
        ),
        Kind::Array(_) => Value::Array(Vec::new()),
        Kind::Object(fields) => {
            let mut values = Map::new();
            for (key, value) in fields {
                if matches!(
                    key.as_str(),
                    "usage"
                        | "message"
                        | "response"
                        | "service_tier"
                        | "input_tokens"
                        | "prompt_tokens"
                        | "output_tokens"
                        | "completion_tokens"
                        | "prompt_cache_hit_tokens"
                        | "prompt_cache_miss_tokens"
                        | "input_tokens_details"
                        | "prompt_tokens_details"
                        | "cache_read_input_tokens"
                        | "cache_creation_input_tokens"
                        | "cache_creation"
                        | "cached_tokens"
                        | "ephemeral_5m_input_tokens"
                        | "ephemeral_1h_input_tokens"
                        | "cache_read_observed"
                        | "cache_usage_complete"
                ) {
                    values.insert(key.clone(), usage_section(scanner, value)?);
                }
            }
            Value::Object(values)
        }
    })
}

/// The caller owns temporary-file lifecycle and async I/O. Returns a rewound output file.
#[cfg(test)]
fn translate(input: File, output: File, wrap_as_sse: bool) -> Result<TranslatedCompact<File>> {
    translate_cancellable(
        input,
        output,
        tempfile::tempfile().unwrap(),
        wrap_as_sse,
        Arc::new(AtomicBool::new(false)),
    )
}

#[cfg(test)]
fn translate_cancellable(
    input: File,
    output: File,
    index_file: File,
    wrap_as_sse: bool,
    cancelled: Arc<AtomicBool>,
) -> Result<TranslatedCompact<File>> {
    translate_scanner(
        Scanner::with_index(input, index_file)?,
        output,
        Cursor::new(Vec::new()),
        wrap_as_sse,
        cancelled,
    )
}

pub(super) fn prepare_carrier<W: Write + Seek>(
    input: Arc<crate::gateway_body::carrier::BodyCarrier>,
    output: W,
    format: CompactOutput,
    cancelled: Arc<AtomicBool>,
    runtime: tokio::runtime::Handle,
    wake: Arc<tokio::sync::Notify>,
    index: index::Index,
) -> Result<PreparedCompact<W>> {
    prepare_scanner(
        Scanner::from_carrier(input, runtime, cancelled.clone(), wake, index)?,
        output,
        format,
        cancelled,
    )
}

#[cfg(test)]
fn translate_scanner<W: Write + Seek, P: Write + Seek>(
    scanner: Scanner,
    output: W,
    plan: P,
    wrap_as_sse: bool,
    cancelled: Arc<AtomicBool>,
) -> Result<TranslatedCompact<W, P>> {
    prepare_scanner(
        scanner,
        output,
        CompactOutput {
            sse: wrap_as_sse,
            summary: false,
        },
        cancelled.clone(),
    )?
    .finish(plan, wrap_as_sse, &cancelled)
}

fn prepare_scanner<W: Write + Seek>(
    mut scanner: Scanner,
    mut output: W,
    format: CompactOutput,
    cancelled: Arc<AtomicBool>,
) -> Result<PreparedCompact<W>> {
    scanner.index.as_mut().ok_or("compact_file_io")?.cancelled = cancelled.clone();
    scanner.cancelled = cancelled;
    scanner.seek(0)?;
    let root = scanner.value(Capture::Root, 0)?;
    scanner.whitespace()?;
    if scanner.peek()?.is_some() {
        return Err("invalid_json");
    }
    if root
        .get("error")
        .is_some_and(|n| !matches!(n.kind, Kind::Null))
    {
        return Err("provider_error");
    }
    completed(&mut scanner, &root)?;
    let nodes = match root.get("output").map(|n| &n.kind) {
        Some(Kind::Array(nodes)) if nodes.count != 0 => *nodes,
        _ => return Err("compaction_item_missing"),
    };
    let mut native = false;
    let mut at = nodes.head;
    while let Some(node) = scanner.disk_node(&mut at)? {
        let kind = node
            .get("type")
            .filter(|n| n.nonempty_string())
            .ok_or("output_item_malformed")?;
        completed(&mut scanner, &node)?;
        if scanner.equals(kind, "compaction")? {
            if format.summary && native {
                return Err("compaction_item_malformed");
            }
            native = true;
            if !node
                .get("encrypted_content")
                .is_some_and(Node::nonempty_string)
            {
                return Err("compaction_item_malformed");
            }
        }
    }
    let projected = usage_section(&mut scanner, &root)?;
    let (usage, usage_invalid) =
        match crate::api::proxy::response_metadata::usage_from_value_checked(&projected) {
            Ok(usage) => (usage, false),
            Err(()) => (None, true),
        };
    let response_id = match root.get("id") {
        Some(node) if node.string() => response_identity(&mut scanner, node)?,
        _ => Some("resp_compact".to_owned()),
    };
    if ((format.sse || format.summary) && response_id.is_none())
        || (format.summary && !root.get("id").is_some_and(Node::nonempty_string))
    {
        return Err("upstream_invalid_response");
    }
    output
        .seek(SeekFrom::Start(0))
        .map_err(|_| "compact_file_io")?;
    let layout = {
        let mut out = BufWriter::with_capacity(CHUNK, &mut output);
        let layout = emit_response(&mut scanner, &mut out, &root, nodes, native, format.summary)?;
        // The completed event contains the entire encoded item plus response metadata.
        if format.summary
            && format.sse
            && layout.end + (COMPLETED_PREFIX.len() + b"}\n\n".len()) as u64
                > crate::provider::SseFramingLimits::DEFAULT_EVENT_BYTES as u64
        {
            return Err("compaction_text_too_large");
        }
        out.flush().map_err(|_| "compact_file_io")?;
        layout
    };
    output
        .seek(SeekFrom::Start(0))
        .map_err(|_| "compact_file_io")?;
    let index = scanner.index.take().ok_or("compact_file_io")?;
    Ok(PreparedCompact {
        file: output,
        index,
        layout,
        evidence: ValidatedCompact {
            usage,
            usage_invalid,
            response_id,
            body_bytes: 0,
            first_billable_byte_end: 0,
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::responses_via_chat::responses::compaction_item;
    use serde_json::{Value, json};

    #[tokio::test]
    async fn carrier_translation_preserves_large_legacy_text_and_cancellation() {
        use crate::archive_staging::{
            ArchiveStagingKey, ArchiveStagingOwner, ArchiveStagingPurpose,
        };
        use crate::gateway_body::{
            carrier::{BodyCarrier, CarrierCapture},
            memory::ProxyMemoryBudget,
        };
        let text = "😀text\n".repeat(CHUNK);
        let fixture = json!({"id":"carrier-large","output":[{"type":"message","content":text}]});
        let encoded = serde_json::to_vec(&fixture).unwrap();
        let chunks: Vec<_> = encoded
            .chunks(CHUNK - 3)
            .map(|chunk| Ok::<_, std::io::Error>(bytes::Bytes::copy_from_slice(chunk)))
            .collect();
        let id = uuid::Uuid::new_v4();
        let body = BodyCarrier::capture(
            futures_util::stream::iter(chunks),
            CarrierCapture::new(
                Arc::new(ProxyMemoryBudget::new(32 * 1024 * 1024)),
                None,
                ArchiveStagingKey::new(
                    ArchiveStagingOwner::ProxyRequest(id),
                    ArchiveStagingPurpose::Response,
                    id,
                )
                .unwrap(),
            ),
        )
        .await
        .unwrap();
        let runtime = tokio::runtime::Handle::current();
        let source = body.clone();
        let handle = runtime.clone();
        let translated = tokio::task::spawn_blocking(move || {
            prepare_carrier(
                source,
                Cursor::new(Vec::new()),
                CompactOutput {
                    sse: false,
                    summary: false,
                },
                Arc::new(AtomicBool::new(false)),
                handle,
                Arc::new(tokio::sync::Notify::new()),
                index::Index::memory().unwrap(),
            )?
            .finish(Cursor::new(Vec::new()), false, &AtomicBool::new(false))
        })
        .await
        .unwrap()
        .unwrap();
        let response: Value = serde_json::from_slice(translated.file.get_ref()).unwrap();
        assert_eq!(
            response["output"],
            json!([compaction_item("cmp_carrier-large", &text)])
        );
        assert_eq!(
            translated.evidence.expected_body_bytes(),
            translated.file.get_ref().len() as u64
        );
        let cancelled = tokio::task::spawn_blocking(move || {
            prepare_carrier(
                body,
                Cursor::new(Vec::new()),
                CompactOutput {
                    sse: false,
                    summary: false,
                },
                Arc::new(AtomicBool::new(true)),
                runtime,
                Arc::new(tokio::sync::Notify::new()),
                index::Index::memory().unwrap(),
            )
        })
        .await
        .unwrap();
        assert!(matches!(cancelled, Err("compact_cancelled")));
    }

    #[test]
    fn metadata_keys_and_many_output_items_use_disk_cursors() {
        let long_key = "k".repeat(CHUNK * 2);
        let mut value = json!({"output":[], "usage":{"input_tokens":5}});
        value
            .as_object_mut()
            .unwrap()
            .insert(long_key.clone(), json!({"nested":"preserved"}));
        for number in 0..1024 {
            value
                .as_object_mut()
                .unwrap()
                .insert(format!("unknown_{number}"), json!(number));
            value["output"].as_array_mut().unwrap().push(
                json!({"type":"compaction","encrypted_content":format!("checkpoint_{number}")}),
            );
        }
        let mut input = tempfile::tempfile().unwrap();
        input
            .write_all(&serde_json::to_vec(&value).unwrap())
            .unwrap();
        input.rewind().unwrap();
        let mut scanner = Scanner::new(input);
        let root = scanner.value(Capture::Root, 0).unwrap();
        let Kind::Object(fields) = &root.kind else {
            panic!("object");
        };
        assert_eq!(fields.len(), 2); // Only output and usage are retained in memory.
        let Kind::Array(items) = &root.get("output").unwrap().kind else {
            panic!("array");
        };
        assert_eq!(items.count, 1024);
        assert_eq!(root.raw_fields.unwrap().count, 1026);
        let mut input = scanner.reader.into_inner();
        input.rewind().unwrap();
        let mut file = tempfile::tempfile().unwrap();
        std::io::copy(&mut input, &mut file).unwrap();
        let translated = translate(file, tempfile::tempfile().unwrap(), false).unwrap();
        let mut body = write_translated_file(translated);
        body.rewind().unwrap();
        let actual: Value = serde_json::from_reader(body).unwrap();
        assert_eq!(actual[&long_key], value[&long_key]);
        assert_eq!(actual["output"], value["output"]);
        assert_eq!(actual["unknown_1023"], 1023);
    }

    #[test]
    fn escaped_duplicate_keys_and_large_duplicate_keys_remain_invalid() {
        let long_key = "x".repeat(CHUNK * 2);
        for body in [
            r#"{"metadata":{"a":1,"\u0061":2},"output":[{"type":"compaction","encrypted_content":"x"}]}"#.to_owned(),
            format!("{{\"{long_key}\":1,\"{long_key}\":2,\"output\":[{{\"type\":\"compaction\",\"encrypted_content\":\"x\"}}]}}"),
        ] {
            let mut input = tempfile::tempfile().unwrap();
            input.write_all(body.as_bytes()).unwrap();
            assert!(matches!(translate(input, tempfile::tempfile().unwrap(), true), Err("duplicate_json_key")));
        }
    }

    #[test]
    fn delivery_boundary_excludes_created_and_incomplete_item_prefixes() {
        let body = br#"{"output":[{"type":"compaction","encrypted_content":"opaque"}]}"#;
        for sse in [false, true] {
            let mut input = tempfile::tempfile().unwrap();
            input.write_all(body).unwrap();
            let translated = translate(input, tempfile::tempfile().unwrap(), sse).unwrap();
            let boundary = translated.evidence.first_billable_byte_end() as usize;
            let mut bytes = Vec::new();
            write_translated_file(translated)
                .read_to_end(&mut bytes)
                .unwrap();
            if sse {
                let prefix = std::str::from_utf8(&bytes[..boundary]).unwrap();
                assert!(prefix.ends_with("}\n\n"));
                assert!(prefix.contains("event: response.output_item.added\n"));
                assert!(!prefix.contains("event: response.output_item.done\n"));
                assert!(
                    std::str::from_utf8(&bytes[boundary..])
                        .unwrap()
                        .starts_with("event: response.output_item.done\n")
                );
            } else {
                assert_eq!(boundary, bytes.len());
            }
        }
    }

    #[test]
    fn finite_number_semantics_match_unique_json() {
        for number in [
            "1e999",
            "-1e999",
            "1.2e3",
            "0e999",
            "18446744073709551616",
            "1e-999",
        ] {
            let body = format!(
                "{{\"unknown\":{number},\"output\":[{{\"type\":\"compaction\",\"encrypted_content\":\"opaque\"}}]}}"
            );
            let expected = crate::api::sse::parse_unique_json(body.as_bytes()).is_ok();
            let mut input = tempfile::tempfile().unwrap();
            input.write_all(body.as_bytes()).unwrap();
            assert_eq!(
                translate(input, tempfile::tempfile().unwrap(), false).is_ok(),
                expected,
                "{number}"
            );
        }
    }

    #[test]
    fn cancellation_interrupts_large_string_at_next_chunk() {
        let mut input = tempfile::tempfile().unwrap();
        input.write_all(b"\"").unwrap();
        input.write_all(&vec![b'x'; CHUNK * 3]).unwrap();
        input.write_all(b"\"").unwrap();
        input.rewind().unwrap();
        let mut scanner = Scanner::new(input);
        let cancelled = scanner.cancelled.clone();
        let mut consumed = 0usize;
        let result = scanner.string(|bytes| {
            consumed += bytes.len();
            cancelled.store(true, Ordering::Relaxed);
            Ok(())
        });
        assert_eq!(result, Err("compact_cancelled"));
        assert!(consumed <= CHUNK);
        assert!(scanner.position < (CHUNK * 3) as u64);
    }

    fn write_translated_file(mut translated: TranslatedCompact<File>) -> File {
        let mut output = tempfile::tempfile().unwrap();
        while let Some(piece) = read_piece(&mut translated.pieces).unwrap() {
            match piece {
                CompactPiece::Bytes(bytes) => output.write_all(&bytes).unwrap(),
                CompactPiece::Range(range) => {
                    translated.file.seek(SeekFrom::Start(range.start)).unwrap();
                    let copied = std::io::copy(
                        &mut (&mut translated.file).take(range.end - range.start),
                        &mut output,
                    )
                    .unwrap();
                    assert_eq!(copied, range.end - range.start);
                }
            }
        }
        assert_eq!(
            output.metadata().unwrap().len(),
            translated.evidence.expected_body_bytes()
        );
        output.rewind().unwrap();
        output
    }

    fn run(bytes: &[u8], sse: bool) -> Result<Vec<u8>> {
        let mut input = tempfile::tempfile().unwrap();
        input.write_all(bytes).unwrap();
        let mut output =
            write_translated_file(translate(input, tempfile::tempfile().unwrap(), sse)?);
        let mut bytes = Vec::new();
        output.read_to_end(&mut bytes).unwrap();
        Ok(bytes)
    }

    fn events(bytes: &[u8]) -> Vec<Value> {
        std::str::from_utf8(bytes)
            .unwrap()
            .lines()
            .filter_map(|line| line.strip_prefix("data: "))
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    #[test]
    fn summary_merges_messages_into_one_resumable_checkpoint() {
        let translate_summary = |items: Value, sse: bool| -> Result<Value> {
            let mut input = tempfile::tempfile().unwrap();
            serde_json::to_writer(&mut input, &json!({"id":"resp_test","output":items})).unwrap();
            let cancelled = Arc::new(AtomicBool::new(false));
            let prepared = prepare_scanner(
                Scanner::with_index(input, tempfile::tempfile().unwrap())?,
                tempfile::tempfile().unwrap(),
                CompactOutput { sse, summary: true },
                cancelled.clone(),
            )?;
            let mut file =
                write_translated_file(prepared.finish(Cursor::new(Vec::new()), sse, &cancelled)?);
            let mut bytes = Vec::new();
            file.read_to_end(&mut bytes).unwrap();
            Ok(if sse {
                let mut framer = crate::api::sse::BoundedSseFramer::default();
                for chunk in bytes.chunks(CHUNK) {
                    assert!(framer.push(chunk).rejection.is_none());
                }
                events(&bytes).pop().unwrap()["response"].take()
            } else {
                serde_json::from_slice(&bytes).unwrap()
            })
        };
        for sse in [false, true] {
            let native = json!({"type":"compaction","encrypted_content":"opaque"});
            assert_eq!(
                translate_summary(json!([{"type":"reasoning"}, native]), sse).unwrap()["output"],
                json!([native])
            );
            assert!(matches!(
                translate_summary(json!([native, native]), sse),
                Err("compaction_item_malformed")
            ));
            let response = translate_summary(json!([
                {"type":"reasoning"},{"type":"message","content":[{"type":"output_text","text":"first"}]},
                {"type":"message","content":"second"}
            ]), sse).unwrap();
            assert_eq!(
                response["output"],
                json!([crate::api::responses_via_chat::responses::compaction_item(
                    "cmp_resp_test",
                    "first\nsecond"
                )])
            );
            assert!(matches!(
                translate_summary(json!([{"type":"reasoning"}]), sse),
                Err("compaction_text_missing")
            ));
        }
        let size = crate::provider::SseFramingLimits::DEFAULT_EVENT_BYTES * 3 / 4;
        assert!(matches!(
            translate_summary(json!([{"type":"message","content":"x".repeat(size)}]), true),
            Err("compaction_text_too_large")
        ));
    }

    #[test]
    fn file_translation_preserves_metadata_and_orders_every_sse_event() {
        let fixtures = [
            json!({"id":"native","future":{"nested":[1,2]},"usage":{"input_tokens":8},"output":[
                {"type":"compaction","encrypted_content":"first","extra":true},
                {"type":"message","content":"untouched"},
                {"type":"compaction","encrypted_content":"second"},
                {"type":"future","payload":{"a":"b"}}
            ]}),
            json!({"id":"legacy\"","output":[
                {"type":"message","content":[{"type":"output_text","text":"a"},{"type":"text","text":"中😀\n"},{"text":"bc"}]},
                {"type":"reasoning","summary":[]},
                {"type":"message","content":"second"},
                {"type":"message","content":[{"type":"refusal","text":"keep"}]},
                {"type":"message","content":""}
            ]}),
            json!({"id":123,"status":null,"error":null,"output":[
                {"type":"message","content":[{"type":123,"text":"accepted by existing semantics"}]}
            ]}),
        ];
        for (index, compact) in fixtures.into_iter().enumerate() {
            // Pretty JSON exercises whitespace removal for the single-line SSE payload.
            let bytes = serde_json::to_vec_pretty(&compact).unwrap();
            let mut expected = compact;
            expected["object"] = json!("response");
            expected["status"] = json!("completed");
            expected["error"] = Value::Null;
            if index == 1 {
                expected["output"][0] = compaction_item("cmp_legacy\"_0", "a中😀\nbc");
                expected["output"][2] = compaction_item("cmp_legacy\"_2", "second");
            } else if index == 2 {
                expected["id"] = json!("resp_compact");
                expected["output"][0] =
                    compaction_item("cmp_compact", "accepted by existing semantics");
            }
            assert_eq!(
                serde_json::from_slice::<Value>(&run(&bytes, false).unwrap()).unwrap(),
                expected
            );
            let frames = events(&run(&bytes, true).unwrap());
            let items = expected["output"].as_array().unwrap();
            assert_eq!(frames.len(), 2 + 2 * items.len());
            let mut created = expected.clone();
            created["status"] = json!("in_progress");
            created["output"] = json!([]);
            assert_eq!(
                frames[0],
                json!({"type":"response.created","response":created})
            );
            for (i, item) in items.iter().enumerate() {
                for (offset, kind) in ["response.output_item.added", "response.output_item.done"]
                    .iter()
                    .enumerate()
                {
                    assert_eq!(
                        frames[1 + 2 * i + offset],
                        json!({"type":kind,"output_index":i,"item":item})
                    );
                }
            }
            assert_eq!(
                frames.last().unwrap(),
                &json!({"type":"response.completed","response":expected})
            );
        }
        let escaped = br#"{"output":[{"type":"message","content":"a\uD83D\uDE00\u4E2D\nb"}]}"#;
        assert_eq!(
            serde_json::from_slice::<Value>(&run(escaped, false).unwrap()).unwrap()["output"],
            json!([compaction_item("cmp_compact", "a😀中\nb")])
        );
    }

    #[test]
    fn rejects_duplicate_keys_and_invalid_json_even_in_unknown_metadata() {
        for bytes in [
            &br#"{"output":[],"output":[]}"#[..],
            &br#"{"output":[],"unknown":{"x":1,"\u0078":2}}"#[..],
            &br#"{"output":[],"unknown":"\uD800"}"#[..],
            &br#"{"output":[],"unknown":01}"#[..],
            &br#"{"output":[],"unknown":[true,]}"#[..],
            &br#"{"output":[]} trailing"#[..],
        ] {
            assert!(run(bytes, false).is_err());
        }
    }

    #[test]
    fn generated_sse_preserves_the_existing_response_identity_contract() {
        for id in ["", "   ", "inside\ncontrol", &"x".repeat(257)] {
            let compact =
                json!({"id":id,"output":[{"type":"compaction","encrypted_content":"opaque"}]});
            let bytes = serde_json::to_vec(&compact).unwrap();
            assert_eq!(run(&bytes, true).unwrap_err(), "upstream_invalid_response");
            assert!(run(&bytes, false).is_ok());
        }
        let id = format!("{}response-id{}", " ".repeat(1024), " ".repeat(1024));
        let bytes = serde_json::to_vec(
            &json!({"id":id,"output":[{"type":"compaction","encrypted_content":"opaque"}]}),
        )
        .unwrap();
        assert!(run(&bytes, true).is_ok());
    }

    #[test]
    fn rejects_unfinished_and_malformed_results() {
        for status in ["failed", "incomplete", "queued", "cancelled", "in_progress"] {
            for response in [
                json!({"status":status,"output":[{"type":"message","content":"partial"}]}),
                json!({"output":[{"type":"compaction","status":status,"encrypted_content":"opaque"}]}),
            ] {
                assert_eq!(
                    run(&serde_json::to_vec(&response).unwrap(), true).unwrap_err(),
                    "provider_not_completed"
                );
            }
        }
        for (compact, expected) in [
            (
                json!({"error":{"code":"bad"},"output":[]}),
                "provider_error",
            ),
            (
                json!({"status":"in_progress","output":[]}),
                "provider_not_completed",
            ),
            (
                json!({"incomplete_details":{},"output":[]}),
                "provider_not_completed",
            ),
            (json!({"output":[]}), "compaction_item_missing"),
            (json!({"output":[null]}), "output_item_malformed"),
            (
                json!({"output":[{"type":"compaction","encrypted_content":""}]}),
                "compaction_item_malformed",
            ),
            (
                json!({"output":[{"type":"message","status":"failed","content":"partial"}]}),
                "provider_not_completed",
            ),
        ] {
            assert_eq!(
                run(&serde_json::to_vec(&compact).unwrap(), false).unwrap_err(),
                expected
            );
        }
    }

    #[test]
    fn legacy_text_crosses_reader_and_base64_boundaries_without_losing_parts() {
        use base64::Engine as _;
        let text = "a".repeat(CHUNK - 7);
        let compact = json!({"id":"boundary","output":[
            {"type":"message","content":[
                {"type":"output_text","text":text},
                {"type":"input_text","text":"😀"},
                {"text":"b\n"},
                {"type":null,"text":"结束"}
            ]},
            {"type":"message","content":"next"}
        ]});
        let response: Value =
            serde_json::from_slice(&run(&serde_json::to_vec(&compact).unwrap(), false).unwrap())
                .unwrap();
        let encoded = response["output"][0]["encrypted_content"]
            .as_str()
            .unwrap()
            .strip_prefix("mtc-compact-v1.")
            .unwrap();
        let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(encoded)
            .unwrap();
        assert_eq!(
            String::from_utf8(decoded).unwrap(),
            format!("{text}😀b\n结束")
        );
        assert_eq!(
            response["output"][1],
            compaction_item("cmp_boundary_1", "next")
        );
    }

    #[test]
    fn verified_usage_preserves_missing_invalid_and_cache_accounting() {
        let fixtures = [
            json!({"output":[{"type":"compaction","encrypted_content":"opaque"}]}),
            json!({"usage":null,"output":[{"type":"compaction","encrypted_content":"opaque"}]}),
            json!({"usage":{"input_tokens":"8","output_tokens":2},"output":[{"type":"compaction","encrypted_content":"opaque"}]}),
            json!({"usage":{"input_tokens":100,"output_tokens":7,"input_tokens_details":{"cached_tokens":40}},"service_tier":"default","output":[{"type":"compaction","encrypted_content":"opaque"}]}),
            json!({"usage":{"prompt_tokens":100,"completion_tokens":7,"prompt_cache_hit_tokens":40,"prompt_cache_miss_tokens":60},"output":[{"type":"compaction","encrypted_content":"opaque"}]}),
            json!({"usage":{"input_tokens":100,"output_tokens":7,"cache_creation":{"ephemeral_5m_input_tokens":2,"ephemeral_1h_input_tokens":3},"cache_read_input_tokens":4},"output":[{"type":"compaction","encrypted_content":"opaque"}]}),
            json!({"usage":{"input_tokens":100,"output_tokens":7,"input_tokens_details":null},"output":[{"type":"compaction","encrypted_content":"opaque"}]}),
            json!({"response":{"usage":{"input_tokens":100,"output_tokens":7},"service_tier":"priority"},"output":[{"type":"compaction","encrypted_content":"opaque"}]}),
        ];
        for compact in fixtures {
            let mut input = tempfile::tempfile().unwrap();
            input
                .write_all(&serde_json::to_vec(&compact).unwrap())
                .unwrap();
            let translated = translate(input, tempfile::tempfile().unwrap(), true).unwrap();
            let expected = crate::api::proxy::response_metadata::usage_from_value_checked(&compact);
            let summary = translated.evidence.summary();
            match expected {
                Ok(usage) => {
                    assert!(!summary.usage_invalid);
                    assert_eq!(summary.usage, usage);
                }
                Err(()) => {
                    assert!(summary.usage_invalid);
                    assert!(summary.usage.is_none());
                }
            }
            let expected_bytes = translated.evidence.expected_body_bytes();
            assert_eq!(
                write_translated_file(translated).metadata().unwrap().len(),
                expected_bytes
            );
        }
    }

    #[test]
    fn native_body_over_64_mib_retains_all_checkpoint_events_without_decoding_strings() {
        let mut input = tempfile::tempfile().unwrap();
        input.write_all(br#"{"usage":{"input_tokens":9},"output":[{"id":"first","type":"compaction","encrypted_content":""#).unwrap();
        let block = [b'x'; CHUNK];
        for _ in 0..1025 {
            input.write_all(&block).unwrap();
        }
        input
            .write_all(br#""},{"id":"second","type":"compaction","encrypted_content":"second"}]}"#)
            .unwrap();
        assert!(input.metadata().unwrap().len() > 64 * 1024 * 1024);
        let translated = translate(input, tempfile::tempfile().unwrap(), true).unwrap();
        assert!(translated.file.metadata().unwrap().len() < 66 * 1024 * 1024);
        let output = write_translated_file(translated);
        // Inspect each event via the same bounded scanner; never collect a 64 MiB line.
        let mut scanner = Scanner::new(output);
        let mut event_names = Vec::new();
        let mut second_count = 0;
        let mut large_count = 0;
        loop {
            if scanner.peek().unwrap().is_none() {
                break;
            }
            scanner.literal(b"event: ").unwrap();
            let mut name = Vec::new();
            loop {
                let byte = scanner.byte().unwrap();
                if byte == b'\n' {
                    break;
                }
                name.push(byte);
            }
            event_names.push(String::from_utf8(name).unwrap());
            scanner.literal(b"data: ").unwrap();
            // Capture event.item as an Item by scanning the enclosing object's fields
            // manually. response bodies use Root capture.
            scanner.expect(b'{').unwrap();
            loop {
                let mut key = Vec::new();
                scanner
                    .string(|bytes| {
                        key.extend_from_slice(bytes);
                        Ok(())
                    })
                    .unwrap();
                scanner.expect(b':').unwrap();
                let capture = if key == b"response" {
                    Capture::Root
                } else if key == b"item" {
                    Capture::Item
                } else {
                    Capture::Skip
                };
                let node = scanner.value(capture, 0).unwrap();
                let end = scanner.position;
                let mut nodes = Vec::new();
                if key == b"item" {
                    nodes.push(node);
                } else if let Some(Node {
                    kind: Kind::Array(items),
                    ..
                }) = node.get("output")
                {
                    let mut at = items.head;
                    while let Some(item) = scanner.disk_node(&mut at).unwrap() {
                        nodes.push(item);
                    }
                }
                for item in nodes {
                    let encrypted = item.get("encrypted_content").unwrap();
                    if encrypted.span.end - encrypted.span.start == 1025 * CHUNK as u64 + 2 {
                        large_count += 1;
                    } else {
                        assert!(scanner.equals(encrypted, "second").unwrap());
                        second_count += 1;
                    }
                }
                scanner.seek(end).unwrap();
                match scanner.byte().unwrap() {
                    b'}' => break,
                    b',' => {}
                    byte => panic!("unexpected event delimiter {byte}"),
                }
            }
            scanner.literal(b"\n\n").unwrap();
        }
        assert_eq!(
            event_names,
            [
                "response.created",
                "response.output_item.added",
                "response.output_item.done",
                "response.output_item.added",
                "response.output_item.done",
                "response.completed"
            ]
        );
        assert_eq!(large_count, 3);
        assert_eq!(second_count, 3);
    }
}
