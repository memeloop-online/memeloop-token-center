use super::*;
use std::io;

type Result<T> = io::Result<T>;
fn invalid() -> io::Error {
    io::Error::other("invalid semantic atom")
}
struct Scanner<R> {
    input: R,
    capture: Option<Window>,
    preview_budget: usize,
    output: Option<tokio::sync::mpsc::Sender<std::io::Result<ContentPiece>>>,
}
struct Window {
    offset: u64,
    count: u64,
    bytes: Vec<u8>,
    output: Option<tokio::sync::mpsc::Sender<std::io::Result<ContentPiece>>>,
    emitted: u64,
    limit: usize,
}
impl Window {
    fn push(&mut self, byte: u8) -> Result<()> {
        if self.count >= self.offset && (self.output.is_some() || self.bytes.len() < self.limit + 4)
        {
            self.bytes.push(byte);
        }
        self.count += 1;
        if self.output.is_some() && self.bytes.len() >= CHUNK {
            let mut end = CHUNK;
            while std::str::from_utf8(&self.bytes[..end]).is_err() {
                if CHUNK - end >= 3 {
                    return Err(invalid());
                }
                end -= 1;
            }
            let text = std::str::from_utf8(&self.bytes[..end])
                .map_err(|_| invalid())?
                .to_owned();
            self.output
                .as_ref()
                .ok_or_else(invalid)?
                .blocking_send(Ok(ContentPiece {
                    text,
                    offset: self.offset + self.emitted,
                    complete: false,
                }))
                .map_err(|_| invalid())?;
            self.emitted += end as u64;
            self.bytes.drain(..end);
        }
        Ok(())
    }
    fn finish(mut self) -> Result<(String, bool)> {
        if self.offset > self.count {
            return Err(invalid());
        }
        if self.output.is_some() {
            let text = String::from_utf8(self.bytes).map_err(|_| invalid())?;
            return Ok((text, true));
        }
        let mut end = self.bytes.len().min(self.limit);
        while std::str::from_utf8(&self.bytes[..end]).is_err() {
            if end == 0 || self.limit.saturating_sub(end) > 3 {
                return Err(invalid());
            }
            end -= 1;
        }
        self.bytes.truncate(end);
        let complete = self.offset + end as u64 == self.count;
        Ok((
            String::from_utf8(self.bytes).map_err(|_| invalid())?,
            complete,
        ))
    }
}
impl<R: BufRead> Scanner<R> {
    fn peek(&mut self) -> Result<Option<u8>> {
        Ok(self.input.fill_buf()?.first().copied())
    }
    fn byte(&mut self) -> Result<u8> {
        let byte = self.peek()?.ok_or_else(invalid)?;
        self.input.consume(1);
        if let Some(window) = &mut self.capture {
            window.push(byte)?;
        }
        Ok(byte)
    }
    fn ws(&mut self) -> Result<()> {
        while self
            .peek()?
            .is_some_and(|b| matches!(b, b' ' | b'\n' | b'\r' | b'\t'))
        {
            self.byte()?;
        }
        Ok(())
    }
    fn expect(&mut self, byte: u8) -> Result<()> {
        self.ws()?;
        if self.byte()? != byte {
            return Err(invalid());
        }
        Ok(())
    }
    // Decodes only one Unicode scalar/escape at a time. Large strings never
    // enter serde's owned String visitor or a whole-value scratch buffer.
    fn string(&mut self, decoded: bool, mut emit: impl FnMut(&[u8]) -> Result<()>) -> Result<()> {
        self.expect(b'"')?;
        loop {
            let byte = self.byte()?;
            match byte {
                b'"' => return Ok(()),
                0..=31 => return Err(invalid()),
                b'\\' => {
                    let mut escape = vec![b'"', b'\\', self.byte()?];
                    if escape[2] == b'u' {
                        for _ in 0..4 {
                            escape.push(self.byte()?);
                        }
                        let unit = u16::from_str_radix(
                            std::str::from_utf8(&escape[3..]).map_err(|_| invalid())?,
                            16,
                        )
                        .map_err(|_| invalid())?;
                        if (0xD800..=0xDBFF).contains(&unit) {
                            for _ in 0..6 {
                                escape.push(self.byte()?);
                            }
                        }
                    }
                    escape.push(b'"');
                    let value: String = serde_json::from_slice(&escape).map_err(|_| invalid())?;
                    if decoded {
                        emit(value.as_bytes())?;
                    }
                }
                byte if byte < 128 => {
                    if decoded {
                        emit(&[byte])?;
                    }
                }
                byte => {
                    let length = match byte {
                        0xc2..=0xdf => 2,
                        0xe0..=0xef => 3,
                        0xf0..=0xf4 => 4,
                        _ => return Err(invalid()),
                    };
                    let mut scalar = [0; 4];
                    scalar[0] = byte;
                    for item in scalar.iter_mut().take(length).skip(1) {
                        *item = self.byte()?;
                    }
                    std::str::from_utf8(&scalar[..length]).map_err(|_| invalid())?;
                    if decoded {
                        emit(&scalar[..length])?;
                    }
                }
            }
        }
    }
    fn small_string(&mut self) -> Result<String> {
        let mut bytes = Vec::new();
        self.string(true, |part| {
            if bytes.len() + part.len() > 16384 {
                return Ok(());
            }
            bytes.extend_from_slice(part);
            Ok(())
        })?;
        String::from_utf8(bytes).map_err(|_| invalid())
    }
    fn value(&mut self, _depth: usize) -> Result<()> {
        // Explicit parser states keep nested tool JSON off the Rust call stack.
        // Stack memory follows nesting depth, never the size of field text.
        enum State {
            Value,
            ObjectKey(bool),
            ObjectAfter,
            ArrayValue(bool),
            ArrayAfter,
        }
        let mut stack = vec![State::Value];
        while let Some(state) = stack.pop() {
            self.ws()?;
            match state {
                State::Value => match self.peek()?.ok_or_else(invalid)? {
                    b'"' => self.string(false, |_| Ok(()))?,
                    b'{' => {
                        self.byte()?;
                        stack.push(State::ObjectKey(true));
                    }
                    b'[' => {
                        self.byte()?;
                        stack.push(State::ArrayValue(true));
                    }
                    b't' => {
                        for b in b"true" {
                            if self.byte()? != *b {
                                return Err(invalid());
                            }
                        }
                    }
                    b'f' => {
                        for b in b"false" {
                            if self.byte()? != *b {
                                return Err(invalid());
                            }
                        }
                    }
                    b'n' => {
                        for b in b"null" {
                            if self.byte()? != *b {
                                return Err(invalid());
                            }
                        }
                    }
                    _ => self.number()?,
                },
                State::ObjectKey(empty) => {
                    if empty && self.peek()? == Some(b'}') {
                        self.byte()?;
                        continue;
                    }
                    self.string(false, |_| Ok(()))?;
                    self.expect(b':')?;
                    stack.push(State::ObjectAfter);
                    stack.push(State::Value);
                }
                State::ObjectAfter => match self.byte()? {
                    b'}' => (),
                    b',' => stack.push(State::ObjectKey(false)),
                    _ => return Err(invalid()),
                },
                State::ArrayValue(empty) => {
                    if empty && self.peek()? == Some(b']') {
                        self.byte()?;
                        continue;
                    }
                    stack.push(State::ArrayAfter);
                    stack.push(State::Value);
                }
                State::ArrayAfter => match self.byte()? {
                    b']' => (),
                    b',' => stack.push(State::ArrayValue(false)),
                    _ => return Err(invalid()),
                },
            }
        }
        Ok(())
    }
    fn digits(&mut self) -> Result<usize> {
        let mut count = 0;
        while self.peek()?.is_some_and(|b| b.is_ascii_digit()) {
            self.byte()?;
            count += 1;
        }
        Ok(count)
    }
    fn number(&mut self) -> Result<()> {
        if self.peek()? == Some(b'-') {
            self.byte()?;
        }
        match self.peek()? {
            Some(b'0') => {
                self.byte()?;
            }
            Some(b'1'..=b'9') => {
                self.digits()?;
            }
            _ => return Err(invalid()),
        }
        if self.peek()? == Some(b'.') {
            self.byte()?;
            if self.digits()? == 0 {
                return Err(invalid());
            }
        }
        if matches!(self.peek()?, Some(b'e' | b'E')) {
            self.byte()?;
            if matches!(self.peek()?, Some(b'+' | b'-')) {
                self.byte()?;
            }
            if self.digits()? == 0 {
                return Err(invalid());
            }
        }
        Ok(())
    }
    fn small_value(&mut self) -> Result<(serde_json::Value, bool)> {
        self.ws()?;
        if self.peek()? == Some(b'"') {
            let mut bytes = Vec::new();
            let mut deferred = false;
            self.string(true, |part| {
                if !deferred && bytes.len() + part.len() <= 16384 {
                    bytes.extend_from_slice(part);
                } else {
                    deferred = true;
                }
                Ok(())
            })?;
            return Ok((
                serde_json::Value::String(String::from_utf8(bytes).map_err(|_| invalid())?),
                deferred,
            ));
        }
        self.capture = Some(Window {
            offset: 0,
            count: 0,
            bytes: Vec::new(),
            output: None,
            emitted: 0,
            limit: CHUNK,
        });
        self.value(0)?;
        let window = self.capture.take().ok_or_else(invalid)?;
        if window.count > 16384 {
            return Err(invalid());
        }
        Ok((
            serde_json::from_slice(&window.bytes).map_err(|_| invalid())?,
            false,
        ))
    }
    fn part(
        &mut self,
        ordinal: usize,
        selection: &Selection,
        selection_result: &mut SelectedContent,
    ) -> Result<()> {
        self.expect(b'{')?;
        let selected = match selection {
            Selection::Parts { start } => ordinal >= *start && ordinal - *start < PAGE,
            Selection::Media { part } | Selection::Content { part, .. } => ordinal == *part,
        };
        let mut part = Part {
            part_index: ordinal,
            ordinal,
            ..Default::default()
        };

        self.ws()?;
        if self.peek()? == Some(b'}') {
            return Err(invalid());
        }
        loop {
            let name = self.small_string()?;

            self.expect(b':')?;
            self.ws()?;
            let text_field = matches!(
                name.as_str(),
                "text"
                    | "arguments_text"
                    | "kind"
                    | "tool_name"
                    | "call_id"
                    | "tool_call_id"
                    | "completeness"
                    | "media_type"
                    | "reasoning_source"
                    | "arguments_encoding"
                    | "result_status"
            );
            let primary = matches!(
                name.as_str(),
                "text" | "arguments_text" | "arguments" | "result_content"
            );
            let targeted = matches!(selection,Selection::Content{part,field,..} if *part == ordinal && field == &name);
            let field = primary || (text_field && targeted);
            if field {
                let format = if text_field { "text" } else { "json" };
                if selected {
                    part.fields.push(Field {
                        name: name.clone(),
                        format: format.into(),
                        preview: None,
                    });
                }
                if let Selection::Content {
                    part: target,
                    field,
                    offset,
                } = selection
                    && *target == ordinal
                    && *field == name
                {
                    if selection_result.format.is_some() {
                        return Err(invalid());
                    }
                    let mut window = Window {
                        offset: *offset,
                        count: 0,
                        bytes: Vec::with_capacity(CHUNK + 4),
                        output: self.output.take(),
                        emitted: 0,
                        limit: CHUNK,
                    };
                    if text_field {
                        self.string(true, |bytes| {
                            for byte in bytes {
                                window.push(*byte)?;
                            }
                            Ok(())
                        })?;
                    } else {
                        self.capture = Some(window);
                        self.value(0)?;
                        window = self.capture.take().ok_or_else(invalid)?;
                    }
                    selection_result.stream_end = Some(window.offset + window.emitted);
                    let (text, complete) = window.finish()?;
                    selection_result.text = text;
                    selection_result.complete = complete;
                    selection_result.format = Some(format.into());
                } else if matches!(selection, Selection::Parts { .. })
                    && selected
                    && self.preview_budget > 0
                {
                    let mut window = Window {
                        offset: 0,
                        count: 0,
                        bytes: Vec::new(),
                        output: None,
                        emitted: 0,
                        limit: self.preview_budget,
                    };
                    if text_field {
                        self.string(true, |bytes| {
                            for byte in bytes {
                                window.push(*byte)?;
                            }
                            Ok(())
                        })?;
                    } else {
                        self.capture = Some(window);
                        self.value(0)?;
                        window = self.capture.take().ok_or_else(invalid)?;
                    }
                    let (text, complete) = window.finish()?;
                    self.preview_budget -= text.len();
                    if !text.is_empty() || complete {
                        part.fields.last_mut().ok_or_else(invalid)?.preview =
                            Some(Preview { text, complete });
                    }
                } else {
                    self.value(0)?;
                }
            } else if selected
                && matches!(
                    name.as_str(),
                    "reasoning_source"
                        | "arguments_encoding"
                        | "result_status"
                        | "part_index"
                        | "kind"
                        | "tool_name"
                        | "call_id"
                        | "tool_call_id"
                        | "completeness"
                        | "media_type"
                        | "byte_length"
                        | "object_locator"
                        | "content_blake3"
                )
            {
                let (value, deferred) = self.small_value()?;
                if deferred && !matches!(name.as_str(), "object_locator" | "content_blake3") {
                    part.metadata_deferred = true;
                    part.fields.push(Field {
                        name: name.clone(),
                        format: "text".into(),
                        preview: None,
                    });
                }
                match name.as_str() {
                    "part_index" => {
                        part.part_index = usize::try_from(value.as_u64().ok_or_else(invalid)?)
                            .map_err(|_| invalid())?;
                    }
                    "kind" => part.kind = value.as_str().ok_or_else(invalid)?.into(),
                    "tool_name" => part.tool_name = value.as_str().map(str::to_owned),
                    "call_id" | "tool_call_id" => part.call_id = value.as_str().map(str::to_owned),
                    "completeness" => part.completeness = value.as_str().map(str::to_owned),
                    "media_type" => part.media_type = value.as_str().map(str::to_owned),
                    "byte_length" => part.byte_length = value.as_u64(),
                    "object_locator" => part.locator = value.as_str().map(str::to_owned),
                    "content_blake3" => part.digest = value.as_str().map(str::to_owned),
                    _ => (),
                }
            } else {
                self.value(0)?;
            }
            self.ws()?;
            match self.byte()? {
                b'}' => break,
                b',' => {
                    self.ws()?;
                }
                _ => return Err(invalid()),
            }
        }
        if selected {
            if part.kind.is_empty() && !matches!(selection, Selection::Content { .. }) {
                return Err(invalid());
            }
            selection_result.parts.push(part);
        }
        if let Selection::Parts { start } = selection
            && ordinal >= start.saturating_add(PAGE)
        {
            selection_result.more = true;
        }
        Ok(())
    }
}
pub(super) fn scan<R: BufRead>(input: R, selection: Selection) -> Result<SelectedContent> {
    scan_with_output(input, selection, None)
}
pub(super) fn scan_with_output<R: BufRead>(
    input: R,
    selection: Selection,
    output: Option<tokio::sync::mpsc::Sender<std::io::Result<ContentPiece>>>,
) -> Result<SelectedContent> {
    let mut scanner = Scanner {
        input,
        capture: None,
        preview_budget: CHUNK,
        output,
    };
    let mut selection_result = SelectedContent {
        role: None,
        parts: Vec::new(),
        more: false,
        text: String::new(),
        complete: false,
        format: None,
        stream_end: None,
    };
    scanner.expect(b'{')?;
    let mut seen = std::collections::HashSet::new();
    loop {
        let key = scanner.small_string()?;
        if matches!(key.as_str(), "role" | "parts") && !seen.insert(key.clone()) {
            return Err(invalid());
        }
        scanner.expect(b':')?;
        match key.as_str() {
            "role" => selection_result.role = Some(scanner.small_string()?),
            "parts" => {
                scanner.expect(b'[')?;
                scanner.ws()?;
                if scanner.peek()? == Some(b']') {
                    scanner.byte()?;
                } else {
                    let mut ordinal = 0;
                    loop {
                        scanner.part(ordinal, &selection, &mut selection_result)?;
                        ordinal += 1;
                        scanner.ws()?;
                        match scanner.byte()? {
                            b']' => break,
                            b',' => (),
                            _ => return Err(invalid()),
                        }
                    }
                }
            }
            _ => scanner.value(0)?,
        }
        scanner.ws()?;
        match scanner.byte()? {
            b'}' => break,
            b',' => (),
            _ => return Err(invalid()),
        }
    }
    scanner.ws()?;
    if scanner.peek()?.is_some() || !seen.contains("parts") || selection_result.role.is_none() {
        return Err(invalid());
    }
    if matches!(selection, Selection::Content { .. }) && selection_result.format.is_none() {
        return Err(invalid());
    }
    Ok(selection_result)
}
