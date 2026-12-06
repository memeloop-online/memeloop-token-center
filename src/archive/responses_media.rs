//! Bounded archival-copy filter. Never feed its output to delivery or billing.
//! The caller must discard/fence the entire archival copy after any error.
const MAX_DEPTH: usize = 64;
const MAX_TOKEN: usize = 128;

#[derive(Debug, PartialEq)]
pub(crate) enum FilterError {
    Malformed,
    MetadataBudget,
    UnconfirmedResult,
}

#[derive(Default)]
struct Object {
    key: Vec<u8>,
    kind: Vec<u8>,
    key_next: bool,
}

/// Incremental JSON/SSE lexical filter. Output fragments borrow no input storage.
/// Metadata is limited to MAX_DEPTH * (2 * MAX_TOKEN); payload strings are never
/// buffered, decoded, or collected into an event.
#[derive(Default)]
pub(crate) struct ResponsesMediaFilter {
    objects: Vec<Option<Object>>,
    string: bool,
    escape: bool,
    key_string: bool,
    kind_string: bool,
    skip: bool,
    failed: bool,
}

impl ResponsesMediaFilter {
    pub(crate) fn push(
        &mut self,
        input: &[u8],
        mut emit: impl FnMut(&[u8]),
    ) -> Result<(), FilterError> {
        if self.failed {
            return Err(FilterError::Malformed);
        }
        for &byte in input {
            if let Err(error) = self.byte(byte, &mut emit) {
                self.failed = true;
                return Err(error);
            }
        }
        Ok(())
    }

    fn byte(&mut self, b: u8, emit: &mut impl FnMut(&[u8])) -> Result<(), FilterError> {
        if self.string {
            if self.escape {
                // Keys/type values with escapes cannot establish a trusted type.
                if self.key_string || self.kind_string {
                    return Err(FilterError::Malformed);
                }
                self.escape = false;
            } else if b == b'\\' {
                self.escape = true;
            } else if b == b'"' {
                self.string = false;
                if self.key_string {
                    self.objects
                        .last_mut()
                        .and_then(Option::as_mut)
                        .unwrap()
                        .key_next = false;
                }
                emit(&[b]);
                return Ok(());
            } else if b < 0x20 {
                return Err(FilterError::Malformed);
            }
            if self.key_string || self.kind_string {
                let object = self.objects.last_mut().and_then(Option::as_mut).unwrap();
                let token = if self.key_string {
                    &mut object.key
                } else {
                    &mut object.kind
                };
                if token.len() == MAX_TOKEN {
                    return Err(FilterError::MetadataBudget);
                }
                token.push(b);
            }
            if !self.skip {
                emit(&[b]);
            }
            return Ok(());
        }
        match b {
            b'{' | b'[' => {
                if self.objects.len() == MAX_DEPTH {
                    return Err(FilterError::MetadataBudget);
                }
                self.objects.push(if b == b'{' {
                    Some(Object {
                        key_next: true,
                        ..Object::default()
                    })
                } else {
                    None
                });
            }
            b'}' | b']' => {
                let object = self.objects.pop().ok_or(FilterError::Malformed)?;
                if object.is_some() != (b == b'}') {
                    return Err(FilterError::Malformed);
                }
            }
            b',' => {
                if let Some(Some(object)) = self.objects.last_mut() {
                    object.key_next = true;
                }
            }
            b'"' if !self.objects.is_empty() => {
                self.string = true;
                self.escape = false;
                self.key_string = false;
                self.kind_string = false;
                self.skip = false;
                if let Some(Some(object)) = self.objects.last_mut() {
                    self.key_string = object.key_next;
                    if self.key_string {
                        object.key.clear();
                    } else {
                        self.kind_string = object.key == b"type";
                        if self.kind_string {
                            object.kind.clear();
                        }
                        self.skip = object.key == b"partial_image_b64"
                            || (object.key == b"result" && object.kind == b"image_generation_call")
                            || (object.key == b"image_url" && object.kind == b"input_image");
                        if object.key == b"result" && object.kind.is_empty() {
                            return Err(FilterError::UnconfirmedResult);
                        }
                    }
                }
            }
            _ => {}
        }
        emit(&[b]);
        Ok(())
    }

    pub(crate) fn finish(&mut self) -> Result<(), FilterError> {
        if self.failed || self.string || !self.objects.is_empty() {
            self.failed = true;
            Err(FilterError::Malformed)
        } else {
            Ok(())
        }
    }
}

#[cfg(test)]
#[path = "responses_media_tests.rs"]
mod tests;
