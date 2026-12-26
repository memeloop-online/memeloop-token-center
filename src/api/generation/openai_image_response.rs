use std::{fmt, ops::Range};

use bytes::Bytes;
use serde::{
    Deserializer, Serialize,
    de::{MapAccess, SeqAccess, Visitor},
};
use serde_json::value::RawValue;

use crate::model::ProviderGenerationAsset;

use super::super::MAX_IMAGE_RESPONSE;
use super::{
    image_payload::{ImageParseError, borrowed_image_range},
    responses_tool_image::{SanitizedImageUsage, parse_image_usage},
    synchronous_image::is_valid_bounded_base64,
};

const MAX_REVISED_PROMPT_BYTES: usize = 32_000;
const MAX_REVISED_PROMPT_JSON_BYTES: usize = MAX_REVISED_PROMPT_BYTES * 6 + 2;
const MAX_PROVIDER_URL_JSON_BYTES: usize = 16 * 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum OpenAiImageBuildError {
    TooLarge,
    InvalidAssets,
    Internal,
}

#[derive(Debug)]
pub(super) enum OpenAiImageItem {
    Base64 {
        range: Range<usize>,
        revised_prompt: Option<String>,
    },
    Url {
        url: String,
        revised_prompt: Option<String>,
    },
}

#[derive(Debug)]
pub(super) struct ParsedOpenAiImageResponse {
    created: Option<i64>,
    pub(super) items: Vec<OpenAiImageItem>,
    usage: Option<SanitizedImageUsage>,
}

impl ParsedOpenAiImageResponse {
    pub(super) fn url_assets(&self) -> impl Iterator<Item = (usize, &str)> {
        self.items
            .iter()
            .enumerate()
            .filter_map(|(index, item)| match item {
                OpenAiImageItem::Url { url, .. } => Some((index, url.as_str())),
                OpenAiImageItem::Base64 { .. } => None,
            })
    }
}

#[derive(Clone, Copy, Debug)]
struct PayloadError;

impl fmt::Display for PayloadError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("invalid OpenAI image response")
    }
}

impl std::error::Error for PayloadError {}

pub(super) fn parse_openai_image_response(
    bytes: &Bytes,
    expected_count: i64,
) -> Result<ParsedOpenAiImageResponse, ImageParseError> {
    let root: &RawValue =
        serde_json::from_slice(bytes).map_err(|_| ImageParseError::InvalidJson)?;
    if !root.get().starts_with('{') {
        return Err(ImageParseError::InvalidPayload);
    }
    let mut deserializer = serde_json::Deserializer::from_str(root.get());
    let fields = deserializer
        .deserialize_map(RootVisitor)
        .map_err(|_| ImageParseError::InvalidPayload)?;
    let expected_count = usize::try_from(expected_count)
        .ok()
        .filter(|count| (1..=10).contains(count))
        .ok_or(ImageParseError::InvalidPayload)?;
    let data = fields.data.ok_or(ImageParseError::InvalidPayload)?;
    let mut data_deserializer = serde_json::Deserializer::from_str(data.get());
    let raw_items = data_deserializer
        .deserialize_seq(DataVisitor)
        .map_err(|_| ImageParseError::InvalidPayload)?;
    if raw_items.len() != expected_count {
        return Err(ImageParseError::InvalidPayload);
    }

    let mut items = Vec::with_capacity(raw_items.len());
    for raw in raw_items {
        let mut item_deserializer = serde_json::Deserializer::from_str(raw.get());
        let item = item_deserializer
            .deserialize_map(ItemVisitor)
            .map_err(|_| ImageParseError::InvalidPayload)?;
        items.push(item.into_item(bytes)?);
    }
    Ok(ParsedOpenAiImageResponse {
        created: fields.created,
        items,
        usage: fields.usage,
    })
}

struct RootFields<'input> {
    created: Option<i64>,
    data: Option<&'input RawValue>,
    usage: Option<SanitizedImageUsage>,
}

struct RootVisitor;

impl<'input> Visitor<'input> for RootVisitor {
    type Value = RootFields<'input>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("an OpenAI image response object")
    }

    fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'input>,
    {
        let mut created = None;
        let mut data = None;
        let mut usage = None;
        while let Some(key) = map.next_key::<&'input str>()? {
            let value = map.next_value::<&'input RawValue>()?;
            match key {
                "created" => {
                    created = serde_json::from_str::<i64>(value.get())
                        .ok()
                        .filter(|created| *created >= 0);
                }
                "data" if data.replace(value).is_some() => {
                    return Err(serde::de::Error::custom(PayloadError));
                }
                "usage" => usage = parse_image_usage(value),
                _ => {}
            }
        }
        Ok(RootFields {
            created,
            data,
            usage,
        })
    }
}

struct DataVisitor;

impl<'input> Visitor<'input> for DataVisitor {
    type Value = Vec<&'input RawValue>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("an OpenAI image data array")
    }

    fn visit_seq<A>(self, mut sequence: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'input>,
    {
        let mut items = Vec::with_capacity(sequence.size_hint().unwrap_or(1).min(10));
        while let Some(item) = sequence.next_element::<&'input RawValue>()? {
            if items.len() == 10 {
                return Err(serde::de::Error::custom(PayloadError));
            }
            items.push(item);
        }
        Ok(items)
    }
}

struct RawItem<'input> {
    url: Option<&'input RawValue>,
    b64: Option<&'input RawValue>,
    revised_prompt: Option<String>,
}

impl RawItem<'_> {
    fn into_item(self, bytes: &Bytes) -> Result<OpenAiImageItem, ImageParseError> {
        let b64 = match self.b64 {
            Some(encoded)
                if serde_json::from_str::<&str>(encoded.get()).is_ok_and(str::is_empty) =>
            {
                None
            }
            value => value,
        };
        match (self.url, b64) {
            (Some(url), None) => {
                if url.get().len() > MAX_PROVIDER_URL_JSON_BYTES {
                    return Err(ImageParseError::InvalidPayload);
                }
                let url = serde_json::from_str::<String>(url.get())
                    .ok()
                    .filter(|url| !url.trim().is_empty())
                    .ok_or(ImageParseError::InvalidPayload)?;
                Ok(OpenAiImageItem::Url {
                    url,
                    revised_prompt: self.revised_prompt,
                })
            }
            (None, Some(encoded)) => {
                // `&str` deserialization succeeds only for an unescaped JSON string.
                // Base64 has no reason to contain escapes, so rejecting them prevents
                // an otherwise unavoidable second allocation for the largest field.
                let encoded = serde_json::from_str::<&str>(encoded.get())
                    .ok()
                    .filter(|encoded| is_valid_bounded_base64(encoded, MAX_IMAGE_RESPONSE))
                    .ok_or(ImageParseError::InvalidPayload)?;
                Ok(OpenAiImageItem::Base64 {
                    range: borrowed_image_range(bytes, encoded)?,
                    revised_prompt: self.revised_prompt,
                })
            }
            _ => Err(ImageParseError::InvalidPayload),
        }
    }
}

struct ItemVisitor;

impl<'input> Visitor<'input> for ItemVisitor {
    type Value = RawItem<'input>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("an OpenAI image result object")
    }

    fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'input>,
    {
        let mut url = None;
        let mut b64 = None;
        let mut url_seen = false;
        let mut b64_seen = false;
        let mut revised_prompt = None;
        while let Some(key) = map.next_key::<&'input str>()? {
            let value = map.next_value::<&'input RawValue>()?;
            match key {
                "url" => {
                    if std::mem::replace(&mut url_seen, true) {
                        return Err(serde::de::Error::custom(PayloadError));
                    }
                    if value.get() != "null" {
                        url = Some(value);
                    }
                }
                "b64_json" => {
                    if std::mem::replace(&mut b64_seen, true) {
                        return Err(serde::de::Error::custom(PayloadError));
                    }
                    if value.get() != "null" {
                        b64 = Some(value);
                    }
                }
                "revised_prompt" => {
                    revised_prompt = (value.get().len() <= MAX_REVISED_PROMPT_JSON_BYTES)
                        .then(|| serde_json::from_str::<String>(value.get()).ok())
                        .flatten()
                        .filter(|prompt| {
                            prompt.len() <= MAX_REVISED_PROMPT_BYTES && !prompt.contains('\0')
                        });
                }
                _ => {}
            }
        }
        Ok(RawItem {
            url,
            b64,
            revised_prompt,
        })
    }
}

#[derive(Serialize)]
struct SanitizedUrlItem<'asset> {
    url: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    revised_prompt: Option<&'asset str>,
}

fn push_segment(
    segments: &mut Vec<Bytes>,
    total: &mut usize,
    segment: Bytes,
    limit: usize,
) -> Result<(), OpenAiImageBuildError> {
    *total = total
        .checked_add(segment.len())
        .filter(|length| *length <= limit)
        .ok_or(OpenAiImageBuildError::TooLarge)?;
    segments.push(segment);
    Ok(())
}

pub(super) fn build_provider_referenced_openai_image_segments(
    bytes: Bytes,
    parsed: ParsedOpenAiImageResponse,
    request_id: uuid::Uuid,
    assets: &[ProviderGenerationAsset],
    default_created: i64,
) -> Result<(Vec<Bytes>, usize), OpenAiImageBuildError> {
    build_openai_image_segments_with_limit(
        bytes,
        parsed,
        request_id,
        assets,
        default_created,
        MAX_IMAGE_RESPONSE,
    )
}

fn build_openai_image_segments_with_limit(
    bytes: Bytes,
    parsed: ParsedOpenAiImageResponse,
    request_id: uuid::Uuid,
    assets: &[ProviderGenerationAsset],
    default_created: i64,
    limit: usize,
) -> Result<(Vec<Bytes>, usize), OpenAiImageBuildError> {
    // With equal counts, finding each distinct URL position below also rules
    // out duplicate, missing, and unrelated asset indexes.
    if parsed.url_assets().count() != assets.len() {
        return Err(OpenAiImageBuildError::InvalidAssets);
    }
    let mut segments = Vec::with_capacity(parsed.items.len().saturating_mul(3).saturating_add(2));
    let mut total = 0;
    push_segment(
        &mut segments,
        &mut total,
        Bytes::from(format!(
            "{{\"created\":{},\"data\":[",
            parsed.created.unwrap_or(default_created)
        )),
        limit,
    )?;
    for (index, item) in parsed.items.into_iter().enumerate() {
        if index != 0 {
            push_segment(&mut segments, &mut total, Bytes::from_static(b","), limit)?;
        }
        match item {
            OpenAiImageItem::Base64 {
                range,
                revised_prompt,
            } => {
                push_segment(
                    &mut segments,
                    &mut total,
                    Bytes::from_static(b"{\"b64_json\":\""),
                    limit,
                )?;
                push_segment(&mut segments, &mut total, bytes.slice(range), limit)?;
                let mut suffix =
                    Vec::with_capacity(revised_prompt.as_ref().map_or(2, |value| value.len() + 24));
                suffix.push(b'"');
                if let Some(prompt) = revised_prompt {
                    suffix.extend_from_slice(b",\"revised_prompt\":");
                    serde_json::to_writer(&mut suffix, &prompt)
                        .map_err(|_| OpenAiImageBuildError::Internal)?;
                }
                suffix.push(b'}');
                push_segment(&mut segments, &mut total, Bytes::from(suffix), limit)?;
            }
            OpenAiImageItem::Url { revised_prompt, .. } => {
                let asset = assets
                    .iter()
                    .find(|asset| usize::try_from(asset.index).ok() == Some(index))
                    .ok_or(OpenAiImageBuildError::InvalidAssets)?;
                let rendered = serde_json::to_vec(&SanitizedUrlItem {
                    url: format!("/self/v1/requests/{request_id}/assets/{}", asset.asset_id),
                    revised_prompt: revised_prompt.as_deref(),
                })
                .map_err(|_| OpenAiImageBuildError::Internal)?;
                push_segment(&mut segments, &mut total, Bytes::from(rendered), limit)?;
            }
        }
    }
    let mut suffix = Vec::with_capacity(256);
    suffix.push(b']');
    if let Some(usage) = parsed.usage {
        suffix.extend_from_slice(b",\"usage\":");
        serde_json::to_writer(&mut suffix, &usage).map_err(|_| OpenAiImageBuildError::Internal)?;
    }
    suffix.push(b'}');
    push_segment(&mut segments, &mut total, Bytes::from(suffix), limit)?;
    Ok((segments, total))
}

#[cfg(test)]
mod tests {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use serde_json::{Value, json};

    use super::*;

    fn body(value: Value) -> Bytes {
        Bytes::from(serde_json::to_vec(&value).expect("test JSON serializes"))
    }

    fn render(bytes: Bytes) -> Vec<u8> {
        let parsed = parse_openai_image_response(&bytes, 1).expect("payload parses");
        let (segments, len) = build_provider_referenced_openai_image_segments(
            bytes,
            parsed,
            uuid::Uuid::nil(),
            &[],
            99,
        )
        .expect("segments build");
        let rendered = segments.concat();
        assert_eq!(rendered.len(), len);
        rendered
    }

    #[test]
    fn borrows_ten_base64_items_without_copying_their_contents() {
        let values = (0..10)
            .map(|index| json!({"b64_json": STANDARD.encode(format!("image-{index}"))}))
            .collect::<Vec<_>>();
        let bytes = body(json!({"data": values}));
        let parsed = parse_openai_image_response(&bytes, 10).expect("ten items parse");
        let expected_pointers = parsed
            .items
            .iter()
            .map(|item| {
                let OpenAiImageItem::Base64 { range, .. } = item else {
                    panic!("expected base64")
                };
                bytes[range.start..].as_ptr()
            })
            .collect::<Vec<_>>();
        let (segments, _) = build_provider_referenced_openai_image_segments(
            bytes,
            parsed,
            uuid::Uuid::nil(),
            &[],
            99,
        )
        .expect("segments build");
        for pointer in expected_pointers {
            assert!(segments.iter().any(|segment| segment.as_ptr() == pointer));
        }
        let rendered = segments.concat();
        assert_eq!(
            serde_json::from_slice::<Value>(&rendered).unwrap()["data"]
                .as_array()
                .unwrap()
                .len(),
            10
        );
    }

    #[test]
    fn mixed_results_keep_the_original_index_and_only_expose_the_private_reference() {
        let bytes = body(json!({"data": [
            {"b64_json": "b25l"},
            {"url": "https://provider.invalid/signed-image?expires=4102444800",
             "revised_prompt": "quoted \"prompt\"", "provider_trace": "SECRET"},
            {"b64_json": "dHdv"}
        ]}));
        let parsed = parse_openai_image_response(&bytes, 3).expect("payload parses");
        let request_id = uuid::Uuid::now_v7();
        let (index, url) = parsed.url_assets().next().unwrap();
        assert_eq!(index, 1);
        let asset =
            crate::generation::provider_generation_asset(request_id, index, url, None, None)
                .unwrap();
        let (segments, _) = build_provider_referenced_openai_image_segments(
            bytes,
            parsed,
            request_id,
            std::slice::from_ref(&asset),
            99,
        )
        .expect("provider-referenced response builds");
        let rendered = segments.concat();
        assert_eq!(
            serde_json::from_slice::<Value>(&rendered).unwrap(),
            json!({"created": 99, "data": [
                {"b64_json": "b25l"},
                {"url": format!("/self/v1/requests/{request_id}/assets/{}", asset.asset_id),
                 "revised_prompt": "quoted \"prompt\""},
                {"b64_json": "dHdv"}
            ]})
        );
    }

    #[test]
    fn rejects_xor_null_wrong_types_bad_padding_and_escaped_base64() {
        for invalid in [
            br#"{"data":[{}]}"#.as_slice(),
            br#"{"data":[{"url":""}]}"#,
            br#"{"data":[{"b64_json":""}]}"#,
            br#"{"data":[{"url":null}]}"#,
            br#"{"data":[{"b64_json":7}]}"#,
            br#"{"data":[{"url":"https://example.test/a","b64_json":"cG5n"}]}"#,
            br#"{"data":[{"b64_json":"Y=Jj"}]}"#,
            br#"{"data":[{"b64_json":"cG\u0035n"}]}"#,
        ] {
            assert_eq!(
                parse_openai_image_response(&Bytes::copy_from_slice(invalid), 1).err(),
                Some(ImageParseError::InvalidPayload)
            );
        }
        let one = body(json!({"data": [{"b64_json": "cG5n"}]}));
        assert_eq!(
            parse_openai_image_response(&one, 2).err(),
            Some(ImageParseError::InvalidPayload)
        );
    }

    #[test]
    fn explicit_null_is_compatible_with_the_other_valid_variant() {
        for response in [
            br#"{"data":[{"url":null,"b64_json":"cG5n"}]}"#.as_slice(),
            br#"{"data":[{"url":"https://example.test/image","b64_json":null}]}"#,
        ] {
            parse_openai_image_response(&Bytes::copy_from_slice(response), 1)
                .expect("null is equivalent to an absent alternate field");
        }
    }

    #[test]
    fn empty_base64_is_compatible_with_a_valid_url() {
        let response =
            Bytes::from_static(br#"{"data":[{"url":"https://example.test/image","b64_json":""}]}"#);
        let parsed = parse_openai_image_response(&response, 1)
            .expect("an empty alternate representation is equivalent to absence");
        assert!(matches!(
            parsed.items.as_slice(),
            [OpenAiImageItem::Url { .. }]
        ));
    }

    #[test]
    fn rejects_oversized_provider_url_before_allocating_it() {
        let url = format!(
            "https://example.test/{}",
            "x".repeat(MAX_PROVIDER_URL_JSON_BYTES)
        );
        let bytes = body(json!({"data": [{"url": url}]}));
        assert_eq!(
            parse_openai_image_response(&bytes, 1).err(),
            Some(ImageParseError::InvalidPayload)
        );
    }

    #[test]
    fn malformed_json_is_classified_separately() {
        assert_eq!(
            parse_openai_image_response(&Bytes::from_static(br#"{"data":["#), 1).err(),
            Some(ImageParseError::InvalidJson)
        );
    }

    #[test]
    fn whitelists_created_usage_prompt_and_drops_secrets() {
        let bytes = body(json!({
            "created": 42,
            "provider_url": "https://provider.invalid/SECRET",
            "data": [{
                "b64_json": "cG5n",
                "revised_prompt": "line\n\"quoted\"",
                "provider_secret": "SECRET"
            }],
            "usage": {
                "total_tokens": 7,
                "input_tokens_details": {"image_tokens": 3, "secret": "SECRET"},
                "secret": "SECRET"
            }
        }));
        let rendered = render(bytes);
        assert_eq!(
            serde_json::from_slice::<Value>(&rendered).unwrap(),
            json!({
                "created": 42,
                "data": [{"b64_json": "cG5n", "revised_prompt": "line\n\"quoted\""}],
                "usage": {"total_tokens": 7, "input_tokens_details": {"image_tokens": 3}}
            })
        );
    }

    #[test]
    fn invalid_revised_prompts_are_omitted() {
        for prompt in ["x\0y".to_owned(), "x".repeat(MAX_REVISED_PROMPT_BYTES + 1)] {
            let bytes = body(json!({"data": [{"b64_json": "cG5n", "revised_prompt": prompt}]}));
            let rendered = render(bytes);
            assert!(
                serde_json::from_slice::<Value>(&rendered).unwrap()["data"][0]
                    .get("revised_prompt")
                    .is_none()
            );
        }
    }

    #[test]
    fn exact_response_cap_passes_and_one_more_byte_fails() {
        let bytes = body(json!({"data": [{"b64_json": "cG5n"}]}));
        let parsed = parse_openai_image_response(&bytes, 1).unwrap();
        let (_, exact) = build_openai_image_segments_with_limit(
            bytes.clone(),
            parsed,
            uuid::Uuid::nil(),
            &[],
            0,
            usize::MAX,
        )
        .unwrap();
        let parsed = parse_openai_image_response(&bytes, 1).unwrap();
        assert!(
            build_openai_image_segments_with_limit(
                bytes.clone(),
                parsed,
                uuid::Uuid::nil(),
                &[],
                0,
                exact
            )
            .is_ok()
        );
        let parsed = parse_openai_image_response(&bytes, 1).unwrap();
        assert!(
            build_openai_image_segments_with_limit(
                bytes,
                parsed,
                uuid::Uuid::nil(),
                &[],
                0,
                exact - 1
            )
            .is_err()
        );
    }

    #[test]
    fn rejects_duplicate_or_wrong_asset_indexes() {
        let bytes = body(json!({"data": [
            {"url": "https://example.test/one"},
            {"url": "https://example.test/two"}
        ]}));
        let parsed = parse_openai_image_response(&bytes, 2).unwrap();
        let asset = |index| {
            crate::generation::provider_generation_asset(
                uuid::Uuid::nil(),
                index,
                "https://example.test/one",
                None,
                None,
            )
            .unwrap()
        };
        assert_eq!(
            build_provider_referenced_openai_image_segments(
                bytes,
                parsed,
                uuid::Uuid::nil(),
                &[asset(0), asset(0)],
                0,
            )
            .err(),
            Some(OpenAiImageBuildError::InvalidAssets)
        );
    }
}
