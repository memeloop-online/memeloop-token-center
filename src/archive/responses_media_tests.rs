use super::*;

fn filtered(input: &[u8], width: usize) -> Result<Vec<u8>, FilterError> {
    let mut filter = ResponsesMediaFilter::default();
    let mut output = Vec::new();
    for chunk in input.chunks(width) {
        filter.push(chunk, |bytes| output.extend_from_slice(bytes))?;
    }
    filter.finish()?;
    Ok(output)
}

#[test]
fn image_events_preserve_structure_across_every_chunk_width() {
    let input = br#"event: response.output_item.done
data: {"type":"response.output_item.done","item":{"type":"image_generation_call","id":"img_1","status":"completed","result":"aGVsbG8="},"usage":{"total_tokens":3}}

event: response.completed
data: {"type":"response.completed","response":{"output":[{"type":"image_generation_call","result":"png"}]}}

"#;
    let expected = String::from_utf8(input.to_vec())
        .unwrap()
        .replace("aGVsbG8=", "")
        .replace("\"png\"", "\"\"");
    for width in 1..=input.len() {
        assert_eq!(filtered(input, width).unwrap(), expected.as_bytes());
    }
}

#[test]
fn non_image_events_are_byte_identical() {
    let input = br#"event: response.output_text.delta
data: {"type":"response.output_text.delta","delta":"hello \"world\"","usage":{"n":1}}

"#;
    for width in 1..=input.len() {
        assert_eq!(filtered(input, width).unwrap(), input);
    }
}

#[test]
fn partial_inline_and_retransmitted_images_are_empty_strings() {
    let input = br#"{"type":"response.image_generation_call.partial_image","partial_image_b64":"large","input":[{"type":"input_image","image_url":"data:image/png;base64,abc"},{"type":"image_generation_call","result":"again"}]}"#;
    let expected = br#"{"type":"response.image_generation_call.partial_image","partial_image_b64":"","input":[{"type":"input_image","image_url":""},{"type":"image_generation_call","result":""}]}"#;
    assert_eq!(filtered(input, 1).unwrap(), expected);
}

#[test]
fn large_payload_is_skipped_with_fixed_metadata() {
    let mut filter = ResponsesMediaFilter::default();
    let mut size = 0;
    filter
        .push(br#"{"type":"image_generation_call","result":""#, |b| {
            size += b.len()
        })
        .unwrap();
    let metadata = filter.objects.capacity();
    for _ in 0..1024 {
        filter.push(&[b'A'; 4096], |b| size += b.len()).unwrap();
    }
    assert_eq!(filter.objects.capacity(), metadata);
    filter.push(br#""}"#, |b| size += b.len()).unwrap();
    filter.finish().unwrap();
    assert_eq!(
        size,
        br#"{"type":"image_generation_call","result":""}"#.len()
    );
}

#[test]
fn unknown_type_truncation_and_depth_fail_closed() {
    assert_eq!(
        filtered(br#"{"result":"secret","type":"image_generation_call"}"#, 1),
        Err(FilterError::UnconfirmedResult)
    );
    assert_eq!(
        filtered(br#"{"type":"image_generation_call","result":"secret"#, 1),
        Err(FilterError::Malformed)
    );
    assert_eq!(
        filtered(&vec![b'['; MAX_DEPTH + 1], 1),
        Err(FilterError::MetadataBudget)
    );
}
