use super::proto::{WireValue, fields};

/// Deliberately project only the public model ID. The current catalog has no
/// display-name fields. Never retain raw ModelDetails: it can contain BYOK
/// credentials. This schema provides no context/output token limit.
pub(crate) fn project_public_ids(
    body: &[u8],
    records: u32,
    identifier: u32,
) -> Result<Vec<String>, &'static str> {
    let mut ids = Vec::new();
    let mut count = 0;
    for field in fields(body)? {
        if field.number != records {
            continue;
        }
        count += 1;
        if count > 10_000 {
            return Err("invalid_response");
        }
        let WireValue::Bytes(model) = field.value else {
            return Err("invalid_response");
        };
        let mut id = None;
        for field in fields(model)? {
            if field.number != identifier {
                continue;
            }
            let WireValue::Bytes(value) = field.value else {
                return Err("invalid_response");
            };
            let value = std::str::from_utf8(value).map_err(|_| "invalid_response")?;
            if id.replace(value).is_some() {
                return Err("invalid_response");
            }
        }
        let id = id.ok_or("invalid_response")?;
        if id.is_empty() || id.len() > 500 || id.trim() != id || id.chars().any(char::is_control) {
            return Err("invalid_response");
        }
        ids.push(id.to_owned());
    }
    Ok(ids)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn models_keep_only_ids_without_inventing_limits() {
        // Synthetic ModelDetails: model_id=x, display_name=y, API credentials=secret.
        let body = [
            10, 14, 10, 1, b'x', 34, 1, b'y', 66, 6, b's', b'e', b'c', b'r', b'e', b't',
        ];
        let models = project_public_ids(&body, 1, 1).unwrap();
        assert_eq!(models, ["x"]);
        assert!(project_public_ids(&[], 1, 1).unwrap().is_empty());
        for body in [
            &[10, 0][..],
            &[10, 2, 8, 1],
            &[10, 3, 10, 1, 255],
            &[10, 6, 10, 1, b'x', 10, 1, b'y'],
        ] {
            assert_eq!(
                project_public_ids(body, 1, 1).err(),
                Some("invalid_response")
            );
        }
    }
}
