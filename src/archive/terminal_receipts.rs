use futures_util::{Stream, StreamExt};

use super::{ArchiveStore, path::archive_path};
use crate::error::AppError;

type TerminalReceipt = (String, Option<[u8; 32]>);

impl ArchiveStore {
    /// Stream only the internal receipt namespace; never enumerate request bodies.
    pub(crate) fn terminal_receipts(
        &self,
        namespace: &str,
    ) -> Result<impl Stream<Item = Result<TerminalReceipt, AppError>> + Send + '_, AppError> {
        let prefix = archive_path(&format!("terminal-receipts/v1/{namespace}"))?;
        Ok(self.inner.list(Some(&prefix)).filter_map(move |entry| {
            let prefix = prefix.clone();
            async move {
                match entry {
                    Ok(entry) if entry.location.prefix_matches(&prefix) => {
                        Some(Ok((entry.location.to_string(), receipt_version(&entry))))
                    }
                    Ok(_) => None,
                    Err(error) => Some(Err(error.into())),
                }
            }
        }))
    }
}

fn receipt_version(entry: &object_store::ObjectMeta) -> Option<[u8; 32]> {
    (entry.e_tag.as_ref().is_some_and(|value| !value.is_empty())
        || entry
            .version
            .as_ref()
            .is_some_and(|value| !value.is_empty()))
    .then(|| {
        *blake3::hash(
            format!(
                "{:?}:{:?}:{}:{}",
                entry.e_tag,
                entry.version,
                receipt_timestamp(entry.last_modified),
                entry.size
            )
            .as_bytes(),
        )
        .as_bytes()
    })
}

// Keep receipt identities byte-compatible with the previous UTC timestamp Display.
fn receipt_timestamp(at: time::OffsetDateTime) -> String {
    let at = at.to_offset(time::UtcOffset::UTC);
    let date_time = at
        .format(time::macros::format_description!(
            "[year]-[month]-[day] [hour]:[minute]:[second]"
        ))
        .expect("object metadata UTC timestamp must format");
    let nanos = at.nanosecond();
    match nanos {
        0 => format!("{date_time} UTC"),
        n if n % 1_000_000 == 0 => format!("{date_time}.{:03} UTC", n / 1_000_000),
        n if n % 1_000 == 0 => format!("{date_time}.{:06} UTC", n / 1_000),
        n => format!("{date_time}.{n:09} UTC"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn receipt_version_retains_historical_utc_timestamp_bytes() {
        // The expected strings are chrono 0.4 UTC Display output. Hash the
        // fixed preimages rather than deriving them from the new date formatter.
        let cases = [
            ("2025-02-03T04:05:06Z", "2025-02-03 04:05:06 UTC"),
            (
                "2025-02-03T05:05:06.120+01:00",
                "2025-02-03 04:05:06.120 UTC",
            ),
            (
                "2025-02-02T23:05:06.123450-05:00",
                "2025-02-03 04:05:06.123450 UTC",
            ),
            (
                "2025-02-03T04:05:06.123456789Z",
                "2025-02-03 04:05:06.123456789 UTC",
            ),
        ];
        for (input, legacy) in cases {
            let timestamp =
                time::OffsetDateTime::parse(input, &time::format_description::well_known::Rfc3339)
                    .unwrap();
            let metadata = object_store::ObjectMeta {
                location: object_store::path::Path::from("receipt.json"),
                last_modified: timestamp,
                size: 123,
                e_tag: Some("etag".into()),
                version: None,
            };
            let preimage = format!(r#"Some("etag"):None:{legacy}:123"#);
            assert_eq!(receipt_timestamp(timestamp), legacy);
            assert_eq!(
                receipt_version(&metadata),
                Some(*blake3::hash(preimage.as_bytes()).as_bytes())
            );
        }
    }

    #[test]
    fn size_and_timestamp_cannot_hide_replaced_receipt_evidence() {
        let mut metadata = object_store::ObjectMeta {
            location: object_store::path::Path::from("receipt.json"),
            last_modified: time::OffsetDateTime::now_utc(),
            size: 100,
            e_tag: None,
            version: None,
        };
        assert_eq!(receipt_version(&metadata), None);
        metadata.e_tag = Some(String::new());
        assert_eq!(receipt_version(&metadata), None);
        metadata.e_tag = Some("before".into());
        let before = receipt_version(&metadata).unwrap();
        metadata.e_tag = Some("after".into());
        assert_ne!(receipt_version(&metadata).unwrap(), before);
        metadata.e_tag = None;
        metadata.version = Some("versioned-object".into());
        assert!(receipt_version(&metadata).is_some());
    }
}
