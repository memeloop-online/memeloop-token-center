use std::fmt;

use bytes::Bytes;
use serde::de::{self, DeserializeSeed, IgnoredAny, MapAccess, SeqAccess, Visitor};

use super::image_payload::{ImageParseError, ParsedSingleImage, SingleImageScan};
use crate::plugin::image_wire::ImageProjection;

pub(super) fn parse(
    bytes: &Bytes,
    projection: &ImageProjection,
) -> Result<ParsedSingleImage, ImageParseError> {
    let mut scan = SingleImageScan::default();
    let mut parser = serde_json::Deserializer::from_slice(bytes);
    Project {
        path: &projection.path,
        projection,
        scan: &mut scan,
    }
    .deserialize(&mut parser)
    .map_err(ImageParseError::from_json)?;
    parser.end().map_err(ImageParseError::from_json)?;
    scan.finish(bytes, None)
}

struct Project<'a, 'de> {
    path: &'a [String],
    projection: &'a ImageProjection,
    scan: &'a mut SingleImageScan<'de>,
}

impl<'de> DeserializeSeed<'de> for Project<'_, 'de> {
    type Value = ();

    fn deserialize<D: de::Deserializer<'de>>(self, input: D) -> Result<(), D::Error> {
        match self.path.first().map(String::as_str) {
            Some("*") => input.deserialize_seq(self),
            _ => input.deserialize_map(self),
        }
    }
}

impl<'de> Visitor<'de> for Project<'_, 'de> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the configured image response shape")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut items: A) -> Result<(), A::Error> {
        while items
            .next_element_seed(Project {
                path: &self.path[1..],
                projection: self.projection,
                scan: &mut *self.scan,
            })?
            .is_some()
        {}
        Ok(())
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        let mut seen = false;
        while let Some(key) = map.next_key::<String>()? {
            if let Some((field, remainder)) = self.path.split_first() {
                if &key == field {
                    if seen {
                        return Err(de::Error::custom("duplicate image path"));
                    }
                    seen = true;
                    map.next_value_seed(Project {
                        path: remainder,
                        projection: self.projection,
                        scan: &mut *self.scan,
                    })?;
                    continue;
                }
            } else if self.projection.image_fields.contains(&key) {
                if seen {
                    return Err(de::Error::custom("duplicate image field"));
                }
                seen = true;
                map.next_value_seed(InlineImage {
                    projection: self.projection,
                    scan: &mut *self.scan,
                })?;
                continue;
            }
            map.next_value::<IgnoredAny>()?;
        }
        if !self.path.is_empty() && !seen {
            return Err(de::Error::custom("missing image path"));
        }
        Ok(())
    }
}

struct InlineImage<'a, 'de> {
    projection: &'a ImageProjection,
    scan: &'a mut SingleImageScan<'de>,
}

impl<'de> DeserializeSeed<'de> for InlineImage<'_, 'de> {
    type Value = ();

    fn deserialize<D: de::Deserializer<'de>>(self, input: D) -> Result<(), D::Error> {
        input.deserialize_option(self)
    }
}

impl<'de> Visitor<'de> for InlineImage<'_, 'de> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an inline image")
    }

    fn visit_none<E: de::Error>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_some<D: de::Deserializer<'de>>(self, value: D) -> Result<(), D::Error> {
        value.deserialize_map(self)
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        let mut data = None;
        let mut mime: Option<&str> = None;
        while let Some(key) = map.next_key::<String>()? {
            if self.projection.mime_fields.contains(&key) && mime.is_none() {
                mime = Some(map.next_value::<&str>()?);
            } else if key == self.projection.data_field && data.is_none() {
                data = Some(map.next_value::<&str>()?);
            } else if key == self.projection.data_field
                || self.projection.mime_fields.contains(&key)
            {
                return Err(de::Error::custom("duplicate image data or MIME type"));
            } else {
                map.next_value::<IgnoredAny>()?;
            }
        }
        if !mime.is_some_and(|mime| self.projection.mime_types.iter().any(|kind| kind == mime)) {
            return Err(de::Error::custom("unsupported image MIME type"));
        }
        self.scan
            .record(data.ok_or_else(|| de::Error::custom("missing image data"))?)
            .map_err(|_| de::Error::custom("invalid image payload"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn projection_borrows_a_single_inline_image_across_array_and_aliases() {
        let projection = serde_json::from_value(json!({
            "path": ["items", "*", "parts", "*"],
            "image_fields": ["picture", "image"],
            "mime_fields": ["mediaType", "mime"],
            "data_field": "bytes",
            "mime_types": ["image/png"]
        }))
        .unwrap();
        let bytes = Bytes::from_static(br#"{"items":[{"parts":[{"ignored":"text"},{"picture":{"mime":"image/png","bytes":"aW1hZ2U="}}]}]}"#);
        let parsed = parse(&bytes, &projection).unwrap();
        assert_eq!(&bytes[parsed.image_range], b"aW1hZ2U=");

        for bytes in [
            br#"{"items":[{"parts":[{"picture":{"mime":"image/png","bytes":"aW1hZ2U="}},{"image":{"mime":"image/png","bytes":"aW1hZ2U="}}]}]}"#.as_slice(),
            br#"{"items":[{"parts":[{"picture":{"mime":"image/png","bytes":"aW1hZ2U=","bytes":"aW1hZ2U="}}]}]}"#.as_slice(),
            br#"{"items":[{"parts":[{"picture":{"mime":"image/svg+xml","bytes":"aW1hZ2U="}}]}]}"#.as_slice(),
        ] {
            assert!(parse(&Bytes::copy_from_slice(bytes), &projection).is_err());
        }
    }
}
