use ng_storage::{BackendKind, StorageError};
use quick_xml::Reader;
use quick_xml::events::Event;

use super::store::{ListPage, ObjectMeta};

fn invalid_xml(backend: &BackendKind, message: impl Into<String>) -> StorageError {
    StorageError::backend(backend.clone(), message.into(), false)
}

fn local_name(raw: &str) -> &str {
    raw.rsplit(':').next().unwrap_or(raw)
}

fn resolve_entity(name: &str) -> Option<char> {
    match name {
        "lt" => Some('<'),
        "gt" => Some('>'),
        "amp" => Some('&'),
        "quot" => Some('"'),
        "apos" => Some('\''),
        other => {
            let number = other.strip_prefix('#')?;
            let code = if let Some(hex) = number.strip_prefix('x').or_else(|| number.strip_prefix('X')) {
                u32::from_str_radix(hex, 16).ok()?
            } else {
                number.parse::<u32>().ok()?
            };
            char::from_u32(code)
        }
    }
}

fn append_text(buffer: &mut String, text: &str) {
    let name = text.strip_suffix(';').unwrap_or(text);
    if let Some(ch) = resolve_entity(name) {
        buffer.push(ch);
    } else {
        buffer.push_str(text);
    }
}

pub(crate) fn parse_list_xml(
    bytes: &[u8],
    backend: &BackendKind,
) -> Result<ListPage, StorageError> {
    let text = std::str::from_utf8(bytes)
        .map_err(|error| invalid_xml(backend, format!("object list xml is not utf-8: {error}")))?;
    let mut reader = Reader::from_str(text);
    reader.config_mut().trim_text(true);
    reader.config_mut().check_end_names = true;
    let mut page = ListPage::default();
    let mut current: Option<ObjectMeta> = None;
    let mut current_tag: Option<String> = None;
    let mut buffer = String::new();
    let mut is_truncated = false;
    let mut next_token: Option<String> = None;
    loop {
        let event = reader
            .read_event()
            .map_err(|error| invalid_xml(backend, format!("invalid object list xml: {error}")))?;
        match event {
            Event::Start(start) => {
                let name = local_name(start.name().as_ref()).to_string();
                if name == "Contents" {
                    current = Some(ObjectMeta {
                        key: String::new(),
                        size: 0,
                        last_modified: None,
                        etag: None,
                        storage_class: None,
                    });
                    current_tag = None;
                } else {
                    current_tag = Some(name);
                }
                buffer.clear();
            }
            Event::Text(value) => {
                if current_tag.is_some() {
                    buffer.push_str(&value.xml10_content());
                }
            }
            Event::CData(value) => {
                if current_tag.is_some() {
                    buffer.push_str(&value.xml10_content());
                }
            }
            Event::GeneralRef(value) => {
                if current_tag.is_some() {
                    append_text(&mut buffer, value.xml10_content().as_ref());
                }
            }
            Event::End(end) => {
                let name = local_name(end.name().as_ref()).to_string();
                if name == "Contents" {
                    if let Some(meta) = current.take() {
                        page.objects.push(meta);
                    }
                    current_tag = None;
                    buffer.clear();
                    continue;
                }
                if current_tag.as_deref() == Some(name.as_str()) {
                    let value = buffer.trim().to_string();
                    if let Some(meta) = current.as_mut() {
                        match name.as_str() {
                            "Key" => meta.key = value,
                            "Size" => {
                                meta.size = value.parse::<u64>().map_err(|error| {
                                    invalid_xml(
                                        backend,
                                        format!("invalid object size[{value}]: {error}"),
                                    )
                                })?;
                            }
                            "LastModified" => meta.last_modified = Some(value),
                            "ETag" => meta.etag = Some(value),
                            "StorageClass" => meta.storage_class = Some(value),
                            _ => {}
                        }
                    } else {
                        match name.as_str() {
                            "IsTruncated" => {
                                is_truncated = value.eq_ignore_ascii_case("true");
                            }
                            "NextContinuationToken" | "NextMarker" => {
                                if !value.is_empty() {
                                    next_token = Some(value);
                                }
                            }
                            _ => {}
                        }
                    }
                    current_tag = None;
                    buffer.clear();
                }
            }
            Event::Eof => break,
            _ => {}
        }
    }
    if is_truncated {
        page.continuation = next_token;
    }
    Ok(page)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_s3_list_xml_with_entities_and_continuation() {
        let xml = br#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult>
  <IsTruncated>true</IsTruncated>
  <NextContinuationToken>token-1</NextContinuationToken>
  <Contents>
    <Key>a&amp;b/c.json</Key>
    <LastModified>2024-01-02T03:04:05.000Z</LastModified>
    <ETag>&quot;etag&quot;</ETag>
    <Size>12</Size>
    <StorageClass>STANDARD</StorageClass>
  </Contents>
</ListBucketResult>"#;
        let page = parse_list_xml(xml, &BackendKind::S3).unwrap();
        assert_eq!(page.continuation.as_deref(), Some("token-1"));
        assert_eq!(page.objects.len(), 1);
        let meta = &page.objects[0];
        assert_eq!(meta.key, "a&b/c.json");
        assert_eq!(meta.size, 12);
        assert_eq!(meta.last_modified.as_deref(), Some("2024-01-02T03:04:05.000Z"));
        assert_eq!(meta.etag.as_deref(), Some("\"etag\""));
        assert_eq!(meta.storage_class.as_deref(), Some("STANDARD"));
    }

    #[test]
    fn parses_oss_list_xml_with_next_marker() {
        let xml = br#"<ListBucketResult>
            <IsTruncated>true</IsTruncated>
            <NextMarker>marker</NextMarker>
            <Contents><Key>k</Key><Size>not-number</Size></Contents>
        </ListBucketResult>"#;
        assert!(parse_list_xml(xml, &BackendKind::Oss).is_err());
        let xml = br#"<ListBucketResult>
            <IsTruncated>true</IsTruncated>
            <NextMarker>marker</NextMarker>
            <Contents><Key>k</Key><Size>3</Size></Contents>
        </ListBucketResult>"#;
        let page = parse_list_xml(xml, &BackendKind::Oss).unwrap();
        assert_eq!(page.continuation.as_deref(), Some("marker"));
        assert_eq!(page.objects[0].key, "k");
    }

    #[test]
    fn rejects_invalid_xml_and_non_utf8() {
        assert!(parse_list_xml(b"<ListBucketResult><Contents></Other>", &BackendKind::S3).is_err());
        assert!(parse_list_xml(&[0xff, 0xfe], &BackendKind::S3).is_err());
    }

    #[test]
    fn resolves_entities() {
        assert_eq!(resolve_entity("lt"), Some('<'));
        assert_eq!(resolve_entity("gt"), Some('>'));
        assert_eq!(resolve_entity("amp"), Some('&'));
        assert_eq!(resolve_entity("quot"), Some('"'));
        assert_eq!(resolve_entity("apos"), Some('\''));
        assert_eq!(resolve_entity("#65"), Some('A'));
        assert_eq!(resolve_entity("#x41"), Some('A'));
        assert_eq!(resolve_entity("unknown"), None);
        assert_eq!(resolve_entity("#99999999"), None);
        let mut buffer = String::new();
        append_text(&mut buffer, "amp");
        append_text(&mut buffer, "plain");
        assert_eq!(buffer, "&plain");
    }
}
