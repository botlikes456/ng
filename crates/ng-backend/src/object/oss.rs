use std::sync::Arc;

use async_trait::async_trait;
use base64::Engine;
use chrono::{DateTime, Utc};
use hmac::{Hmac, Mac};
use ng_storage::{BackendKind, StorageConfig, StorageError};
use sha1::Sha1;
use url::Url;

use super::http::{HttpRequest, HttpTransport, HttpResponse};
use super::store::{ListPage, ObjectStore};
use super::xml::parse_list_xml;

type HmacSha1 = Hmac<Sha1>;

fn invalid_config(message: impl Into<String>) -> StorageError {
    StorageError::backend(BackendKind::Oss, message.into(), false)
}

fn connection_error(message: impl Into<String>) -> StorageError {
    StorageError::Connection {
        backend: BackendKind::Oss,
        message: message.into(),
        retryable: true,
    }
}

fn backend_error(status: u16, action: &str, body: &[u8]) -> StorageError {
    let text = String::from_utf8_lossy(body);
    let snippet: String = text.chars().take(300).collect();
    StorageError::Backend {
        backend: BackendKind::Oss,
        code: Some(status.to_string()),
        message: format!("oss {action} failed with status {status}: {snippet}"),
        retryable: status >= 500,
    }
}

fn percent_encode(value: &str) -> String {
    let mut output = String::with_capacity(value.len());
    for byte in value.as_bytes() {
        if byte.is_ascii_alphanumeric() || matches!(*byte, b'-' | b'_' | b'.' | b'~') {
            output.push(*byte as char);
        } else {
            output.push_str(&format!("%{byte:02X}"));
        }
    }
    output
}

fn encode_path(path: &str) -> String {
    path.split('/')
        .map(percent_encode)
        .collect::<Vec<_>>()
        .join("/")
}

fn query_string(pairs: &[(String, String)]) -> String {
    let mut sorted: Vec<&(String, String)> = pairs.iter().collect();
    sorted.sort_by(|left, right| left.0.cmp(&right.0));
    sorted
        .into_iter()
        .map(|(key, value)| format!("{}={}", percent_encode(key), percent_encode(value)))
        .collect::<Vec<_>>()
        .join("&")
}

fn sign_oss(
    secret: &str,
    method: &str,
    content_md5: &str,
    content_type: &str,
    date: &str,
    headers: &[(String, String)],
    resource: &str,
) -> Result<String, StorageError> {
    let mut canonical_headers: Vec<(String, String)> = headers
        .iter()
        .filter(|(name, _)| name.to_ascii_lowercase().starts_with("x-oss-"))
        .map(|(name, value)| (name.to_ascii_lowercase(), value.trim().to_string()))
        .collect();
    canonical_headers.sort_by(|left, right| left.0.cmp(&right.0));
    let canonical_headers = canonical_headers
        .iter()
        .map(|(name, value)| format!("{name}:{value}\n"))
        .collect::<String>();
    let string_to_sign =
        format!("{method}\n{content_md5}\n{content_type}\n{date}\n{canonical_headers}{resource}");
    let mut mac = HmacSha1::new_from_slice(secret.as_bytes()).map_err(|error| {
        StorageError::TypeConversion {
            column: None,
            message: format!("invalid oss hmac key: {error}"),
        }
    })?;
    mac.update(string_to_sign.as_bytes());
    Ok(base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes()))
}

pub(crate) struct OssObjectStore {
    bucket: String,
    endpoint: String,
    access_key: String,
    secret_key: String,
    transport: Arc<dyn HttpTransport>,
    now: Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>,
}

impl OssObjectStore {
    pub fn from_config(
        config: &StorageConfig,
        transport: Arc<dyn HttpTransport>,
    ) -> Result<Self, StorageError> {
        let bucket = config
            .database
            .clone()
            .or_else(|| config.param("bucket").map(str::to_string))
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| invalid_config("oss bucket name is not configured"))?;
        let endpoint = config
            .param("endpoint")
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
            .or_else(|| {
                config
                    .host
                    .as_deref()
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                    .map(|value| {
                        if value.starts_with("http://") || value.starts_with("https://") {
                            value.trim_end_matches('/').to_string()
                        } else {
                            format!("https://{}", value.trim_end_matches('/'))
                        }
                    })
            })
            .ok_or_else(|| invalid_config("oss endpoint is not configured"))?;
        if Url::parse(&endpoint).is_err() {
            return Err(invalid_config(format!("invalid oss endpoint[{endpoint}]")));
        }
        let access_key = config
            .username
            .clone()
            .or_else(|| config.param("access_key").map(str::to_string))
            .or_else(|| std::env::var("ALIBABA_CLOUD_ACCESS_KEY_ID").ok())
            .filter(|value| !value.is_empty())
            .ok_or_else(|| invalid_config("oss access key is not configured"))?;
        let secret_key = config
            .password
            .clone()
            .or_else(|| config.param("secret_key").map(str::to_string))
            .or_else(|| std::env::var("ALIBABA_CLOUD_ACCESS_KEY_SECRET").ok())
            .filter(|value| !value.is_empty())
            .ok_or_else(|| invalid_config("oss secret key is not configured"))?;
        Ok(Self {
            bucket,
            endpoint,
            access_key,
            secret_key,
            transport,
            now: Arc::new(Utc::now),
        })
    }

    fn build_url(&self, key: Option<&str>, query: &[(String, String)]) -> String {
        let base = format!(
            "{}/{}/{}",
            self.endpoint.trim_end_matches('/'),
            percent_encode(&self.bucket),
            key.map(encode_path).unwrap_or_default()
        );
        let query = query_string(query);
        if query.is_empty() {
            base
        } else {
            format!("{base}?{query}")
        }
    }

    fn resource(&self, key: Option<&str>) -> String {
        format!("/{}/{}", self.bucket, key.unwrap_or(""))
    }

    async fn send_request(
        &self,
        method: &str,
        key: Option<&str>,
        query: Vec<(String, String)>,
        body: Option<Vec<u8>>,
        content_type: Option<&str>,
    ) -> Result<HttpResponse, StorageError> {
        let url = self.build_url(key, &query);
        let now = (self.now)();
        let date = now.format("%a, %d %b %Y %H:%M:%S GMT").to_string();
        let content_type = content_type.unwrap_or("");
        let resource = self.resource(key);
        let mut headers = vec![("Date".to_string(), date.clone())];
        if !content_type.is_empty() {
            headers.push(("Content-Type".to_string(), content_type.to_string()));
        }
        let signature = sign_oss(
            &self.secret_key,
            method,
            "",
            content_type,
            &date,
            &headers,
            &resource,
        )?;
        headers.push((
            "Authorization".to_string(),
            format!("OSS {}:{signature}", self.access_key),
        ));
        let mut request = HttpRequest::new(method, url);
        request.headers = headers;
        if let Some(body) = body {
            request.body = Some(body);
        }
        self.transport.send(request).await.map_err(connection_error)
    }
}

#[async_trait]
impl ObjectStore for OssObjectStore {
    async fn put(&self, key: &str, bytes: Vec<u8>) -> Result<(), StorageError> {
        let response = self
            .send_request(
                "PUT",
                Some(key),
                Vec::new(),
                Some(bytes),
                Some("application/json"),
            )
            .await?;
        if (200..300).contains(&response.status) {
            Ok(())
        } else {
            Err(backend_error(response.status, "put", &response.body))
        }
    }

    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, StorageError> {
        let response = self
            .send_request("GET", Some(key), Vec::new(), None, None)
            .await?;
        match response.status {
            200 => Ok(Some(response.body)),
            404 => Ok(None),
            status => Err(backend_error(status, "get", &response.body)),
        }
    }

    async fn delete(&self, key: &str) -> Result<bool, StorageError> {
        let response = self
            .send_request("DELETE", Some(key), Vec::new(), None, None)
            .await?;
        match response.status {
            200 | 204 => Ok(true),
            404 => Ok(false),
            status => Err(backend_error(status, "delete", &response.body)),
        }
    }

    async fn delete_prefix(&self, prefix: &str) -> Result<u64, StorageError> {
        let mut deleted = 0u64;
        let mut continuation = None;
        loop {
            let page = self.list(prefix, continuation, Some(1000)).await?;
            for meta in page.objects {
                if self.delete(&meta.key).await? {
                    deleted += 1;
                }
            }
            match page.continuation {
                Some(token) if !token.is_empty() => continuation = Some(token),
                _ => break,
            }
        }
        Ok(deleted)
    }

    async fn list(
        &self,
        prefix: &str,
        continuation: Option<String>,
        max_keys: Option<u32>,
    ) -> Result<ListPage, StorageError> {
        let mut query = vec![
            ("max-keys".to_string(), max_keys.unwrap_or(1000).to_string()),
            ("prefix".to_string(), prefix.to_string()),
        ];
        if let Some(token) = continuation {
            query.push(("marker".to_string(), token));
        }
        let response = self
            .send_request("GET", None, query, None, None)
            .await?;
        if response.status != 200 {
            return Err(backend_error(response.status, "list", &response.body));
        }
        parse_list_xml(&response.body, &BackendKind::Oss)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use std::sync::Mutex;

    #[derive(Default)]
    struct FakeState {
        requests: Vec<HttpRequest>,
        responses: VecDeque<Result<HttpResponse, String>>,
    }

    struct FakeTransport {
        state: Arc<Mutex<FakeState>>,
    }

    impl FakeTransport {
        fn new(responses: Vec<Result<HttpResponse, String>>) -> (Arc<Self>, Arc<Mutex<FakeState>>) {
            let state = Arc::new(Mutex::new(FakeState {
                requests: Vec::new(),
                responses: responses.into_iter().collect(),
            }));
            (
                Arc::new(Self {
                    state: state.clone(),
                }),
                state,
            )
        }
    }

    #[async_trait]
    impl HttpTransport for FakeTransport {
        async fn send(&self, request: HttpRequest) -> Result<HttpResponse, String> {
            let mut guard = self.state.lock().unwrap();
            guard.requests.push(request);
            guard
                .responses
                .pop_front()
                .unwrap_or_else(|| Ok(HttpResponse::new(200, Vec::new())))
        }
    }

    fn oss_config() -> StorageConfig {
        let mut config = StorageConfig::new(BackendKind::Oss);
        config.database = Some("bucket".to_string());
        config.host = Some("https://oss-cn-hangzhou.aliyuncs.com".to_string());
        config.username = Some("AK".to_string());
        config.password = Some("SK".to_string());
        config
    }

    fn fixed_store(config: &StorageConfig, transport: Arc<dyn HttpTransport>) -> OssObjectStore {
        let mut store = OssObjectStore::from_config(config, transport).unwrap();
        store.now = Arc::new(|| {
            DateTime::parse_from_rfc3339("2024-01-02T03:04:05Z")
                .unwrap()
                .with_timezone(&Utc)
        });
        store
    }

    #[test]
    fn signature_matches_expected_hmac_sha1() {
        let signature = sign_oss(
            "SK",
            "PUT",
            "",
            "application/json",
            "Tue, 02 Jan 2024 03:04:05 GMT",
            &[
                ("x-oss-meta-test".to_string(), "value".to_string()),
                ("x-other".to_string(), "ignored".to_string()),
            ],
            "/bucket/key",
        )
        .unwrap();
        assert!(signature.len() > 10);
        let expected = {
            let string_to_sign = "PUT\n\napplication/json\nTue, 02 Jan 2024 03:04:05 GMT\nx-oss-meta-test:value\n/bucket/key";
            let mut mac = HmacSha1::new_from_slice(b"SK").unwrap();
            mac.update(string_to_sign.as_bytes());
            base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes())
        };
        assert_eq!(signature, expected);
    }

    #[test]
    fn config_validates_required_fields_and_urls() {
        let (fake, _) = FakeTransport::new(Vec::new());
        let transport = fake as Arc<dyn HttpTransport>;
        let store = OssObjectStore::from_config(&oss_config(), transport.clone()).unwrap();
        assert_eq!(store.bucket, "bucket");
        assert_eq!(store.endpoint, "https://oss-cn-hangzhou.aliyuncs.com");

        for mutate in [
            |c: &mut StorageConfig| c.database = None,
            |c: &mut StorageConfig| c.host = None,
            |c: &mut StorageConfig| c.username = None,
            |c: &mut StorageConfig| c.password = None,
            |c: &mut StorageConfig| c.host = Some("not a url".to_string()),
        ] {
            let mut config = oss_config();
            mutate(&mut config);
            assert!(OssObjectStore::from_config(&config, transport.clone()).is_err());
        }

        let mut params = StorageConfig::new(BackendKind::Oss);
        params.database = Some("b".to_string());
        params.params.insert("endpoint".to_string(), "http://e".to_string());
        params.params.insert("access_key".to_string(), "a".to_string());
        params.params.insert("secret_key".to_string(), "s".to_string());
        assert!(OssObjectStore::from_config(&params, transport).is_ok());
    }

    #[tokio::test]
    async fn object_operations_and_urls() {
        let xml = br#"<ListBucketResult>
            <IsTruncated>false</IsTruncated>
            <Contents><Key>topic/a.json</Key><Size>2</Size></Contents>
        </ListBucketResult>"#;
        let (transport, state) = FakeTransport::new(vec![
            Ok(HttpResponse::new(200, Vec::new())),
            Ok(HttpResponse::new(200, b"{}".to_vec())),
            Ok(HttpResponse::new(404, Vec::new())),
            Ok(HttpResponse::new(204, Vec::new())),
            Ok(HttpResponse::new(404, Vec::new())),
            Ok(HttpResponse::new(200, xml.to_vec())),
            Ok(HttpResponse::new(200, xml.to_vec())),
            Ok(HttpResponse::new(204, Vec::new())),
            Ok(HttpResponse::new(500, b"boom".to_vec())),
        ]);
        let store = fixed_store(&oss_config(), transport);
        store.put("topic/a.json", b"x".to_vec()).await.unwrap();
        assert_eq!(store.get("topic/a.json").await.unwrap(), Some(b"{}".to_vec()));
        assert_eq!(store.get("missing").await.unwrap(), None);
        assert!(store.delete("topic/a.json").await.unwrap());
        assert!(!store.delete("missing").await.unwrap());
        let page = store.list("topic/", None, Some(10)).await.unwrap();
        assert_eq!(page.objects.len(), 1);
        assert_eq!(store.delete_prefix("topic/").await.unwrap(), 1);
        let error = store.get("key").await.unwrap_err();
        assert!(matches!(error, StorageError::Backend { retryable: true, .. }));
        let guard = state.lock().unwrap();
        assert_eq!(guard.requests[0].url, "https://oss-cn-hangzhou.aliyuncs.com/bucket/topic/a.json");
        assert!(guard.requests[0]
            .header_value("Authorization")
            .unwrap()
            .starts_with("OSS AK:"));
        assert_eq!(guard.requests[0].header_value("Date"), Some("Tue, 02 Jan 2024 03:04:05 GMT"));
        assert!(guard.requests[5].url.contains("prefix=topic%2F"));
    }

    #[tokio::test]
    async fn transport_errors_are_typed() {
        let (transport, _) = FakeTransport::new(vec![Err("network down".to_string())]);
        let store = fixed_store(&oss_config(), transport);
        let error = store.get("key").await.unwrap_err();
        assert!(matches!(error, StorageError::Connection { retryable: true, .. }));
    }
}
