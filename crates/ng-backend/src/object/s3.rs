use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use hmac::{Hmac, Mac};
use ng_storage::{BackendKind, StorageConfig, StorageError};
use sha2::{Digest, Sha256};
use url::Url;

use super::http::{HttpRequest, HttpTransport, HttpResponse};
use super::store::{ListPage, ObjectStore};
use super::xml::parse_list_xml;

type HmacSha256 = Hmac<Sha256>;

fn invalid_config(message: impl Into<String>) -> StorageError {
    StorageError::backend(BackendKind::S3, message.into(), false)
}

fn connection_error(message: impl Into<String>) -> StorageError {
    StorageError::Connection {
        backend: BackendKind::S3,
        message: message.into(),
        retryable: true,
    }
}

fn backend_error(status: u16, action: &str, body: &[u8]) -> StorageError {
    let text = String::from_utf8_lossy(body);
    let snippet: String = text.chars().take(300).collect();
    StorageError::Backend {
        backend: BackendKind::S3,
        code: Some(status.to_string()),
        message: format!("s3 {action} failed with status {status}: {snippet}"),
        retryable: status >= 500,
    }
}

fn parse_bool(value: &str) -> Option<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Some(true),
        "false" | "0" | "no" | "off" => Some(false),
        _ => None,
    }
}

fn hex(bytes: &[u8]) -> String {
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push_str(&format!("{byte:02x}"));
    }
    output
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex(&hasher.finalize())
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Result<Vec<u8>, StorageError> {
    let mut mac = HmacSha256::new_from_slice(key).map_err(|error| {
        StorageError::TypeConversion {
            column: None,
            message: format!("invalid hmac key: {error}"),
        }
    })?;
    mac.update(data);
    Ok(mac.finalize().into_bytes().to_vec())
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

fn host_from_url(url: &str) -> &str {
    let after_scheme = url.split_once("://").map(|(_, rest)| rest).unwrap_or(url);
    after_scheme.split('/').next().unwrap_or(after_scheme)
}

pub(crate) struct S3ObjectStore {
    bucket: String,
    region: String,
    access_key: String,
    secret_key: String,
    session_token: Option<String>,
    endpoint: String,
    path_style: bool,
    storage_class: Option<String>,
    transport: Arc<dyn HttpTransport>,
    now: Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>,
}

impl S3ObjectStore {
    pub fn from_config(
        config: &StorageConfig,
        transport: Arc<dyn HttpTransport>,
    ) -> Result<Self, StorageError> {
        let bucket = config
            .database
            .clone()
            .or_else(|| config.param("bucket").map(str::to_string))
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| invalid_config("s3 bucket name is not configured"))?;
        let storage_class = config.param("storage_class").map(str::to_string);
        let host = config
            .host
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty());
        let region = config
            .param("region_name")
            .or_else(|| config.param("region"))
            .map(str::to_string)
            .or_else(|| {
                host.filter(|value| {
                    !value.starts_with("http://")
                        && !value.starts_with("https://")
                        && storage_class.as_deref() != Some("oos")
                })
                .map(str::to_string)
            })
            .unwrap_or_else(|| "us-east-1".to_string());
        let endpoint = if let Some(endpoint) = config
            .param("endpoint")
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            endpoint.trim_end_matches('/').to_string()
        } else if let Some(host) = host {
            if host.starts_with("http://") || host.starts_with("https://") {
                host.trim_end_matches('/').to_string()
            } else if storage_class.as_deref() == Some("oos") {
                format!("https://{}", host.trim_end_matches('/'))
            } else {
                format!("https://s3.{region}.amazonaws.com")
            }
        } else {
            format!("https://s3.{region}.amazonaws.com")
        };
        let path_style = match config.param("path_style") {
            Some(value) => parse_bool(value)
                .ok_or_else(|| invalid_config(format!("invalid path_style value[{value}]")))?,
            None => !endpoint.contains("amazonaws.com"),
        };
        let access_key = config
            .username
            .clone()
            .or_else(|| config.param("username").map(str::to_string))
            .or_else(|| std::env::var("AWS_ACCESS_KEY_ID").ok())
            .filter(|value| !value.is_empty())
            .ok_or_else(|| invalid_config("s3 access key is not configured"))?;
        let secret_key = config
            .password
            .clone()
            .or_else(|| config.param("secret_key").map(str::to_string))
            .or_else(|| std::env::var("AWS_SECRET_ACCESS_KEY").ok())
            .filter(|value| !value.is_empty())
            .ok_or_else(|| invalid_config("s3 secret key is not configured"))?;
        let session_token = config
            .param("session_token")
            .map(str::to_string)
            .or_else(|| std::env::var("AWS_SESSION_TOKEN").ok())
            .filter(|value| !value.is_empty());
        Ok(Self {
            bucket,
            region,
            access_key,
            secret_key,
            session_token,
            endpoint,
            path_style,
            storage_class,
            transport,
            now: Arc::new(Utc::now),
        })
    }

    fn build_url(
        &self,
        key: Option<&str>,
        query: &[(String, String)],
    ) -> Result<String, StorageError> {
        let mut url = if self.path_style {
            let base = format!(
                "{}/{}",
                self.endpoint.trim_end_matches('/'),
                percent_encode(&self.bucket)
            );
            match key {
                Some(key) if !key.is_empty() => format!("{base}/{}", encode_path(key)),
                _ => base,
            }
        } else {
            let parsed = Url::parse(&self.endpoint)
                .map_err(|error| invalid_config(format!("invalid s3 endpoint: {error}")))?;
            let scheme = parsed.scheme();
            let host = parsed
                .host_str()
                .ok_or_else(|| invalid_config("s3 endpoint requires a host"))?;
            let port = parsed.port().map(|port| format!(":{port}")).unwrap_or_default();
            let base_path = parsed.path().trim_end_matches('/');
            let suffix = match key {
                Some(key) if !key.is_empty() => format!("/{}", encode_path(key)),
                _ => String::new(),
            };
            format!(
                "{scheme}://{}.{host}{port}{base_path}{suffix}",
                percent_encode(&self.bucket)
            )
        };
        let query = query_string(query);
        if !query.is_empty() {
            url.push('?');
            url.push_str(&query);
        }
        Ok(url)
    }

    fn sign_headers(
        &self,
        method: &str,
        url: &str,
        headers: &mut Vec<(String, String)>,
        payload_hash: &str,
        now: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
        let date_stamp = now.format("%Y%m%d").to_string();
        let host = host_from_url(url).to_string();
        let mut signing_headers: Vec<(String, String)> = headers
            .iter()
            .map(|(name, value)| (name.to_ascii_lowercase(), value.trim().to_string()))
            .collect();
        signing_headers.push(("host".to_string(), host.clone()));
        signing_headers.push(("x-amz-content-sha256".to_string(), payload_hash.to_string()));
        signing_headers.push(("x-amz-date".to_string(), amz_date.clone()));
        if let Some(token) = &self.session_token {
            signing_headers.push(("x-amz-security-token".to_string(), token.clone()));
        }
        signing_headers.sort_by(|left, right| left.0.cmp(&right.0));
        let canonical_headers = signing_headers
            .iter()
            .map(|(name, value)| format!("{name}:{value}\n"))
            .collect::<String>();
        let signed_headers = signing_headers
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>()
            .join(";");
        let (canonical_uri, canonical_query) = match url.split_once('?') {
            Some((before, query)) => {
                let uri = before
                    .split_once("://")
                    .map(|(_, rest)| rest)
                    .and_then(|rest| rest.split_once('/').map(|(_, path)| format!("/{path}")))
                    .unwrap_or_else(|| "/".to_string());
                (uri, query.to_string())
            }
            None => {
                let uri = url
                    .split_once("://")
                    .map(|(_, rest)| rest)
                    .and_then(|rest| rest.split_once('/').map(|(_, path)| format!("/{path}")))
                    .unwrap_or_else(|| "/".to_string());
                (uri, String::new())
            }
        };
        let canonical_request = format!(
            "{method}\n{canonical_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
        );
        let scope = format!("{date_stamp}/{}/s3/aws4_request", self.region);
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
            sha256_hex(canonical_request.as_bytes())
        );
        let k_date = hmac_sha256(
            format!("AWS4{}", self.secret_key).as_bytes(),
            date_stamp.as_bytes(),
        )?;
        let k_region = hmac_sha256(&k_date, self.region.as_bytes())?;
        let k_service = hmac_sha256(&k_region, b"s3")?;
        let k_signing = hmac_sha256(&k_service, b"aws4_request")?;
        let signature = hex(&hmac_sha256(&k_signing, string_to_sign.as_bytes())?);
        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
            self.access_key
        );
        headers.push(("Host".to_string(), host));
        headers.push(("x-amz-content-sha256".to_string(), payload_hash.to_string()));
        headers.push(("x-amz-date".to_string(), amz_date));
        if let Some(token) = &self.session_token {
            headers.push(("x-amz-security-token".to_string(), token.clone()));
        }
        headers.push(("Authorization".to_string(), authorization));
        Ok(())
    }

    async fn send_request(
        &self,
        method: &str,
        key: Option<&str>,
        query: Vec<(String, String)>,
        body: Option<Vec<u8>>,
        extra_headers: Vec<(String, String)>,
    ) -> Result<HttpResponse, StorageError> {
        let url = self.build_url(key, &query)?;
        let payload = body.clone().unwrap_or_default();
        let payload_hash = sha256_hex(&payload);
        let mut headers = extra_headers;
        let now = (self.now)();
        self.sign_headers(method, &url, &mut headers, &payload_hash, now)?;
        let mut request = HttpRequest::new(method, url);
        request.headers = headers;
        if let Some(body) = body {
            request.body = Some(body);
        }
        self.transport
            .send(request)
            .await
            .map_err(connection_error)
    }
}

#[async_trait]
impl ObjectStore for S3ObjectStore {
    async fn put(&self, key: &str, bytes: Vec<u8>) -> Result<(), StorageError> {
        let mut headers = vec![("Content-Type".to_string(), "application/json".to_string())];
        if let Some(storage_class) = &self.storage_class
            && storage_class != "oos"
        {
            headers.push(("x-amz-storage-class".to_string(), storage_class.clone()));
        }
        let response = self
            .send_request("PUT", Some(key), Vec::new(), Some(bytes), headers)
            .await?;
        if (200..300).contains(&response.status) {
            Ok(())
        } else {
            Err(backend_error(response.status, "put", &response.body))
        }
    }

    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, StorageError> {
        let response = self
            .send_request("GET", Some(key), Vec::new(), None, Vec::new())
            .await?;
        match response.status {
            200 => Ok(Some(response.body)),
            404 => Ok(None),
            status => Err(backend_error(status, "get", &response.body)),
        }
    }

    async fn delete(&self, key: &str) -> Result<bool, StorageError> {
        let response = self
            .send_request("DELETE", Some(key), Vec::new(), None, Vec::new())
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
            ("list-type".to_string(), "2".to_string()),
            ("max-keys".to_string(), max_keys.unwrap_or(1000).to_string()),
            ("prefix".to_string(), prefix.to_string()),
        ];
        if let Some(token) = continuation {
            query.push(("continuation-token".to_string(), token));
        }
        let response = self
            .send_request("GET", None, query, None, Vec::new())
            .await?;
        if response.status != 200 {
            return Err(backend_error(response.status, "list", &response.body));
        }
        parse_list_xml(&response.body, &BackendKind::S3)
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

    fn s3_config() -> StorageConfig {
        let mut config = StorageConfig::new(BackendKind::S3);
        config.database = Some("bucket".to_string());
        config.host = Some("http://localhost:9000".to_string());
        config.username = Some("AKID".to_string());
        config.password = Some("SECRET".to_string());
        config.params.insert("region_name".to_string(), "us-east-1".to_string());
        config
    }

    fn fixed_store(
        config: &StorageConfig,
        transport: Arc<dyn HttpTransport>,
    ) -> S3ObjectStore {
        let mut store = S3ObjectStore::from_config(config, transport).unwrap();
        store.now = Arc::new(|| {
            DateTime::parse_from_rfc3339("2024-01-02T03:04:05Z")
                .unwrap()
                .with_timezone(&Utc)
        });
        store
    }

    #[test]
    fn config_covers_endpoint_region_and_validation() {
        let (fake, _) = FakeTransport::new(Vec::new());
        let transport = fake as Arc<dyn HttpTransport>;
        let store = S3ObjectStore::from_config(&s3_config(), transport.clone()).unwrap();
        assert!(store.path_style);
        assert_eq!(store.endpoint, "http://localhost:9000");
        assert_eq!(store.region, "us-east-1");

        let mut aws = StorageConfig::new(BackendKind::S3);
        aws.database = Some("bucket".to_string());
        aws.host = Some("eu-west-1".to_string());
        aws.username = Some("key".to_string());
        aws.password = Some("secret".to_string());
        let store = S3ObjectStore::from_config(&aws, transport.clone()).unwrap();
        assert_eq!(store.region, "eu-west-1");
        assert_eq!(store.endpoint, "https://s3.eu-west-1.amazonaws.com");
        assert!(!store.path_style);

        let mut oos = StorageConfig::new(BackendKind::S3);
        oos.database = Some("bucket".to_string());
        oos.host = Some("https://oss.example.com".to_string());
        oos.username = Some("key".to_string());
        oos.password = Some("secret".to_string());
        oos.params.insert("storage_class".to_string(), "oos".to_string());
        let store = S3ObjectStore::from_config(&oos, transport.clone()).unwrap();
        assert_eq!(store.endpoint, "https://oss.example.com");

        let mut alias = StorageConfig::new(BackendKind::S3);
        alias.database = Some("bucket".to_string());
        alias.params.insert("endpoint".to_string(), "http://alias:9000".to_string());
        alias.params.insert("region".to_string(), "r".to_string());
        alias.params.insert("username".to_string(), "k".to_string());
        alias.params.insert("secret_key".to_string(), "s".to_string());
        alias.params.insert("path_style".to_string(), "false".to_string());
        alias.params.insert("session_token".to_string(), "tok".to_string());
        assert!(!S3ObjectStore::from_config(&alias, transport.clone()).unwrap().path_style);
        alias.params.remove("path_style");
        assert!(S3ObjectStore::from_config(&alias, transport.clone()).is_ok());

        for mutate in [
            |c: &mut StorageConfig| c.database = None,
            |c: &mut StorageConfig| c.username = None,
            |c: &mut StorageConfig| c.password = None,
            |c: &mut StorageConfig| {
                c.params.insert("path_style".to_string(), "bogus".to_string());
            },
        ] {
            let mut config = s3_config();
            mutate(&mut config);
            assert!(S3ObjectStore::from_config(&config, transport.clone()).is_err());
        }
    }

    #[test]
    fn requests_are_signed_and_urls_are_built() {
        let (transport, state) = FakeTransport::new(vec![
            Ok(HttpResponse::new(200, Vec::new())),
        ]);
        let store = fixed_store(&s3_config(), transport);
        let url = store
            .build_url(Some("dir/file name.json"), &[("a".to_string(), "x y".to_string())])
            .unwrap();
        assert_eq!(
            url,
            "http://localhost:9000/bucket/dir/file%20name.json?a=x%20y"
        );
        let virtual_host = {
            let mut config = s3_config();
            config.host = None;
            config.params.insert("endpoint".to_string(), "https://s3.amazonaws.com".to_string());
            config.params.insert("path_style".to_string(), "false".to_string());
            let (fake, _) = FakeTransport::new(Vec::new());
            let store =
                S3ObjectStore::from_config(&config, fake as Arc<dyn HttpTransport>).unwrap();
            store.build_url(Some("key"), &[]).unwrap()
        };
        assert_eq!(virtual_host, "https://bucket.s3.amazonaws.com/key");

        let mut headers = vec![("Content-Type".to_string(), "application/json".to_string())];
        let now = DateTime::parse_from_rfc3339("2024-01-02T03:04:05Z")
            .unwrap()
            .with_timezone(&Utc);
        store
            .sign_headers(
                "GET",
                "http://localhost:9000/bucket/key",
                &mut headers,
                &sha256_hex(b""),
                now,
            )
            .unwrap();
        assert!(headers
            .iter()
            .any(|(name, value)| name.eq_ignore_ascii_case("Authorization")
                && value.starts_with("AWS4-HMAC-SHA256 Credential=AKID/20240102/us-east-1/s3/aws4_request")));
        assert!(headers
            .iter()
            .any(|(name, value)| name.eq_ignore_ascii_case("x-amz-date")
                && value == "20240102T030405Z"));
        let _ = state;
    }

    #[tokio::test]
    async fn object_store_operations_map_statuses_and_parse_lists() {
        let list_xml = br#"<ListBucketResult>
            <IsTruncated>false</IsTruncated>
            <Contents><Key>topic/a</Key><Size>2</Size></Contents>
        </ListBucketResult>"#;
        let (transport, state) = FakeTransport::new(vec![
            Ok(HttpResponse::new(200, Vec::new())),
            Ok(HttpResponse::new(200, b"{\"id_\":1}".to_vec())),
            Ok(HttpResponse::new(404, Vec::new())),
            Ok(HttpResponse::new(200, Vec::new())),
            Ok(HttpResponse::new(404, Vec::new())),
            Ok(HttpResponse::new(200, list_xml.to_vec())),
            Ok(HttpResponse::new(200, list_xml.to_vec())),
            Ok(HttpResponse::new(204, Vec::new())),
            Ok(HttpResponse::new(500, b"boom".to_vec())),
        ]);
        let store = fixed_store(&s3_config(), transport);
        store.put("topic/a", b"x".to_vec()).await.unwrap();
        assert_eq!(store.get("topic/a").await.unwrap(), Some(b"{\"id_\":1}".to_vec()));
        assert_eq!(store.get("missing").await.unwrap(), None);
        assert!(store.delete("topic/a").await.unwrap());
        assert!(!store.delete("missing").await.unwrap());
        let page = store.list("topic/", None, Some(10)).await.unwrap();
        assert_eq!(page.objects.len(), 1);
        assert_eq!(store.delete_prefix("topic/").await.unwrap(), 1);
        let error = store.put("topic/a", Vec::new()).await.unwrap_err();
        assert!(matches!(error, StorageError::Backend { retryable: true, .. }));
        let guard = state.lock().unwrap();
        assert_eq!(guard.requests.len(), 9);
        assert_eq!(guard.requests[0].method, "PUT");
        assert_eq!(guard.requests[0].header_value("Content-Type"), Some("application/json"));
        assert!(guard.requests[0].header_value("Authorization").is_some());
        assert!(guard.requests[5].url.contains("list-type=2"));

    }

    #[tokio::test]
    async fn transport_errors_and_error_responses_are_typed() {
        let (transport, _) = FakeTransport::new(vec![
            Err("network down".to_string()),
            Ok(HttpResponse::new(403, b"denied".to_vec())),
        ]);
        let store = fixed_store(&s3_config(), transport);
        let error = store.get("key").await.unwrap_err();
        assert!(matches!(error, StorageError::Connection { retryable: true, .. }));
        let error = store.list("prefix", None, None).await.unwrap_err();
        assert!(matches!(
            error,
            StorageError::Backend { code: Some(ref code), retryable: false, .. } if code == "403"
        ));
    }
}
