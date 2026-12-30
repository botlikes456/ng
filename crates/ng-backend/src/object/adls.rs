use std::sync::Arc;

use async_trait::async_trait;
use base64::Engine;
use chrono::{DateTime, Utc};
use hmac::{Hmac, Mac};
use parking_lot::Mutex;
use ng_storage::{BackendKind, StorageConfig, StorageError};
use serde_json::Value as JsonValue;
use sha2::Sha256;
use url::Url;

use super::http::{HttpRequest, HttpTransport, HttpResponse};
use super::store::{ListPage, ObjectMeta, ObjectStore};

type HmacSha256 = Hmac<Sha256>;

const ADLS_API_VERSION: &str = "2021-08-06";

fn invalid_config(message: impl Into<String>) -> StorageError {
    StorageError::backend(BackendKind::Adls, message.into(), false)
}

fn connection_error(message: impl Into<String>) -> StorageError {
    StorageError::Connection {
        backend: BackendKind::Adls,
        message: message.into(),
        retryable: true,
    }
}

fn backend_error(status: u16, action: &str, body: &[u8]) -> StorageError {
    let text = String::from_utf8_lossy(body);
    let snippet: String = text.chars().take(300).collect();
    StorageError::Backend {
        backend: BackendKind::Adls,
        code: Some(status.to_string()),
        message: format!("adls {action} failed with status {status}: {snippet}"),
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

fn sorted_query(pairs: &[(String, String)]) -> Vec<(String, String)> {
    let mut sorted = pairs.to_vec();
    sorted.sort_by(|left, right| left.0.cmp(&right.0));
    sorted
}

fn query_string(pairs: &[(String, String)]) -> String {
    sorted_query(pairs)
        .into_iter()
        .map(|(key, value)| format!("{}={}", percent_encode(&key), percent_encode(&value)))
        .collect::<Vec<_>>()
        .join("&")
}

fn shared_key_signature(
    account: &str,
    key: &str,
    method: &str,
    path: &str,
    headers: &[(String, String)],
    query: &[(String, String)],
) -> Result<String, StorageError> {
    let decoded_key = base64::engine::general_purpose::STANDARD
        .decode(key)
        .map_err(|error| invalid_config(format!("invalid adls account_key: {error}")))?;
    let content_length = headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("Content-Length"))
        .map(|(_, value)| value.as_str())
        .unwrap_or("");
    let content_type = headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("Content-Type"))
        .map(|(_, value)| value.as_str())
        .unwrap_or("");
    let mut canonical_headers: Vec<(String, String)> = headers
        .iter()
        .filter(|(name, _)| name.to_ascii_lowercase().starts_with("x-ms-"))
        .map(|(name, value)| (name.to_ascii_lowercase(), value.trim().to_string()))
        .collect();
    canonical_headers.sort_by(|left, right| left.0.cmp(&right.0));
    let canonical_headers = canonical_headers
        .iter()
        .map(|(name, value)| format!("{name}:{value}\n"))
        .collect::<String>();
    let mut canonical_resource = format!("/{account}/{path}");
    for (key, value) in sorted_query(query) {
        canonical_resource.push_str(&format!("\n{}:{}", key.to_ascii_lowercase(), value));
    }
    let string_to_sign = format!(
        "{method}\n\n\n{content_length}\n\n{content_type}\n\n\n\n\n\n\n{canonical_headers}{canonical_resource}"
    );
    let mut mac = HmacSha256::new_from_slice(&decoded_key).map_err(|error| {
        StorageError::TypeConversion {
            column: None,
            message: format!("invalid adls hmac key: {error}"),
        }
    })?;
    mac.update(string_to_sign.as_bytes());
    Ok(base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes()))
}

enum AdlsAuth {
    Sas(String),
    SharedKey { key: String },
    ClientCredential {
        token_url: String,
        client_id: String,
        client_secret: String,
    },
}

pub(crate) struct AdlsObjectStore {
    account: String,
    container: String,
    endpoint: String,
    auth: AdlsAuth,
    transport: Arc<dyn HttpTransport>,
    now: Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>,
    token_cache: Mutex<Option<(String, DateTime<Utc>)>>,
}

impl AdlsObjectStore {
    pub fn from_config(
        config: &StorageConfig,
        transport: Arc<dyn HttpTransport>,
    ) -> Result<Self, StorageError> {
        let account = config
            .username
            .clone()
            .or_else(|| config.param("account").map(str::to_string))
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| invalid_config("adls account name is not configured"))?;
        let container = config
            .database
            .clone()
            .or_else(|| config.param("container").map(str::to_string))
            .or_else(|| config.param("filesystem").map(str::to_string))
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| invalid_config("adls file system/container is not configured"))?;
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
                    .filter(|value| {
                        !value.is_empty()
                            && (value.starts_with("http://") || value.starts_with("https://"))
                    })
                    .map(|value| value.trim_end_matches('/').to_string())
            })
            .unwrap_or_else(|| format!("https://{account}.dfs.core.windows.net"));
        if Url::parse(&endpoint).is_err() {
            return Err(invalid_config(format!("invalid adls endpoint[{endpoint}]")));
        }
        let auth_type = config.param("auth_type").map(|value| value.to_ascii_lowercase());
        let sas_token = config
            .param("sas_token")
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(|value| value.trim_start_matches('?').to_string());
        let account_key = config
            .param("account_key")
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string);
        let tenant = config
            .param("tenant_id")
            .or_else(|| config.param("tenant"))
            .map(str::to_string)
            .or_else(|| std::env::var("AZURE_TENANT_ID").ok());
        let client_id = config
            .param("client_id")
            .map(str::to_string)
            .or_else(|| std::env::var("AZURE_CLIENT_ID").ok());
        let client_secret = config
            .param("client_secret")
            .map(str::to_string)
            .or_else(|| std::env::var("AZURE_CLIENT_SECRET").ok());
        let auth = match auth_type.as_deref() {
            Some("sas") => {
                let token = sas_token
                    .ok_or_else(|| invalid_config("adls sas_token is required for sas auth"))?;
                AdlsAuth::Sas(token)
            }
            Some("key") | Some("shared_key") => {
                let key = account_key
                    .ok_or_else(|| invalid_config("adls account_key is required for key auth"))?;
                AdlsAuth::SharedKey { key }
            }
            Some("client_credentials") | Some("client_credential") => {
                let tenant = tenant
                    .ok_or_else(|| invalid_config("adls tenant_id is required for client credentials"))?;
                let client_id = client_id.ok_or_else(|| {
                    invalid_config("adls client_id is required for client credentials")
                })?;
                let client_secret = client_secret.ok_or_else(|| {
                    invalid_config("adls client_secret is required for client credentials")
                })?;
                AdlsAuth::ClientCredential {
                    token_url: format!(
                        "{}/oauth2/v2.0/token",
                        config
                            .param("login_endpoint")
                            .map(str::trim)
                            .filter(|value| !value.is_empty())
                            .unwrap_or("https://login.microsoftonline.com")
                            .trim_end_matches('/')
                    )
                    .replace("{tenant}", &tenant),
                    client_id,
                    client_secret,
                }
            }
            Some(other) => {
                return Err(invalid_config(format!("unsupported adls auth_type[{other}]")));
            }
            None => {
                if let Some(token) = sas_token {
                    AdlsAuth::Sas(token)
                } else if let Some(key) = account_key {
                    AdlsAuth::SharedKey { key }
                } else if let (Some(tenant), Some(client_id), Some(client_secret)) =
                    (tenant, client_id, client_secret)
                {
                    AdlsAuth::ClientCredential {
                        token_url: format!(
                            "https://login.microsoftonline.com/{tenant}/oauth2/v2.0/token"
                        ),
                        client_id,
                        client_secret,
                    }
                } else {
                    return Err(invalid_config(
                        "adls credentials are not configured (sas_token, account_key or client credentials required)",
                    ));
                }
            }
        };
        Ok(Self {
            account,
            container,
            endpoint,
            auth,
            transport,
            now: Arc::new(Utc::now),
            token_cache: Mutex::new(None),
        })
    }

    fn build_url(&self, key: Option<&str>, query: &[(String, String)]) -> String {
        let mut url = format!(
            "{}/{}/{}",
            self.endpoint.trim_end_matches('/'),
            percent_encode(&self.container),
            key.map(encode_path).unwrap_or_default()
        );
        let query = query_string(query);
        if !query.is_empty() {
            url.push('?');
            url.push_str(&query);
        }
        url
    }

    async fn access_token(&self) -> Result<String, StorageError> {
        let (token_url, client_id, client_secret) = match &self.auth {
            AdlsAuth::ClientCredential {
                token_url,
                client_id,
                client_secret,
            } => (token_url, client_id, client_secret),
            _ => return Err(invalid_config("adls auth is not client credentials")),
        };
        let now = (self.now)();
        {
            let guard = self.token_cache.lock();
            if let Some((token, expiry)) = guard.as_ref()
                && *expiry > now
            {
                return Ok(token.clone());
            }
        }
        let body = format!(
            "grant_type=client_credentials&client_id={}&client_secret={}&scope={}",
            percent_encode(client_id),
            percent_encode(client_secret),
            percent_encode("https://storage.azure.com/.default")
        );
        let request = HttpRequest::new("POST", token_url.clone())
            .header("Content-Type", "application/x-www-form-urlencoded")
            .body(body.into_bytes());
        let response = self
            .transport
            .send(request)
            .await
            .map_err(connection_error)?;
        if response.status != 200 {
            return Err(backend_error(
                response.status,
                "oauth token request",
                &response.body,
            ));
        }
        let parsed: JsonValue = serde_json::from_slice(&response.body).map_err(|error| {
            StorageError::TypeConversion {
                column: None,
                message: format!("invalid adls token response: {error}"),
            }
        })?;
        let token = parsed
            .get("access_token")
            .and_then(JsonValue::as_str)
            .ok_or_else(|| invalid_config("adls token response misses access_token"))?
            .to_string();
        let expires_in = parsed
            .get("expires_in")
            .and_then(JsonValue::as_u64)
            .unwrap_or(3600);
        let refresh = now
            + chrono::Duration::seconds(expires_in.saturating_sub(60).max(1) as i64);
        *self.token_cache.lock() = Some((token.clone(), refresh));
        Ok(token)
    }

    async fn send_request(
        &self,
        method: &str,
        key: Option<&str>,
        query: Vec<(String, String)>,
        body: Option<Vec<u8>>,
        content_type: Option<&str>,
    ) -> Result<HttpResponse, StorageError> {
        let now = (self.now)();
        let date = now.format("%a, %d %b %Y %H:%M:%S GMT").to_string();
        let mut headers = vec![
            ("x-ms-date".to_string(), date),
            ("x-ms-version".to_string(), ADLS_API_VERSION.to_string()),
        ];
        if let Some(content_type) = content_type {
            headers.push(("Content-Type".to_string(), content_type.to_string()));
        }
        if method == "PUT" || method == "PATCH" {
            let length = body.as_ref().map(|bytes| bytes.len()).unwrap_or(0);
            headers.push(("Content-Length".to_string(), length.to_string()));
        }
        let path = match key {
            Some(key) => format!("{}/{}", self.container, key),
            None => self.container.clone(),
        };
        match &self.auth {
            AdlsAuth::SharedKey { key: account_key } => {
                let signature = shared_key_signature(
                    &self.account,
                    account_key,
                    method,
                    &path,
                    &headers,
                    &query,
                )?;
                headers.push((
                    "Authorization".to_string(),
                    format!("SharedKey {}:{signature}", self.account),
                ));
            }
            AdlsAuth::ClientCredential { .. } => {
                let token = self.access_token().await?;
                headers.push(("Authorization".to_string(), format!("Bearer {token}")));
            }
            AdlsAuth::Sas(_) => {}
        }
        let mut url = self.build_url(key, &query);
        if let AdlsAuth::Sas(token) = &self.auth {
            if url.contains('?') {
                url.push('&');
            } else {
                url.push('?');
            }
            url.push_str(token);
        }
        let mut request = HttpRequest::new(method, url);
        request.headers = headers;
        if let Some(body) = body {
            request.body = Some(body);
        }
        self.transport.send(request).await.map_err(connection_error)
    }
}

fn parse_list_json(
    container: &str,
    prefix: &str,
    body: &[u8],
) -> Result<ListPage, StorageError> {
    let parsed: JsonValue = serde_json::from_slice(body).map_err(|error| {
        StorageError::TypeConversion {
            column: None,
            message: format!("invalid adls list response: {error}"),
        }
    })?;
    let mut objects = Vec::new();
    let container_prefix = format!("{container}/");
    if let Some(paths) = parsed.get("paths").and_then(JsonValue::as_array) {
        for path in paths {
            let Some(raw_name) = path.get("name").and_then(JsonValue::as_str) else {
                continue;
            };
            let key = raw_name
                .strip_prefix(&container_prefix)
                .unwrap_or(raw_name)
                .to_string();
            if !key.starts_with(prefix) {
                continue;
            }
            let size = path
                .get("contentLength")
                .and_then(|value| match value {
                    JsonValue::Number(number) => number.as_u64(),
                    JsonValue::String(text) => text.parse::<u64>().ok(),
                    _ => None,
                })
                .unwrap_or(0);
            objects.push(ObjectMeta {
                key,
                size,
                last_modified: path
                    .get("lastModified")
                    .and_then(JsonValue::as_str)
                    .map(str::to_string),
                etag: path.get("etag").and_then(JsonValue::as_str).map(str::to_string),
                storage_class: None,
            });
        }
    }
    let continuation = parsed
        .get("continuation")
        .and_then(JsonValue::as_str)
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    Ok(ListPage {
        objects,
        continuation,
    })
}

#[async_trait]
impl ObjectStore for AdlsObjectStore {
    async fn put(&self, key: &str, bytes: Vec<u8>) -> Result<(), StorageError> {
        let create = self
            .send_request(
                "PUT",
                Some(key),
                vec![("resource".to_string(), "file".to_string())],
                None,
                None,
            )
            .await?;
        if create.status != 201 {
            return Err(backend_error(create.status, "create file", &create.body));
        }
        let append = self
            .send_request(
                "PATCH",
                Some(key),
                vec![
                    ("action".to_string(), "append".to_string()),
                    ("position".to_string(), "0".to_string()),
                ],
                Some(bytes.clone()),
                Some("application/octet-stream"),
            )
            .await;
        let append = match append {
            Ok(response) if response.status == 202 => response,
            Ok(response) => {
                let _ = self.delete(key).await;
                return Err(backend_error(response.status, "append file", &response.body));
            }
            Err(error) => {
                let _ = self.delete(key).await;
                return Err(error);
            }
        };
        let _ = append;
        let flush = self
            .send_request(
                "PATCH",
                Some(key),
                vec![
                    ("action".to_string(), "flush".to_string()),
                    ("position".to_string(), bytes.len().to_string()),
                ],
                None,
                None,
            )
            .await;
        match flush {
            Ok(response) if response.status == 200 => Ok(()),
            Ok(response) => {
                let _ = self.delete(key).await;
                Err(backend_error(response.status, "flush file", &response.body))
            }
            Err(error) => {
                let _ = self.delete(key).await;
                Err(error)
            }
        }
    }

    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, StorageError> {
        let response = self
            .send_request("GET", Some(key), Vec::new(), None, None)
            .await?;
        match response.status {
            200 => Ok(Some(response.body)),
            404 => Ok(None),
            status => Err(backend_error(status, "get file", &response.body)),
        }
    }

    async fn delete(&self, key: &str) -> Result<bool, StorageError> {
        let response = self
            .send_request("DELETE", Some(key), Vec::new(), None, None)
            .await?;
        match response.status {
            200 | 202 => Ok(true),
            404 => Ok(false),
            status => Err(backend_error(status, "delete file", &response.body)),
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
        _max_keys: Option<u32>,
    ) -> Result<ListPage, StorageError> {
        let mut query = vec![
            ("recursive".to_string(), "true".to_string()),
            ("resource".to_string(), "filesystem".to_string()),
        ];
        if let Some(token) = continuation {
            query.push(("continuation".to_string(), token));
        }
        let response = self
            .send_request("GET", None, query, None, None)
            .await?;
        if response.status != 200 {
            return Err(backend_error(response.status, "list", &response.body));
        }
        parse_list_json(&self.container, prefix, &response.body)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;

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
            let mut guard = self.state.lock();
            guard.requests.push(request);
            guard
                .responses
                .pop_front()
                .unwrap_or_else(|| Ok(HttpResponse::new(200, Vec::new())))
        }
    }

    fn fixed_time() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2024-01-02T03:04:05Z")
            .unwrap()
            .with_timezone(&Utc)
    }

    fn base_config() -> StorageConfig {
        let mut config = StorageConfig::new(BackendKind::Adls);
        config.username = Some("acct".to_string());
        config.database = Some("filesystem".to_string());
        config.params.insert("auth_type".to_string(), "sas".to_string());
        config.params.insert("sas_token".to_string(), "sv=1&sig=abc".to_string());
        config
    }

    fn fixed_store(config: &StorageConfig, transport: Arc<dyn HttpTransport>) -> AdlsObjectStore {
        let mut store = AdlsObjectStore::from_config(config, transport).unwrap();
        store.now = Arc::new(fixed_time);
        store
    }

    #[test]
    fn config_supports_sas_key_and_client_credentials() {
        let (fake, _) = FakeTransport::new(Vec::new());
        let transport = fake as Arc<dyn HttpTransport>;
        let store = AdlsObjectStore::from_config(&base_config(), transport.clone()).unwrap();
        assert_eq!(store.endpoint, "https://acct.dfs.core.windows.net");

        let key = base64::engine::general_purpose::STANDARD.encode(b"secret-key");
        let mut key_config = base_config();
        key_config.params.insert("auth_type".to_string(), "key".to_string());
        key_config.params.insert("account_key".to_string(), key);
        assert!(AdlsObjectStore::from_config(&key_config, transport.clone()).is_ok());

        let mut client_config = base_config();
        client_config
            .params
            .insert("auth_type".to_string(), "client_credentials".to_string());
        client_config.params.insert("tenant_id".to_string(), "tenant".to_string());
        client_config.params.insert("client_id".to_string(), "id".to_string());
        client_config.params.insert("client_secret".to_string(), "secret".to_string());
        client_config
            .params
            .insert("login_endpoint".to_string(), "http://login".to_string());
        let store = AdlsObjectStore::from_config(&client_config, transport.clone()).unwrap();
        match &store.auth {
            AdlsAuth::ClientCredential { token_url, .. } => {
                assert_eq!(token_url, "http://login/oauth2/v2.0/token");
            }
            _ => panic!("expected client credentials"),
        }

        let mut no_auth = base_config();
        no_auth.params.remove("auth_type");
        no_auth.params.remove("sas_token");
        assert!(AdlsObjectStore::from_config(&no_auth, transport.clone()).is_err());

        let implicit_sas = {
            let mut config = base_config();
            config.params.remove("auth_type");
            config
        };
        assert!(AdlsObjectStore::from_config(&implicit_sas, transport.clone()).is_ok());

        for mutate in [
            |c: &mut StorageConfig| c.username = None,
            |c: &mut StorageConfig| c.database = None,
            |c: &mut StorageConfig| {
                c.params.insert("auth_type".to_string(), "unknown".to_string());
            },
            |c: &mut StorageConfig| {
                c.params.insert("auth_type".to_string(), "sas".to_string());
                c.params.remove("sas_token");
            },
            |c: &mut StorageConfig| {
                c.params.insert("auth_type".to_string(), "key".to_string());
            },
            |c: &mut StorageConfig| {
                c.params
                    .insert("auth_type".to_string(), "client_credentials".to_string());
            },
            |c: &mut StorageConfig| {
                c.params.insert("endpoint".to_string(), "not a url".to_string());
            },
        ] {
            let mut config = base_config();
            mutate(&mut config);
            assert!(AdlsObjectStore::from_config(&config, transport.clone()).is_err());
        }
    }

    #[test]
    fn shared_key_signature_and_query_encoding_are_deterministic() {
        let key = base64::engine::general_purpose::STANDARD.encode(b"secret-key");
        let headers = vec![
            ("x-ms-date".to_string(), "Tue, 02 Jan 2024 03:04:05 GMT".to_string()),
            ("x-ms-version".to_string(), ADLS_API_VERSION.to_string()),
            ("Content-Length".to_string(), "0".to_string()),
        ];
        let signature = shared_key_signature(
            "acct",
            &key,
            "PUT",
            "filesystem/key",
            &headers,
            &[
                ("resource".to_string(), "file".to_string()),
                ("b".to_string(), "2".to_string()),
            ],
        )
        .unwrap();
        assert!(!signature.is_empty());
        assert!(shared_key_signature("acct", "not-base64", "GET", "f", &[], &[]).is_err());
        assert_eq!(
            shared_key_signature("acct", &key, "GET", "filesystem/key", &[], &[
                ("z".to_string(), "1".to_string()),
                ("a".to_string(), "2".to_string()),
            ])
            .unwrap(),
            shared_key_signature("acct", &key, "GET", "filesystem/key", &[], &[
                ("a".to_string(), "2".to_string()),
                ("z".to_string(), "1".to_string()),
            ])
            .unwrap()
        );
        assert_eq!(
            query_string(&[
                ("b".to_string(), "x y".to_string()),
                ("a".to_string(), "1".to_string()),
            ]),
            "a=1&b=x%20y"
        );
    }

    #[tokio::test]
    async fn sas_requests_and_crud_operations() {
        let list_json = br#"{"paths":[
            {"name":"filesystem/topic/a.json","contentLength":"5","lastModified":"2024-01-01","etag":"e"},
            {"name":"filesystem/other/b.json","contentLength":3},
            {"bad":true}
        ],"continuation":"next"}"#;
        let list_json_end = br#"{"paths":[
            {"name":"filesystem/topic/a.json","contentLength":"5"}
        ],"continuation":""}"#;
        let (transport, state) = FakeTransport::new(vec![
            Ok(HttpResponse::new(201, Vec::new())),
            Ok(HttpResponse::new(202, Vec::new())),
            Ok(HttpResponse::new(200, Vec::new())),
            Ok(HttpResponse::new(200, b"{}".to_vec())),
            Ok(HttpResponse::new(404, Vec::new())),
            Ok(HttpResponse::new(202, Vec::new())),
            Ok(HttpResponse::new(404, Vec::new())),
            Ok(HttpResponse::new(200, list_json.to_vec())),
            Ok(HttpResponse::new(200, list_json_end.to_vec())),
            Ok(HttpResponse::new(202, Vec::new())),
            Ok(HttpResponse::new(500, b"boom".to_vec())),
        ]);
        let store = fixed_store(&base_config(), transport);
        store.put("topic/a.json", b"hello".to_vec()).await.unwrap();
        assert_eq!(store.get("topic/a.json").await.unwrap(), Some(b"{}".to_vec()));
        assert_eq!(store.get("missing").await.unwrap(), None);
        assert!(store.delete("topic/a.json").await.unwrap());
        assert!(!store.delete("missing").await.unwrap());
        let page = store.list("topic/", None, None).await.unwrap();
        assert_eq!(page.continuation.as_deref(), Some("next"));
        assert_eq!(page.objects.len(), 1);
        assert_eq!(page.objects[0].key, "topic/a.json");
        assert_eq!(page.objects[0].size, 5);
        assert_eq!(store.delete_prefix("topic/").await.unwrap(), 1);
        let error = store.list("topic/", None, None).await.unwrap_err();
        assert!(matches!(error, StorageError::Backend { retryable: true, .. }));
        {
            let guard = state.lock();
            assert_eq!(guard.requests.len(), 11);
            assert!(guard.requests[0].url.contains("resource=file"));
            assert!(guard.requests[0].url.ends_with("sv=1&sig=abc"));
            assert_eq!(guard.requests[1].method, "PATCH");
            assert_eq!(guard.requests[1].body.as_deref(), Some(b"hello".as_slice()));
            assert_eq!(guard.requests[2].method, "PATCH");
            assert!(guard.requests[2].url.contains("position=5"));
            assert_eq!(guard.requests[0].header_value("Content-Length"), Some("0"));
        }
    }

    #[tokio::test]
    async fn shared_key_requests_add_authorization_header() {
        let key = base64::engine::general_purpose::STANDARD.encode(b"secret-key");
        let mut config = base_config();
        config.params.insert("auth_type".to_string(), "key".to_string());
        config.params.insert("account_key".to_string(), key);
        let (transport, state) = FakeTransport::new(vec![Ok(HttpResponse::new(200, b"{}".to_vec()))]);
        let store = fixed_store(&config, transport);
        store.get("key").await.unwrap();
        {
            let guard = state.lock();
            assert!(guard.requests[0]
                .header_value("Authorization")
                .unwrap()
                .starts_with("SharedKey acct:"));
            assert_eq!(
                guard.requests[0].header_value("x-ms-version"),
                Some(ADLS_API_VERSION)
            );
        }
    }

    #[tokio::test]
    async fn client_credentials_fetches_and_caches_token() {
        let mut config = base_config();
        config.params.insert("auth_type".to_string(), "client_credentials".to_string());
        config.params.insert("tenant_id".to_string(), "tenant".to_string());
        config.params.insert("client_id".to_string(), "id".to_string());
        config.params.insert("client_secret".to_string(), "secret".to_string());
        config
            .params
            .insert("login_endpoint".to_string(), "http://login".to_string());
        let (transport, state) = FakeTransport::new(vec![
            Ok(HttpResponse::new(200, b"{\"access_token\":\"tok\",\"expires_in\":3600}".to_vec())),
            Ok(HttpResponse::new(200, b"{}".to_vec())),
            Ok(HttpResponse::new(200, b"{}".to_vec())),
        ]);
        let store = fixed_store(&config, transport);
        assert_eq!(store.access_token().await.unwrap(), "tok");
        store.get("a").await.unwrap();
        store.get("b").await.unwrap();
        {
            let guard = state.lock();
            assert_eq!(guard.requests.len(), 3);
            assert_eq!(guard.requests[0].url, "http://login/oauth2/v2.0/token");
            assert_eq!(guard.requests[1].header_value("Authorization"), Some("Bearer tok"));
            assert_eq!(guard.requests[2].header_value("Authorization"), Some("Bearer tok"));
        }

        let (transport, _) = FakeTransport::new(vec![
            Ok(HttpResponse::new(200, b"{}".to_vec())),
        ]);
        let store = fixed_store(&config, transport);
        assert!(store.access_token().await.is_err());

        let (transport, _) = FakeTransport::new(vec![
            Ok(HttpResponse::new(500, b"bad".to_vec())),
        ]);
        let store = fixed_store(&config, transport);
        assert!(store.access_token().await.is_err());
    }

    #[tokio::test]
    async fn put_cleanup_and_delete_prefix_loop() {
        let list_json = br#"{"paths":[{"name":"filesystem/topic/a.json"}],"continuation":""}"#;
        let (transport, state) = FakeTransport::new(vec![
            Ok(HttpResponse::new(201, Vec::new())),
            Ok(HttpResponse::new(400, b"append failed".to_vec())),
            Ok(HttpResponse::new(202, Vec::new())),
            Ok(HttpResponse::new(200, list_json.to_vec())),
            Ok(HttpResponse::new(202, Vec::new())),
        ]);
        let store = fixed_store(&base_config(), transport);
        let error = store.put("topic/a.json", b"x".to_vec()).await.unwrap_err();
        assert!(matches!(error, StorageError::Backend { .. }));
        let count = store.delete_prefix("topic/").await.unwrap();
        assert_eq!(count, 1);
        {
            let guard = state.lock();
            assert_eq!(guard.requests[2].method, "DELETE");
            assert_eq!(guard.requests[3].method, "GET");
            assert_eq!(guard.requests[4].method, "DELETE");
        }

        let (transport, _) = FakeTransport::new(vec![
            Ok(HttpResponse::new(201, Vec::new())),
            Ok(HttpResponse::new(202, Vec::new())),
            Ok(HttpResponse::new(500, b"flush failed".to_vec())),
            Ok(HttpResponse::new(202, Vec::new())),
        ]);
        let store = fixed_store(&base_config(), transport);
        assert!(store.put("k", b"x".to_vec()).await.is_err());

        let (transport, _) = FakeTransport::new(vec![
            Ok(HttpResponse::new(201, Vec::new())),
            Err("network".to_string()),
            Err("cleanup failed".to_string()),
        ]);
        let store = fixed_store(&base_config(), transport);
        assert!(matches!(
            store.put("k", b"x".to_vec()).await.unwrap_err(),
            StorageError::Connection { .. }
        ));
    }

    #[test]
    fn list_json_parser_handles_invalid_payloads() {
        assert!(parse_list_json("c", "", b"not json").is_err());
        let page = parse_list_json("c", "pre/", b"{\"paths\":\"bad\"}").unwrap();
        assert!(page.objects.is_empty());
        assert!(page.continuation.is_none());
    }
}
