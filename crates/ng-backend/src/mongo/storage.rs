use std::sync::Arc;

use async_trait::async_trait;
use futures::TryStreamExt;
use mongodb::bson::{Bson, Document, doc};
use mongodb::error::{ErrorKind, WriteFailure};
use mongodb::options::{ClientOptions, Credential, IndexOptions};
use mongodb::{Client, Collection, IndexModel};
use ng_model::{Page, Row};
use ng_storage::{
    BackendKind, Capability, CountRequest, Criteria, DeleteRequest, FindRequest, PageRequest,
    SchemaChange, Storage, StorageCapabilities, StorageConfig, StorageError, StorageFactory,
    StorageOps, TableRef, TableSpec, UpdateRequest, compute_page, page_offset,
    require_non_empty_criteria,
};

use super::codec::{document_to_row, row_to_document};
use super::compiler::{
    count_pipeline, count_pipeline_for_find, criteria_filter, exists_pipeline, find_pipeline,
};

fn invalid_config(message: impl Into<String>) -> StorageError {
    StorageError::backend(BackendKind::MongoDb, message.into(), false)
}

fn map_command_code(code: i32, message: &str) -> StorageError {
    if code == 11000 {
        return StorageError::Constraint {
            kind: ng_storage::ConstraintKind::Unique,
            constraint: None,
            message: message.to_string(),
        };
    }
    StorageError::Backend {
        backend: BackendKind::MongoDb,
        code: Some(code.to_string()),
        message: message.to_string(),
        retryable: false,
    }
}

fn map_mongo_error(error: mongodb::error::Error) -> StorageError {
    match *error.kind {
        ErrorKind::Command(command) => map_command_code(command.code, &command.message),
        ErrorKind::Write(WriteFailure::WriteError(write_error)) => {
            map_command_code(write_error.code, &write_error.message)
        }
        ErrorKind::Write(WriteFailure::WriteConcernError(write_error)) => {
            map_command_code(write_error.code, &write_error.message)
        }
        ErrorKind::InsertMany(insert_error) => {
            if let Some(first) = insert_error
                .write_errors
                .as_ref()
                .and_then(|errors| errors.first())
            {
                map_command_code(first.code, &first.message)
            } else if let Some(write_concern) = insert_error.write_concern_error.as_ref() {
                map_command_code(write_concern.code, &write_concern.message)
            } else {
                invalid_config("mongodb insert_many failed without write errors")
            }
        }
        ErrorKind::Io(error) => StorageError::Connection {
            backend: BackendKind::MongoDb,
            message: error.to_string(),
            retryable: true,
        },
        ErrorKind::ServerSelection { message, .. } => StorageError::Connection {
            backend: BackendKind::MongoDb,
            message,
            retryable: true,
        },
        ErrorKind::Authentication { message, .. } => StorageError::Backend {
            backend: BackendKind::MongoDb,
            code: None,
            message,
            retryable: false,
        },
        ErrorKind::InvalidArgument { message, .. } => invalid_config(message),
        ErrorKind::Bson(error) => StorageError::TypeConversion {
            column: None,
            message: error.to_string(),
        },
        other => invalid_config(other.to_string()),
    }
}

fn error_code(error: &mongodb::error::Error) -> Option<i32> {
    match &*error.kind {
        ErrorKind::Command(command) => Some(command.code),
        ErrorKind::Write(WriteFailure::WriteError(write_error)) => Some(write_error.code),
        ErrorKind::Write(WriteFailure::WriteConcernError(write_error)) => Some(write_error.code),
        _ => None,
    }
}

fn percent_encode(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.as_bytes() {
        if byte.is_ascii_alphanumeric() || matches!(*byte, b'-' | b'_' | b'.' | b'~') {
            encoded.push(*byte as char);
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    encoded
}

fn mapped_query(config: &StorageConfig) -> String {
    let mut query: Vec<(String, String)> = Vec::new();
    for (key, value) in &config.params {
        let mapped = match key.to_ascii_lowercase().as_str() {
            "replica_set" | "replicaset" => Some("replicaSet"),
            "auth_source" | "authsource" => Some("authSource"),
            "direct_connection" | "directconnection" => Some("directConnection"),
            "app_name" | "appname" => Some("appName"),
            "tls" | "ssl" => Some("tls"),
            "tls_allow_invalid_certificates" | "tlsallowinvalidcertificates" => {
                Some("tlsAllowInvalidCertificates")
            }
            "tls_ca_file" | "tlscafile" => Some("tlsCAFile"),
            "server_selection_timeout_ms" | "serverselectiontimeoutms" => {
                Some("serverSelectionTimeoutMS")
            }
            _ => None,
        };
        if let Some(mapped) = mapped {
            query.push((mapped.to_string(), value.clone()));
        }
    }
    if query.is_empty() {
        return String::new();
    }
    let pairs = query
        .into_iter()
        .map(|(key, value)| format!("{key}={}", percent_encode(&value)))
        .collect::<Vec<_>>()
        .join("&");
    format!("?{pairs}")
}

fn build_uri(config: &StorageConfig) -> Result<String, StorageError> {
    if let Some(url) = config.param("url") {
        let trimmed = url.trim();
        if !trimmed.is_empty() {
            let suffix = mapped_query(config);
            if suffix.is_empty() {
                return Ok(trimmed.to_string());
            }
            let separator = if trimmed.contains('?') { '&' } else { '?' };
            return Ok(format!("{trimmed}{separator}{}", suffix.trim_start_matches('?')));
        }
    }
    let host = config.host.as_deref().unwrap_or("localhost");
    let port = config
        .port
        .or_else(|| config.param("port").and_then(|value| value.parse().ok()))
        .unwrap_or(27017);
    let database = config
        .database
        .as_deref()
        .or_else(|| config.param("database"))
        .or_else(|| config.param("dbname"))
        .ok_or_else(|| invalid_config("mongodb database name is not configured"))?;
    let mut uri = String::from("mongodb://");
    let username = config
        .username
        .as_deref()
        .or_else(|| config.param("username"));
    if let Some(username) = username.filter(|value| !value.is_empty()) {
        uri.push_str(&percent_encode(username));
        let password = config
            .password
            .clone()
            .or_else(|| config.param("password").map(str::to_string))
            .unwrap_or_default();
        if !password.is_empty() {
            uri.push(':');
            uri.push_str(&percent_encode(&password));
        }
        uri.push('@');
    }
    uri.push_str(host);
    uri.push(':');
    uri.push_str(&port.to_string());
    uri.push('/');
    uri.push_str(&percent_encode(database));
    uri.push_str(&mapped_query(config));
    Ok(uri)
}

async fn build_client_options(config: &StorageConfig) -> Result<(ClientOptions, String), StorageError> {
    let uri = build_uri(config)?;
    let mut options = ClientOptions::parse(&uri)
        .await
        .map_err(|error| invalid_config(format!("invalid mongodb url: {error}")))?;
    if options.app_name.is_none() {
        options.app_name = Some("ng".to_string());
    }
    let database = config
        .database
        .clone()
        .or_else(|| config.param("database").map(str::to_string))
        .or_else(|| config.param("dbname").map(str::to_string))
        .or_else(|| options.default_database.clone())
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| invalid_config("mongodb database name is not configured"))?;
    options.default_database = Some(database.clone());
    if config.username.is_some() || config.password.is_some() || config.param("username").is_some() {
        let username = config
            .username
            .clone()
            .or_else(|| config.param("username").map(str::to_string));
        let password = config
            .password
            .clone()
            .or_else(|| config.param("password").map(str::to_string));
        let mut credential = Credential::default();
        credential.username = username;
        credential.password = password;
        credential.source = config
            .param("auth_source")
            .or_else(|| config.param("authsource"))
            .map(str::to_string);
        options.credential = Some(credential);
    }
    Ok((options, database))
}

fn selection_capabilities() -> StorageCapabilities {
    StorageCapabilities::new(BackendKind::MongoDb).with_all([
        Capability::SchemaCreate,
        Capability::SchemaAlter,
        Capability::SchemaDrop,
        Capability::SchemaTruncate,
        Capability::Distinct,
        Capability::Projection,
        Capability::GroupBy,
        Capability::AggregateCount,
        Capability::AggregateCountDistinct,
        Capability::AggregateSum,
        Capability::AggregateAvg,
        Capability::AggregateMax,
        Capability::AggregateMin,
        Capability::CriteriaIn,
        Capability::CriteriaLike,
        Capability::CriteriaComputedArithmetic,
        Capability::CriteriaComputedDate,
        Capability::CriteriaComputedCase,
        Capability::SortMultiple,
        Capability::OffsetPagination,
        Capability::BatchInsert,
        Capability::NativeJson,
    ])
}

fn index_name(table: &TableRef, name: Option<&str>, unique: bool, position: usize) -> String {
    if let Some(name) = name {
        return name.to_string();
    }
    let prefix = if unique { "u" } else { "i" };
    format!("{prefix}_{}_{}", table.name, position + 1)
}

fn index_model(name: &str, columns: &[String], unique: bool) -> IndexModel {
    let mut keys = Document::new();
    for column in columns {
        keys.insert(column.clone(), 1);
    }
    let options = IndexOptions::builder()
        .name(name.to_string())
        .unique(unique)
        .build();
    IndexModel::builder().keys(keys).options(options).build()
}

fn table_index_models(table: &TableSpec) -> Vec<IndexModel> {
    let mut models = Vec::new();
    if !table.primary_key.is_empty() {
        models.push(index_model(
            &format!("pk_{}", table.table.name),
            &table.primary_key,
            true,
        ));
    }
    for (position, index) in table.indexes.iter().enumerate() {
        let name = index_name(&table.table, index.name.as_deref(), index.unique, position);
        models.push(index_model(
            &name,
            &index.columns,
            index.unique,
        ));
    }
    models
}

fn extract_count(document: Option<&Document>) -> Result<u64, StorageError> {
    let document = document.ok_or_else(|| invalid_config("mongodb count returned no row"))?;
    let value = document
        .get("__ng_count")
        .or_else(|| document.values().next())
        .ok_or_else(|| invalid_config("mongodb count row is empty"))?;
    let count = match value {
        Bson::Int32(value) => u64::try_from(*value).ok(),
        Bson::Int64(value) => u64::try_from(*value).ok(),
        Bson::Double(value) if value.is_finite() && *value >= 0.0 => Some(*value as u64),
        Bson::Decimal128(value) => value
            .to_string()
            .parse::<u64>()
            .ok(),
        _ => None,
    };
    count.ok_or_else(|| StorageError::TypeConversion {
        column: Some("__ng_count".to_string()),
        message: format!("value[{value}] is not a count"),
    })
}

pub(crate) struct MongoStorage {
    client: Client,
    database: String,
}

impl MongoStorage {
    pub async fn from_config(config: &StorageConfig) -> Result<Self, StorageError> {
        let (options, database) = build_client_options(config).await?;
        let client = Client::with_options(options).map_err(map_mongo_error)?;
        Ok(Self { client, database })
    }

    fn collection(&self, table: &TableRef) -> Collection<Document> {
        self.client.database(&self.database).collection(&table.name)
    }

    async fn run_pipeline(
        &self,
        table: &TableRef,
        pipeline: Vec<Document>,
    ) -> Result<Vec<Document>, StorageError> {
        let collection = self.collection(table);
        if pipeline.is_empty() {
            let cursor = collection
                .find(Document::new())
                .await
                .map_err(map_mongo_error)?;
            return cursor.try_collect().await.map_err(map_mongo_error);
        }
        let cursor = collection
            .aggregate(pipeline)
            .await
            .map_err(map_mongo_error)?;
        cursor.try_collect().await.map_err(map_mongo_error)
    }

    async fn find_documents(&self, request: &FindRequest) -> Result<Vec<Document>, StorageError> {
        if request.limit == Some(0) {
            return Ok(Vec::new());
        }
        let pipeline = find_pipeline(request)?;
        self.run_pipeline(&request.table, pipeline).await
    }

    async fn count_documents(&self, request: &FindRequest) -> Result<u64, StorageError> {
        let pipeline = if request.selection == ng_storage::Selection::All
            && !request.distinct
            && request.criteria.is_empty()
        {
            count_pipeline(&Criteria::empty())?
        } else {
            count_pipeline_for_find(request)?
        };
        let documents = self.run_pipeline(&request.table, pipeline).await?;
        extract_count(documents.first())
    }
}

#[async_trait]
impl StorageOps for MongoStorage {
    async fn find(&self, request: &FindRequest) -> Result<Vec<Row>, StorageError> {
        let documents = self.find_documents(request).await?;
        documents.iter().map(document_to_row).collect()
    }

    async fn find_one(&self, request: &FindRequest) -> Result<Option<Row>, StorageError> {
        let mut request = request.clone();
        request.limit = Some(request.limit.unwrap_or(2).min(2));
        let documents = self.find_documents(&request).await?;
        match documents.len() {
            0 => Ok(None),
            1 => documents
                .first()
                .map(document_to_row)
                .transpose(),
            found => Err(StorageError::TooManyRows {
                table: request.table.name,
                found,
            }),
        }
    }

    async fn page(&self, request: &PageRequest) -> Result<Page<Row>, StorageError> {
        request.pageable.validate()?;
        let item_count = self.count_documents(&request.query).await?;
        if item_count == 0 {
            return Ok(Page::empty(request.pageable.page_size));
        }
        let (page_number, page_count) = compute_page(
            item_count,
            request.pageable.page_size,
            request.pageable.page_number,
        );
        let mut query = request.query.clone();
        query.limit = Some(request.pageable.page_size as u32);
        query.offset = Some(page_offset(request.pageable.page_size, page_number) as u32);
        let documents = self.find_documents(&query).await?;
        let data = documents
            .iter()
            .map(document_to_row)
            .collect::<Result<Vec<_>, StorageError>>()?;
        Ok(Page {
            data,
            page_number,
            page_size: request.pageable.page_size,
            item_count,
            page_count,
        })
    }

    async fn count(&self, request: &CountRequest) -> Result<u64, StorageError> {
        let pipeline = count_pipeline(&request.criteria)?;
        let documents = self.run_pipeline(&request.table, pipeline).await?;
        extract_count(documents.first())
    }

    async fn exists(&self, table: &TableRef, criteria: &Criteria) -> Result<bool, StorageError> {
        let pipeline = exists_pipeline(criteria)?;
        let documents = self.run_pipeline(table, pipeline).await?;
        Ok(!documents.is_empty())
    }

    async fn insert(&self, table: &TableRef, row: &Row) -> Result<(), StorageError> {
        let document = row_to_document(row)?;
        self.collection(table)
            .insert_one(document)
            .await
            .map_err(map_mongo_error)?;
        Ok(())
    }

    async fn insert_many(&self, table: &TableRef, rows: &[Row]) -> Result<u64, StorageError> {
        if rows.is_empty() {
            return Ok(0);
        }
        let documents = rows
            .iter()
            .map(row_to_document)
            .collect::<Result<Vec<_>, StorageError>>()?;
        let result = self
            .collection(table)
            .insert_many(documents)
            .await
            .map_err(map_mongo_error)?;
        Ok(result.inserted_ids.len() as u64)
    }

    async fn update(&self, request: &UpdateRequest) -> Result<u64, StorageError> {
        require_non_empty_criteria(&request.criteria, "update")?;
        if request.values.is_empty() {
            return Err(StorageError::invalid_criteria(
                "update requires at least one column",
            ));
        }
        let filter = criteria_filter(&request.criteria)?;
        let values = row_to_document(&request.values)?;
        let update = doc! { "$set": values };
        let result = self
            .collection(&request.table)
            .update_many(filter, update)
            .await
            .map_err(map_mongo_error)?;
        Ok(result.matched_count)
    }

    async fn delete(&self, request: &DeleteRequest) -> Result<u64, StorageError> {
        require_non_empty_criteria(&request.criteria, "delete")?;
        let filter = criteria_filter(&request.criteria)?;
        let result = self
            .collection(&request.table)
            .delete_many(filter)
            .await
            .map_err(map_mongo_error)?;
        Ok(result.deleted_count)
    }
}

#[async_trait]
impl Storage for MongoStorage {
    fn capabilities(&self) -> StorageCapabilities {
        selection_capabilities()
    }

    async fn begin(&self) -> Result<Box<dyn ng_storage::StorageSession>, StorageError> {
        Err(StorageError::unsupported(
            BackendKind::MongoDb,
            Capability::Transactions,
        ))
    }

    async fn apply_schema(&self, change: &SchemaChange) -> Result<(), StorageError> {
        match change {
            SchemaChange::CreateTable { table } => {
                let database = self.client.database(&self.database);
                match database.create_collection(&table.table.name).await {
                    Ok(_) => {}
                    Err(error) => {
                        if error_code(&error) != Some(48) {
                            return Err(map_mongo_error(error));
                        }
                    }
                }
                let collection = self.collection(&table.table);
                for model in table_index_models(table) {
                    collection
                        .create_index(model)
                        .await
                        .map_err(map_mongo_error)?;
                }
                Ok(())
            }
            SchemaChange::AlterTable { .. } => Ok(()),
            SchemaChange::DropTable { table } => {
                match self.collection(table).drop().await {
                    Ok(_) => Ok(()),
                    Err(error) if error_code(&error) == Some(26) => Ok(()),
                    Err(error) => Err(map_mongo_error(error)),
                }
            }
            SchemaChange::CreateIndex { table, index } => {
                let name = index_name(table, index.name.as_deref(), index.unique, 0);
                let model = index_model(&name, &index.columns, index.unique);
                self.collection(table)
                    .create_index(model)
                    .await
                    .map_err(map_mongo_error)?;
                Ok(())
            }
            SchemaChange::DropIndex { table, name } => {
                match self.collection(table).drop_index(name).await {
                    Ok(_) => Ok(()),
                    Err(error) if error_code(&error) == Some(27) => Ok(()),
                    Err(error) => Err(map_mongo_error(error)),
                }
            }
        }
    }

    async fn truncate(&self, table: &TableRef) -> Result<(), StorageError> {
        self.collection(table)
            .delete_many(Document::new())
            .await
            .map_err(map_mongo_error)?;
        Ok(())
    }

    async fn health_check(&self) -> Result<(), StorageError> {
        self.client
            .database("admin")
            .run_command(doc! { "ping": 1 })
            .await
            .map_err(map_mongo_error)?;
        Ok(())
    }
}

pub struct MongoStorageFactory;

#[async_trait]
impl StorageFactory for MongoStorageFactory {
    fn backend(&self) -> BackendKind {
        BackendKind::MongoDb
    }

    async fn create(&self, config: &StorageConfig) -> Result<Arc<dyn Storage>, StorageError> {
        Ok(Arc::new(MongoStorage::from_config(config).await?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_mapping_covers_codes_and_kinds() {
        let unique = map_command_code(11000, "dup");
        assert!(matches!(
            unique,
            StorageError::Constraint {
                kind: ng_storage::ConstraintKind::Unique,
                ..
            }
        ));
        let other = map_command_code(13, "auth");
        assert!(matches!(
            other,
            StorageError::Backend {
                backend: BackendKind::MongoDb,
                code: Some(ref code),
                retryable: false,
                ..
            } if code == "13"
        ));

    }

    #[tokio::test]
    async fn uri_building_covers_fields_url_and_params() {
        let mut config = StorageConfig::new(BackendKind::MongoDb);
        config.host = Some("db.local".to_string());
        config.port = Some(27018);
        config.database = Some("sample".to_string());
        config.username = Some("user@name".to_string());
        config.password = Some("p@ss".to_string());
        config
            .params
            .insert("replica_set".to_string(), "rs0".to_string());
        config.params.insert("auth_source".to_string(), "admin".to_string());
        config.params.insert("ssl".to_string(), "true".to_string());
        config.params.insert("app_name".to_string(), "my app".to_string());
        config.params.insert("unknown".to_string(), "ignored".to_string());
        let uri = build_uri(&config).unwrap();
        assert!(uri.starts_with("mongodb://user%40name:p%40ss@db.local:27018/sample?"));
        assert!(uri.contains("replicaSet=rs0"));
        assert!(uri.contains("authSource=admin"));
        assert!(uri.contains("tls=true"));
        assert!(uri.contains("appName=my%20app"));
        let (options, database) = build_client_options(&config).await.unwrap();
        assert_eq!(database, "sample");
        assert!(options.credential.is_some());

        let mut url_config = StorageConfig::new(BackendKind::MongoDb);
        url_config
            .params
            .insert("url".to_string(), "mongodb://localhost:27017/from_url".to_string());
        let uri = build_uri(&url_config).unwrap();
        assert_eq!(uri, "mongodb://localhost:27017/from_url");
        let (_, database) = build_client_options(&url_config).await.unwrap();
        assert_eq!(database, "from_url");

        let mut no_db = StorageConfig::new(BackendKind::MongoDb);
        no_db.params.insert("url".to_string(), "mongodb://localhost:27017".to_string());
        assert!(build_client_options(&no_db).await.is_err());

        let mut missing_db = StorageConfig::new(BackendKind::MongoDb);
        missing_db.host = Some("localhost".to_string());
        assert!(build_uri(&missing_db).is_err());

        let valid = StorageConfig::new(BackendKind::MongoDb);
        assert!(build_uri(&valid).is_err());

        let mut blank_url = StorageConfig::new(BackendKind::MongoDb);
        blank_url.database = Some("db".to_string());
        blank_url.params.insert("url".to_string(), "  ".to_string());
        assert!(build_uri(&blank_url).unwrap().starts_with("mongodb://localhost:27017/db"));
    }

    #[test]
    fn index_models_cover_primary_and_named_indexes() {
        let table = TableRef::new("items");
        let spec = TableSpec::new(
            table.clone(),
            Vec::new(),
        )
        .primary_key(vec!["id".to_string()])
        .indexes(vec![
            ng_storage::IndexSpec::new(None, vec!["a".to_string()], true),
            ng_storage::IndexSpec::new(Some("named".to_string()), vec!["b".to_string()], false),
        ]);
        let models = table_index_models(&spec);
        assert_eq!(models.len(), 3);
        assert_eq!(
            models[0].options.as_ref().and_then(|options| options.name.as_deref()),
            Some("pk_items")
        );
        assert_eq!(
            models[1].options.as_ref().and_then(|options| options.name.as_deref()),
            Some("u_items_1")
        );
        assert_eq!(
            models[2].options.as_ref().and_then(|options| options.name.as_deref()),
            Some("named")
        );
    }

    #[test]
    fn extract_count_covers_supported_bson_counts() {
        assert_eq!(
            extract_count(Some(&doc! { "__ng_count": 5i32 })).unwrap(),
            5
        );
        assert_eq!(
            extract_count(Some(&doc! { "__ng_count": 6i64 })).unwrap(),
            6
        );
        assert_eq!(
            extract_count(Some(&doc! { "__ng_count": 7.0 })).unwrap(),
            7
        );
        assert_eq!(
            extract_count(Some(&doc! { "__ng_count": "8".parse::<mongodb::bson::Decimal128>().unwrap() })).unwrap(),
            8
        );
        assert!(extract_count(None).is_err());
        assert!(extract_count(Some(&Document::new())).is_err());
        assert!(extract_count(Some(&doc! { "__ng_count": "bad" })).is_err());
    }

    #[test]
    fn capabilities_reflect_supported_features() {
        let capabilities = selection_capabilities();
        assert_eq!(capabilities.backend, BackendKind::MongoDb);
        assert!(capabilities.supports(Capability::SchemaCreate));
        assert!(capabilities.supports(Capability::NativeJson));
        assert!(!capabilities.supports(Capability::Transactions));
        assert!(!capabilities.supports(Capability::RowLock));
        assert!(!capabilities.supports(Capability::SchemaReflect));
    }

    #[tokio::test]
    async fn storage_rejects_unsupported_transactions_and_reports_errors() {
        let mut config = StorageConfig::new(BackendKind::MongoDb);
        config.params.insert(
            "url".to_string(),
            "mongodb://invalid:invalid@127.0.0.1:1/none".to_string(),
        );
        config.params.insert("server_selection_timeout_ms".to_string(), "50".to_string());
        let factory = MongoStorageFactory;
        assert_eq!(factory.backend(), BackendKind::MongoDb);
        let storage = factory.create(&config).await.unwrap();
        let error = storage.begin().await.map(|_| ()).unwrap_err();
        assert!(matches!(
            error,
            StorageError::UnsupportedCapability {
                capability: Capability::Transactions,
                ..
            }
        ));
        let error = storage.health_check().await.unwrap_err();
        assert!(matches!(
            error,
            StorageError::Connection { .. } | StorageError::Backend { .. }
        ));
    }
}
