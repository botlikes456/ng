#![cfg_attr(
    not(any(feature = "backend-postgres", feature = "backend-mysql", feature = "backend-mssql")),
    allow(dead_code)
)]

#[cfg(any(feature = "backend-postgres", feature = "backend-mysql", feature = "backend-mssql", test))]
pub(crate) mod dialect;
#[cfg(any(feature = "backend-postgres", feature = "backend-mysql", feature = "backend-mssql"))]
pub(crate) mod driver;
#[cfg(any(feature = "backend-mysql", test))]
pub(crate) mod mysql;
#[cfg(any(feature = "backend-mssql", test))]
pub(crate) mod mssql;
#[cfg(any(feature = "backend-postgres", test))]
pub(crate) mod postgres;
#[cfg(any(feature = "backend-postgres", feature = "backend-mysql", feature = "backend-mssql", test))]
mod render;
#[cfg(any(feature = "backend-postgres", feature = "backend-mysql", feature = "backend-mssql", test))]
pub(crate) mod statement;
#[cfg(any(feature = "backend-postgres", feature = "backend-mysql", feature = "backend-mssql", test))]
pub(crate) mod storage;

#[cfg(feature = "backend-mysql")]
pub use driver::mysql::MySqlStorageFactory;
#[cfg(feature = "backend-mssql")]
pub use driver::mssql::MsSqlStorageFactory;
#[cfg(feature = "backend-postgres")]
pub use driver::postgres::PostgresStorageFactory;

#[cfg(test)]
mod mssql_tests;
#[cfg(test)]
mod storage_tests;
#[cfg(test)]
mod tests;
