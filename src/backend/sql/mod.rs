#![cfg_attr(
    not(any(feature = "backend-postgres", feature = "backend-mysql")),
    allow(dead_code)
)]

#[cfg(any(feature = "backend-postgres", feature = "backend-mysql", test))]
pub(crate) mod dialect;
#[cfg(any(feature = "backend-postgres", feature = "backend-mysql"))]
pub(crate) mod driver;
#[cfg(any(feature = "backend-postgres", feature = "backend-mysql", test))]
pub(crate) mod mysql;
#[cfg(any(feature = "backend-postgres", feature = "backend-mysql", test))]
pub(crate) mod postgres;
#[cfg(any(feature = "backend-postgres", feature = "backend-mysql", test))]
mod render;
#[cfg(any(feature = "backend-postgres", feature = "backend-mysql", test))]
pub(crate) mod statement;
#[cfg(any(feature = "backend-postgres", feature = "backend-mysql", test))]
pub(crate) mod storage;

#[cfg(feature = "backend-mysql")]
pub use driver::mysql::MySqlStorageFactory;
#[cfg(feature = "backend-postgres")]
pub use driver::postgres::PostgresStorageFactory;

#[cfg(test)]
mod storage_tests;
#[cfg(test)]
mod tests;
