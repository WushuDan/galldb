#![forbid(unsafe_code)]

#[cfg(feature = "sqlite")]
pub mod sqlite;

#[cfg(feature = "sqlite")]
pub use sqlite::SqliteTrunk;

#[cfg(any(feature = "postgres", feature = "mysql", feature = "mssql"))]
mod runtime;

#[cfg(feature = "postgres")]
pub mod postgres;

#[cfg(feature = "postgres")]
pub use postgres::PostgresTrunk;

#[cfg(feature = "mysql")]
pub mod mysql;

#[cfg(feature = "mysql")]
pub use mysql::MySqlTrunk;

#[cfg(feature = "mssql")]
pub mod mssql;

#[cfg(feature = "mssql")]
pub use mssql::MsSqlTrunk;

pub mod builder_ext;
pub mod native_index;

pub use builder_ext::RdbmsBuilderExt;
