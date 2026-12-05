//! A PostgreSQL endpoint for Lakeserve: the frontend/backend protocol, version 3, over which
//! `psql`, drivers, ORMs and BI tools run SQL in Lakeserve's sessions.
//!
//! Each connection is a Lakeserve session. Its statements run through the same server as Spark
//! Connect and HTTP, with the same admission, memory governor and password, after a rewrite of
//! PostgreSQL's SQL into Lakeserve's Spark SQL. Queries of the system catalogs (`pg_catalog`
//! and `information_schema`) are answered from Lakeserve's catalog.

mod auth;
mod catalog;
mod connection;
mod error;
mod lexer;
mod origins;
mod protocol;
mod query;
mod session;
pub mod tls;
mod translate;
mod types;

pub use connection::{PasswordAuth, PgEndpoint, endpoint, serve};
