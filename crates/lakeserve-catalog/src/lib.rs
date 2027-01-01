//! The catalogs of a session: the [`provider::CatalogProvider`] trait that each catalog
//! implements, the [`manager::CatalogManager`] that resolves names across a session's catalogs and
//! temporary views, and the [`command::CatalogCommand`]s that DDL and catalog statements run as.

pub mod command;
pub mod create_statement;
pub mod credentials;
pub mod error;
pub mod lakehouse;
pub mod manager;
pub mod provider;
pub mod publication;
pub mod session_variable;
mod statement_rows;
mod table_changes;
pub mod table_state;
pub mod temp_view;
pub mod utils;
