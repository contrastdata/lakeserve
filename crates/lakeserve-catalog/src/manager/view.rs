use lakeserve_common::spec::ViewSchemaMode;
use lakeserve_common_datafusion::catalog::{TableKind, TableStatus};
use serde::{Deserialize, Serialize};

use crate::error::{CatalogError, CatalogResult};
use crate::manager::CatalogManager;
use crate::provider::{
    CreateTemporaryViewOptions, CreateViewColumnOptions, CreateViewOptions,
    DropTemporaryViewOptions, DropViewOptions,
};
use crate::utils::match_pattern;

/// A change of a view that leaves its query as it is.
#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub enum ViewChange {
    Rename(Vec<String>),
    SetProperties(Vec<(String, String)>),
    UnsetProperties(Vec<String>),
    SetSchemaMode(ViewSchemaMode),
}

impl ViewChange {
    /// The statement that makes the change, as errors name it.
    fn statement(&self) -> &'static str {
        match self {
            Self::Rename(_) => "ALTER VIEW",
            Self::SetProperties(_) => "ALTER VIEW ... SET TBLPROPERTIES",
            Self::UnsetProperties(_) => "ALTER VIEW ... UNSET TBLPROPERTIES",
            Self::SetSchemaMode(_) => "ALTER VIEW ... WITH SCHEMA",
        }
    }
}

impl CatalogManager {
    pub async fn list_global_temporary_views(
        &self,
        pattern: Option<&str>,
    ) -> CatalogResult<Vec<TableStatus>> {
        let database = self.state()?.global_temporary_database.clone();
        let views = self
            .global_temporary_views
            .list_views(pattern)?
            .into_iter()
            .map(|(name, view)| TableStatus {
                catalog: None,
                database: database.clone().into(),
                name,
                kind: TableKind::GlobalTemporaryView {
                    plan: view.plan().clone(),
                    columns: view.columns().to_vec(),
                    comment: view.comment().clone(),
                    properties: view.properties().to_vec(),
                    source: view.source().clone(),
                },
            })
            .collect();
        Ok(views)
    }

    pub async fn list_temporary_views(
        &self,
        pattern: Option<&str>,
    ) -> CatalogResult<Vec<TableStatus>> {
        let views = self
            .temporary_views
            .list_views(pattern)?
            .into_iter()
            .map(|(name, view)| TableStatus {
                catalog: None,
                database: vec![],
                name,
                kind: TableKind::TemporaryView {
                    plan: view.plan().clone(),
                    columns: view.columns().to_vec(),
                    comment: view.comment().clone(),
                    properties: view.properties().to_vec(),
                    source: view.source().clone(),
                },
            })
            .collect();
        Ok(views)
    }

    pub async fn list_views<T: AsRef<str>>(
        &self,
        database: &[T],
        pattern: Option<&str>,
    ) -> CatalogResult<Vec<TableStatus>> {
        let (provider, database) = if database.is_empty() {
            self.resolve_default_database()?
        } else {
            self.resolve_database(database)?
        };
        Ok(provider
            .list_views(&database)
            .await?
            .into_iter()
            .filter(|x| match_pattern(&x.name, pattern))
            .collect())
    }

    pub async fn list_views_and_temporary_views<T: AsRef<str>>(
        &self,
        database: &[T],
        pattern: Option<&str>,
    ) -> CatalogResult<Vec<TableStatus>> {
        // See `list_tables_and_views()` for how the (global) temporary views are handled.
        let mut output = if self.state()?.is_global_temporary_view_database(database) {
            self.list_global_temporary_views(pattern).await?
        } else {
            // Catalogs like OneLake and open-source Unity return NotSupported here;
            // treat that as "no views" so ListViews keeps working on those catalogs.
            match self.list_views(database, pattern).await {
                Ok(v) => v,
                Err(CatalogError::NotSupported(_)) => vec![],
                Err(e) => return Err(e),
            }
        };
        output.extend(self.list_temporary_views(pattern).await?);
        Ok(output)
    }

    pub async fn drop_global_temporary_view(
        &self,
        view: &str,
        options: DropTemporaryViewOptions,
    ) -> CatalogResult<bool> {
        let DropTemporaryViewOptions { if_exists } = options;
        self.global_temporary_views.drop_view(view, if_exists)
    }

    pub async fn drop_temporary_view(
        &self,
        view: &str,
        options: DropTemporaryViewOptions,
    ) -> CatalogResult<bool> {
        let DropTemporaryViewOptions { if_exists } = options;
        self.temporary_views.drop_view(view, if_exists)
    }

    pub async fn drop_maybe_temporary_view<T: AsRef<str>>(
        &self,
        view: &[T],
        options: DropViewOptions,
    ) -> CatalogResult<()> {
        if let [name] = view {
            match self.temporary_views.drop_view(name.as_ref(), false) {
                Ok(_) => return Ok(()),
                Err(CatalogError::NotFound(_, _)) => {}
                Err(e) => return Err(e),
            }
        }
        if let [x @ .., name] = view
            && self.state()?.is_global_temporary_view_database(x)
        {
            match self.global_temporary_views.drop_view(name.as_ref(), false) {
                Ok(_) => return Ok(()),
                Err(CatalogError::NotFound(_, _)) => {}
                Err(e) => return Err(e),
            }
        }
        self.drop_view(view, options).await
    }

    pub async fn drop_view<T: AsRef<str>>(
        &self,
        view: &[T],
        options: DropViewOptions,
    ) -> CatalogResult<()> {
        let (provider, database, view) = self.resolve_object(view)?;
        provider.drop_view(&database, &view, options).await
    }

    pub async fn create_global_temporary_view(
        &self,
        view: &str,
        options: CreateTemporaryViewOptions,
    ) -> CatalogResult<()> {
        self.global_temporary_views.create_view(view, options)
    }

    pub async fn create_temporary_view(
        &self,
        view: &str,
        options: CreateTemporaryViewOptions,
    ) -> CatalogResult<()> {
        self.temporary_views.create_view(view, options)
    }

    pub async fn get_global_temporary_view(&self, name: &str) -> CatalogResult<TableStatus> {
        let view = self.global_temporary_views.get_view(name)?;
        let database = self.state()?.global_temporary_database.clone();
        Ok(TableStatus {
            catalog: None,
            database: database.into(),
            name: name.to_string(),
            kind: TableKind::GlobalTemporaryView {
                plan: view.plan().clone(),
                columns: view.columns().to_vec(),
                comment: view.comment().clone(),
                properties: view.properties().to_vec(),
                source: view.source().clone(),
            },
        })
    }

    pub async fn get_temporary_view(&self, name: &str) -> CatalogResult<TableStatus> {
        let view = self.temporary_views.get_view(name)?;
        Ok(TableStatus {
            catalog: None,
            database: vec![],
            name: name.to_string(),
            kind: TableKind::TemporaryView {
                plan: view.plan().clone(),
                columns: view.columns().to_vec(),
                comment: view.comment().clone(),
                properties: view.properties().to_vec(),
                source: view.source().clone(),
            },
        })
    }

    /// Changes a view but not its query. Only a permanent one has properties that can change.
    pub async fn alter_view<T: AsRef<str>>(
        &self,
        view: &[T],
        change: ViewChange,
    ) -> CatalogResult<()> {
        let status = self.get_table_or_view(view).await?;
        let quoted_name = status.quoted_name();
        let (columns, definition, comment, mut properties, mut origin) = match status.kind {
            TableKind::Table { .. } => {
                return Err(CatalogError::expect_view(change.statement(), &status, true));
            }
            kind @ (TableKind::TemporaryView { .. } | TableKind::GlobalTemporaryView { .. }) => {
                let ViewChange::Rename(to) = change else {
                    return Err(CatalogError::condition(
                        "EXPECT_PERMANENT_VIEW_NOT_TEMP",
                        &[
                            ("operation", change.statement()),
                            ("viewName", &quoted_name),
                        ],
                    ));
                };
                let [.., to] = to.as_slice() else {
                    return Err(CatalogError::InvalidArgument(
                        "a view needs a name".to_string(),
                    ));
                };
                let views = match kind {
                    TableKind::GlobalTemporaryView { .. } => &self.global_temporary_views,
                    _ => &self.temporary_views,
                };
                return views.rename_view(&status.name, to);
            }
            TableKind::View {
                columns,
                definition,
                comment,
                properties,
                origin,
            } => (columns, definition, comment, properties, origin),
        };
        let mut renamed = None;
        match change {
            ViewChange::Rename(to) => renamed = Some(to),
            ViewChange::SetProperties(set) => {
                properties.retain(|(key, _)| !set.iter().any(|(x, _)| x == key));
                properties.extend(set);
            }
            ViewChange::UnsetProperties(keys) => properties.retain(|(key, _)| !keys.contains(key)),
            ViewChange::SetSchemaMode(mode) => origin.schema_mode = mode,
        }
        let columns = columns.into_iter().map(|column| CreateViewColumnOptions {
            name: column.name,
            data_type: column.data_type,
            type_metadata: column.type_metadata,
            nullable: column.nullable,
            comment: column.comment,
        });
        let options = CreateViewOptions {
            columns: columns.collect(),
            definition,
            if_not_exists: false,
            replace: renamed.is_none(),
            comment,
            properties,
            origin,
        };
        match renamed {
            None => {
                self.create_view(view, options).await?;
            }
            // Under its new name before it loses the old one, so that no failure loses the view.
            Some(to) => {
                // A name alone stays in the view's database, rather than move to the session's.
                let to = match to.as_slice() {
                    [name] => {
                        let mut to: Vec<_> = status.catalog.into_iter().collect();
                        to.extend(status.database);
                        to.push(name.clone());
                        to
                    }
                    _ => to,
                };
                self.create_view(&to, options).await?;
                self.drop_view(view, DropViewOptions { if_exists: false })
                    .await?;
            }
        }
        Ok(())
    }

    pub async fn create_view<T: AsRef<str>>(
        &self,
        view: &[T],
        options: CreateViewOptions,
    ) -> CatalogResult<TableStatus> {
        let (provider, database, view) = self.resolve_object(view)?;
        provider.create_view(&database, &view, options).await
    }

    pub async fn get_view<T: AsRef<str>>(&self, view: &[T]) -> CatalogResult<TableStatus> {
        let (provider, database, view) = self.resolve_object(view)?;
        provider.get_view(&database, &view).await
    }
}
