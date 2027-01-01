use std::collections::HashMap;
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};

use lakeserve_common_datafusion::catalog::{TableColumnStatus, TemporaryViewSource, ViewPlan};
use lakeserve_common_datafusion::column_metadata::{column_comment, output_fields};
use lakeserve_common_datafusion::type_metadata::TypeMetadata;

use crate::error::{CatalogError, CatalogObject, CatalogResult};
use crate::provider::CreateTemporaryViewOptions;
use crate::utils::match_pattern;

#[derive(Debug, Clone)]
pub struct TemporaryView {
    plan: ViewPlan,
    columns: Vec<TableColumnStatus>,
    comment: Option<String>,
    properties: Vec<(String, String)>,
    source: Option<TemporaryViewSource>,
}

impl TemporaryView {
    pub fn plan(&self) -> &ViewPlan {
        &self.plan
    }

    pub fn columns(&self) -> &[TableColumnStatus] {
        &self.columns
    }

    pub fn comment(&self) -> &Option<String> {
        &self.comment
    }

    pub fn properties(&self) -> &[(String, String)] {
        &self.properties
    }

    pub fn source(&self) -> &Option<TemporaryViewSource> {
        &self.source
    }
}

#[derive(Debug)]
pub struct TemporaryViewManager {
    /// The views by name in lower case, as Spark keeps them: names differ in more than case.
    views: RwLock<HashMap<String, Arc<TemporaryView>>>,
}

impl Default for TemporaryViewManager {
    fn default() -> Self {
        Self::new()
    }
}

impl TemporaryViewManager {
    pub fn new() -> Self {
        TemporaryViewManager {
            views: RwLock::new(HashMap::new()),
        }
    }

    fn read(&self) -> CatalogResult<RwLockReadGuard<'_, HashMap<String, Arc<TemporaryView>>>> {
        self.views
            .read()
            .map_err(|e| CatalogError::Internal(e.to_string()))
    }

    fn write(&self) -> CatalogResult<RwLockWriteGuard<'_, HashMap<String, Arc<TemporaryView>>>> {
        self.views
            .write()
            .map_err(|e| CatalogError::Internal(e.to_string()))
    }

    pub fn create_view(
        &self,
        name: &str,
        options: CreateTemporaryViewOptions,
    ) -> CatalogResult<()> {
        let name = name.to_lowercase();
        let CreateTemporaryViewOptions {
            input,
            if_not_exists,
            replace,
            comment,
            properties,
            source,
        } = options;
        let mut views = self.write()?;
        if views.contains_key(&name) {
            if if_not_exists {
                return Ok(());
            } else if !replace {
                return Err(CatalogError::AlreadyExists(
                    CatalogObject::TemporaryView,
                    name,
                ));
            }
        }
        let columns = output_fields(input.plan())
            .into_iter()
            .map(|field| TableColumnStatus {
                name: field.name().clone(),
                data_type: field.data_type().clone(),
                type_metadata: TypeMetadata::of(&field),
                nullable: field.is_nullable(),
                comment: column_comment(&field),
                default: None,
                generated_always_as: None,
                identity: None,
                is_partition: false,
                is_bucket: false,
                is_cluster: false,
            })
            .collect();
        let view = TemporaryView {
            plan: input,
            columns,
            comment,
            properties,
            source,
        };
        views.insert(name, Arc::new(view));
        Ok(())
    }

    pub fn rename_view(&self, name: &str, to: &str) -> CatalogResult<()> {
        let to = to.to_lowercase();
        let mut views = self.write()?;
        if views.contains_key(&to) {
            return Err(CatalogError::AlreadyExists(
                CatalogObject::TemporaryView,
                to,
            ));
        }
        let view = views.remove(&name.to_lowercase()).ok_or_else(|| {
            CatalogError::NotFound(CatalogObject::TemporaryView, name.to_string())
        })?;
        views.insert(to, view);
        Ok(())
    }

    /// Drops the view, if there is one, and returns whether there was.
    pub fn drop_view(&self, name: &str, if_exists: bool) -> CatalogResult<bool> {
        let mut views = self.write()?;
        let existed = views.remove(&name.to_lowercase()).is_some();
        if !existed && !if_exists {
            return Err(CatalogError::NotFound(
                CatalogObject::TemporaryView,
                name.to_string(),
            ));
        }
        Ok(existed)
    }

    pub fn get_view(&self, name: &str) -> CatalogResult<Arc<TemporaryView>> {
        let views = self.read()?;
        let view = views.get(&name.to_lowercase()).ok_or_else(|| {
            CatalogError::NotFound(CatalogObject::TemporaryView, name.to_string())
        })?;
        Ok(Arc::clone(view))
    }

    pub fn list_views(
        &self,
        pattern: Option<&str>,
    ) -> CatalogResult<Vec<(String, Arc<TemporaryView>)>> {
        let views = self.read()?;
        Ok(views
            .iter()
            .filter(|(name, _)| match_pattern(name.as_str(), pattern))
            .map(|(name, plan)| (name.clone(), Arc::clone(plan)))
            .collect())
    }
}
