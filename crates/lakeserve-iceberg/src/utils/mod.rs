// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

pub mod conversions;
pub(crate) mod literal_serde;
pub mod metadata;
pub mod partition_transform;
pub mod snapshot_id;
pub mod timestamp;
pub mod transform;

use std::path::Path;
use std::sync::Arc;

use datafusion::catalog::Session;
use datafusion::execution::context::TaskContext;
use datafusion_common::{DataFusionError, Result};
use lakeserve_common_datafusion::scan::IMMUTABLE_FILE_MODIFIED;
pub use lakeserve_common_datafusion::utils::object_path::url_to_object_path;
use url::Url;

pub enum WritePathMode {
    Absolute,
    Relative,
}

pub fn join_table_uri(table_uri: &str, rel: &str, mode: &WritePathMode) -> String {
    match mode {
        WritePathMode::Absolute => format!("{}{}", table_uri, rel),
        WritePathMode::Relative => rel.to_string(),
    }
}

pub fn parse_absolute_url(raw: &str) -> Option<Url> {
    Url::parse(raw).ok().filter(|url| url.scheme().len() > 1)
}

pub fn file_url_from_absolute_path(path: &str) -> Option<Url> {
    if Path::new(path).is_absolute() {
        return Url::from_file_path(path).ok();
    }
    windows_drive_path_to_file_url(path)
}

fn windows_drive_path_to_file_url(path: &str) -> Option<Url> {
    let bytes = path.as_bytes();
    if bytes.len() < 3
        || !bytes[0].is_ascii_alphabetic()
        || bytes[1] != b':'
        || !matches!(bytes[2], b'/' | b'\\')
    {
        return None;
    }

    let path = path.replace('\\', "/");
    Url::parse(&format!("file:///{path}")).ok()
}

/// `error` as a DataFusion error from outside DataFusion.
pub(crate) fn external_error(
    error: impl std::error::Error + Send + Sync + 'static,
) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}

/// The URL of the table at `table_uri`, which a plan or scan keeps as a string.
pub(crate) fn parse_table_uri(table_uri: &str) -> Result<Url> {
    Url::parse(table_uri).map_err(external_error)
}

pub fn get_object_store_from_context(
    context: &Arc<TaskContext>,
    table_url: &Url,
) -> Result<Arc<dyn object_store::ObjectStore>> {
    context
        .runtime_env()
        .object_store_registry
        .get_store(table_url)
        .map_err(external_error)
}

pub fn get_object_store_from_session(
    session: &dyn Session,
    table_url: &Url,
) -> Result<Arc<dyn object_store::ObjectStore>> {
    session
        .runtime_env()
        .object_store_registry
        .get_store(table_url)
        .map_err(external_error)
}

/// Object metadata for an Iceberg data or delete file, which Iceberg never rewrites in place.
///
/// The modification time is a constant, so that caches that validate entries by `ObjectMeta`,
/// such as the Parquet footer cache, keep them across queries, and the cache of decompressed
/// pages knows that the file needs no version.
pub fn immutable_object_meta(
    location: object_store::path::Path,
    size: u64,
) -> object_store::ObjectMeta {
    object_store::ObjectMeta {
        location,
        last_modified: IMMUTABLE_FILE_MODIFIED,
        size,
        e_tag: None,
        version: None,
    }
}
