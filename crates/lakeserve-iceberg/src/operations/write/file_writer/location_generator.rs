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

use std::sync::atomic::{AtomicU64, Ordering};

use object_store::path::Path as ObjectPath;
use uuid::Uuid;

use crate::equality_index::IndexConfig;
use crate::physical_plan::write_location::FileLayout;

pub struct DefaultLocationGenerator {
    base: ObjectPath,
    layout: FileLayout,
    counter: AtomicU64,
}

impl DefaultLocationGenerator {
    pub fn new(base: ObjectPath, layout: FileLayout) -> Self {
        Self {
            base,
            layout,
            counter: AtomicU64::new(0),
        }
    }

    pub fn next_data_path(
        &self,
        partition_dir: Option<&str>,
    ) -> Result<(String, ObjectPath), String> {
        self.next_data_path_with_index(partition_dir, None)
    }

    /// Only marked data files have a possible companion. Readers can skip even a
    /// metadata request for every other file, including historical and external files.
    pub(crate) fn next_data_path_with_index(
        &self,
        partition_dir: Option<&str>,
        index: Option<&IndexConfig>,
    ) -> Result<(String, ObjectPath), String> {
        let id = self.counter.fetch_add(1, Ordering::Relaxed);
        let uuid = Uuid::new_v4();
        let file = match index {
            Some(index) => format!("part-{uuid}-{id:020}.{}.parquet", index.marker()),
            None => format!("part-{uuid}-{id:020}.parquet"),
        };
        let relative_path = self.layout.path(partition_dir, &file);
        let full_path = if self.base.as_ref().is_empty() {
            relative_path.clone()
        } else {
            format!("{}/{relative_path}", self.base)
        };
        let full = ObjectPath::parse(full_path)
            .map_err(|error| format!("Invalid Iceberg data path: {error}"))?;
        Ok((relative_path, full))
    }
}
