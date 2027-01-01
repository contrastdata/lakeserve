//! What a catalog keeps of a column's type besides its Arrow type.

use std::collections::BTreeMap;

use datafusion::arrow::datatypes::{DataType, Field};
use lakeserve_common::geoarrow::spatial::SpatialType;
use lakeserve_common::spec::SPARK_INTERVAL_METADATA_KEY;
use serde::{Deserialize, Serialize};

/// The metadata of a field that is part of its type in Spark, as Arrow has one type for several of
/// Spark's: the units of an interval, and the kind and the reference system of spatial values. The
/// types in a nested type have theirs in its fields.
#[derive(Debug, Clone, Default, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct TypeMetadata(BTreeMap<String, String>);

impl TypeMetadata {
    pub fn of(field: &Field) -> Self {
        let mut metadata = BTreeMap::new();
        if let Some(units) = field.metadata().get(SPARK_INTERVAL_METADATA_KEY) {
            metadata.insert(SPARK_INTERVAL_METADATA_KEY.to_string(), units.clone());
        }
        if let Ok(Some(spatial)) = SpatialType::of(field)
            && let Ok(spatial) = spatial.field_metadata()
        {
            metadata.extend(spatial);
        }
        Self(metadata)
    }

    pub fn iter(&self) -> impl Iterator<Item = (String, String)> + '_ {
        self.0
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
    }
}

/// The type of a column in full.
#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct ColumnType {
    pub data_type: DataType,
    pub metadata: TypeMetadata,
}

impl ColumnType {
    pub fn of(field: &Field) -> Self {
        Self {
            data_type: field.data_type().clone(),
            metadata: TypeMetadata::of(field),
        }
    }

    /// Gives `field` this type in the place of its own.
    pub fn set_of(&self, field: &mut Field) {
        for (key, _) in TypeMetadata::of(field).iter() {
            field.metadata_mut().remove(&key);
        }
        field.metadata_mut().extend(self.metadata.iter());
        field.set_data_type(self.data_type.clone());
    }

    /// A column `name` of this type.
    pub fn field(&self, name: &str, nullable: bool) -> Field {
        let mut field = Field::new(name, self.data_type.clone(), nullable);
        field.metadata_mut().extend(self.metadata.iter());
        field
    }
}
