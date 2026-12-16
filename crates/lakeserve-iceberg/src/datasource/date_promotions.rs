//! A date promoted to a timestamp in v3 keeps its day representation in old manifests.
//! Resolve it before comparing files with one another (top-N, equality deletes) or building
//! indexes. Metadata tables keep the original representation.

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion_common::{DataFusionError, Result};

use crate::spec::{
    DataFile, Datum, FormatVersion, Literal, PartitionSpec, PrimitiveType, Schema, Transform, Type,
};

/// The timestamp units a scan reads with, by field ID. Manifests and snapshots can outlive
/// a schema change, so their resolved files and indexes are cached by these units too.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub(crate) struct DatePromotions(Option<Arc<[(i32, PrimitiveType)]>>);

impl DatePromotions {
    pub(crate) fn for_scan(version: FormatVersion, schema: &Schema, history: &[Schema]) -> Self {
        if version != FormatVersion::V3 {
            return Self::default();
        }
        // Equality deletes can also use dropped fields. Resolve them as equality_read_schema
        // does: the scan's schema first, then history from the most recent schema back.
        let mut fields = BTreeMap::new();
        for source in history.iter().chain(std::iter::once(schema)) {
            for field in source.all_fields() {
                match field.field_type.as_ref() {
                    Type::Primitive(
                        ty @ (PrimitiveType::Timestamp | PrimitiveType::TimestampNs),
                    ) => {
                        fields.insert(field.id, ty.clone());
                    }
                    _ if !fields.is_empty() => {
                        fields.remove(&field.id);
                    }
                    _ => {}
                }
            }
        }
        Self((!fields.is_empty()).then(|| fields.into_iter().collect()))
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_none()
    }

    pub(crate) fn bytes(&self) -> usize {
        self.0.as_deref().map_or(0, size_of_val)
    }

    pub(crate) fn dates_in<'a>(
        &'a self,
        writer: &'a Schema,
    ) -> impl Iterator<Item = (i32, &'a PrimitiveType)> {
        self.0
            .as_deref()
            .unwrap_or_default()
            .iter()
            .filter_map(|(id, ty)| {
                let field = writer.field_by_id(*id)?;
                matches!(
                    field.field_type.as_ref(),
                    Type::Primitive(PrimitiveType::Date)
                )
                .then_some((*id, ty))
            })
    }

    pub(crate) fn apply(
        file: &mut DataFile,
        spec: &PartitionSpec,
        id: i32,
        ty: &PrimitiveType,
    ) -> Result<()> {
        for bounds in [&mut file.lower_bounds, &mut file.upper_bounds] {
            if let Some(bound) = bounds.get_mut(&id) {
                if let Some(value) = ty.promote_literal(&bound.literal) {
                    *bound = Datum::new(ty.clone(), value.into_owned());
                } else {
                    bounds.remove(&id);
                }
            }
        }
        Self::promote_identity(file, spec, id, ty)
    }

    /// Commit validation reads the original manifests, not a scan's resolved files.
    pub(crate) fn partition(&self, file: &mut DataFile, spec: &PartitionSpec) -> Result<()> {
        for (id, ty) in self.0.as_deref().unwrap_or_default() {
            Self::promote_identity(file, spec, *id, ty)?;
        }
        Ok(())
    }

    fn promote_identity(
        file: &mut DataFile,
        spec: &PartitionSpec,
        id: i32,
        ty: &PrimitiveType,
    ) -> Result<()> {
        // A bound can be omitted on overflow. A partition is also a delete key:
        // never substitute a null or compare it as an unscaled integer.
        for (field, value) in spec.fields().iter().zip(&mut file.partition) {
            if field.transform == Transform::Identity
                && field.source_id() == Ok(id)
                && let Some(Literal::Primitive(value)) = value
            {
                *value = ty
                    .promote_literal(value)
                    .ok_or_else(|| {
                        DataFusionError::Plan(format!(
                            "Cannot promote date partition of field {id} to {ty}"
                        ))
                    })?
                    .into_owned();
            }
        }
        Ok(())
    }
}
