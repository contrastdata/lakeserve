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

use crate::spec::partition::UnboundPartitionSpec;
use crate::spec::schema::Schema as IcebergSchema;
use crate::spec::types::values::Literal;

fn encode_partition_path_component(value: &str) -> String {
    url::form_urlencoded::byte_serialize(value.as_bytes()).collect()
}

pub(super) fn build_partition_dir(
    spec: &UnboundPartitionSpec,
    iceberg_schema: &IcebergSchema,
    values: &[Option<Literal>],
) -> Result<String, String> {
    if spec.fields.is_empty() {
        return Ok(String::new());
    }
    let mut segs = Vec::new();
    for (i, field) in spec.fields.iter().enumerate() {
        if field.transform == crate::spec::Transform::Void {
            segs.push(format!(
                "{}=null",
                encode_partition_path_component(&field.name)
            ));
            continue;
        }
        let source_field = iceberg_schema
            .field_by_id(field.source_id)
            .ok_or_else(|| format!("Unknown partition source field id {}", field.source_id))?;
        let result_type = field.transform.result_type(&source_field.field_type)?;
        let val = values
            .get(i)
            .ok_or_else(|| format!("Missing value for partition field '{}'", field.name))?
            .as_ref();
        let human = field.transform.to_human_string(&result_type, val);

        segs.push(format!(
            "{}={}",
            encode_partition_path_component(&field.name),
            encode_partition_path_component(&human)
        ));
    }
    Ok(segs.join("/"))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::build_partition_dir;
    use crate::spec::partition::{UnboundPartitionField, UnboundPartitionSpec};
    use crate::spec::{
        Literal, NestedField, PrimitiveLiteral, PrimitiveType, Schema, Transform, Type,
    };

    #[test]
    fn partition_directory_uses_iceberg_human_strings() -> Result<(), String> {
        let schema = Schema::builder()
            .with_fields([
                Arc::new(NestedField::new(
                    1,
                    "time_value",
                    Type::Primitive(PrimitiveType::Time),
                    false,
                )),
                Arc::new(NestedField::new(
                    2,
                    "decimal_value",
                    Type::Primitive(PrimitiveType::Decimal {
                        precision: 9,
                        scale: 2,
                    }),
                    false,
                )),
                Arc::new(NestedField::new(
                    3,
                    "uuid_value",
                    Type::Primitive(PrimitiveType::Uuid),
                    false,
                )),
                Arc::new(NestedField::new(
                    4,
                    "fixed_value",
                    Type::Primitive(PrimitiveType::Fixed(3)),
                    false,
                )),
                Arc::new(NestedField::new(
                    5,
                    "binary_value",
                    Type::Primitive(PrimitiveType::Binary),
                    false,
                )),
            ])
            .build()?;
        let spec = UnboundPartitionSpec {
            spec_id: None,
            fields: vec![
                UnboundPartitionField {
                    field_id: None,
                    source_id: 1,
                    name: "time_part".to_string(),
                    transform: Transform::Identity,
                },
                UnboundPartitionField {
                    field_id: None,
                    source_id: 2,
                    name: "decimal_part".to_string(),
                    transform: Transform::Identity,
                },
                UnboundPartitionField {
                    field_id: None,
                    source_id: 3,
                    name: "uuid_part".to_string(),
                    transform: Transform::Identity,
                },
                UnboundPartitionField {
                    field_id: None,
                    source_id: 4,
                    name: "fixed_part".to_string(),
                    transform: Transform::Identity,
                },
                UnboundPartitionField {
                    field_id: None,
                    source_id: 5,
                    name: "binary_part".to_string(),
                    transform: Transform::Identity,
                },
            ],
        };
        let values = vec![
            Some(Literal::Primitive(PrimitiveLiteral::Long(36_775_038_194))),
            Some(Literal::Primitive(PrimitiveLiteral::Int128(1_234))),
            Some(Literal::Primitive(PrimitiveLiteral::UInt128(
                0x00112233_4455_6677_8899_aabbccddeeff,
            ))),
            Some(Literal::Primitive(PrimitiveLiteral::Binary(vec![1, 2, 3]))),
            Some(Literal::Primitive(PrimitiveLiteral::Binary(vec![
                0xfb, 0xff,
            ]))),
        ];

        assert_eq!(
            build_partition_dir(&spec, &schema, &values)?,
            "time_part=10%3A12%3A55.038194/decimal_part=12.34/uuid_part=00112233-4455-6677-8899-aabbccddeeff/fixed_part=AQID/binary_part=%2B%2F8%3D"
        );
        Ok(())
    }
}
