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

use std::collections::HashMap;
use std::io::Write;

use apache_avro::schema::{RecordField as AvroRecordField, UnionSchema};
use apache_avro::types::Value as AvroValue;
use apache_avro::{
    AvroResult, Codec, DeflateSettings, Schema as AvroSchema, Writer as AvroWriter,
    ZstandardSettings,
};
use miniz_oxide::deflate::CompressionLevel;
use serde_json::{Number, Value as JsonValue};

/// Avro custom attribute used to annotate Iceberg field ids.
pub const FIELD_ID_ATTR: &str = "field-id";
/// Avro custom attribute used to retain an Iceberg field's original name.
pub const ICEBERG_FIELD_NAME_ATTR: &str = "iceberg-field-name";

const MANIFEST_CODEC: &str = "write.manifest.compression-codec";
const MANIFEST_LEVEL: &str = "write.manifest.compression-level";
/// Iceberg's level of Avro files in zstd.
const DEFAULT_ZSTD_LEVEL: i32 = 1;

/// How the blocks of a metadata file are compressed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct MetadataCompression(Codec);

impl Default for MetadataCompression {
    /// None: a manifest of 10,000 files takes a third less space in gzip, and a fifth longer to
    /// read, which each query's planning would pay for.
    fn default() -> Self {
        Self(Codec::Null)
    }
}

impl MetadataCompression {
    /// The compression of a table's manifests: `write.manifest.compression-codec` and
    /// `write.manifest.compression-level`.
    pub(crate) fn of_manifests(properties: &HashMap<String, String>) -> Result<Self, String> {
        let level = properties
            .get(MANIFEST_LEVEL)
            .map(|value| {
                value
                    .trim()
                    .parse::<i32>()
                    .map_err(|_| format!("invalid Iceberg table property {MANIFEST_LEVEL}={value}"))
            })
            .transpose()?;
        let Some(codec) = properties.get(MANIFEST_CODEC) else {
            return Ok(Self::default());
        };
        Ok(Self(match codec.trim().to_ascii_lowercase().as_str() {
            // The library's higher levels take five times as long for a tenth less space.
            "gzip" => Codec::Deflate(DeflateSettings::new(match level {
                Some(level) => deflate_level(level)?,
                None => CompressionLevel::BestSpeed,
            })),
            // The levels below 1, which trade size for more speed, are not in the library.
            "zstd" => Codec::Zstandard(ZstandardSettings::new(
                level.unwrap_or(DEFAULT_ZSTD_LEVEL).clamp(1, 22) as u8,
            )),
            "snappy" => Codec::Snappy,
            "uncompressed" => Codec::Null,
            codec => return Err(format!("Unsupported compression codec: {codec}")),
        }))
    }
}

/// The nearest of the levels that the library has.
fn deflate_level(level: i32) -> Result<CompressionLevel, String> {
    Ok(match level {
        -1 => CompressionLevel::DefaultCompression,
        0 => CompressionLevel::NoCompression,
        1..=3 => CompressionLevel::BestSpeed,
        4..=7 => CompressionLevel::DefaultLevel,
        8..=9 => CompressionLevel::BestCompression,
        _ => {
            return Err(format!(
                "invalid Iceberg table property {MANIFEST_LEVEL}={level}: gzip has levels 0 to 9"
            ));
        }
    })
}

/// Create an Avro writer that names its codec in the header.
pub(crate) fn create_avro_writer<W: Write>(
    schema: &AvroSchema,
    writer: W,
    MetadataCompression(codec): MetadataCompression,
) -> AvroResult<AvroWriter<'_, W>> {
    // Avro 0.22 omits the null codec, but PyIceberg treats a missing codec as
    // its default Iceberg compression (gzip) rather than uncompressed Avro.
    let named = match codec {
        Codec::Null => {
            HashMap::from([("avro.codec".to_string(), AvroValue::Bytes(b"null".to_vec()))])
        }
        _ => HashMap::new(),
    };
    AvroWriter::builder()
        .schema(schema)
        .writer(writer)
        .codec(codec)
        .user_metadata(named)
        .build()
}

/// Convert an Iceberg field name to a valid Avro field name.
pub(crate) fn avro_compatible_name(name: &str) -> String {
    let mut output = String::with_capacity(name.len());
    for (index, character) in name.chars().enumerate() {
        let valid = if index == 0 {
            character.is_ascii_alphabetic() || character == '_'
        } else {
            character.is_ascii_alphanumeric() || character == '_'
        };
        if valid {
            output.push(character);
        } else if index == 0 && character.is_ascii_digit() {
            output.push('_');
            output.push(character);
        } else {
            let mut encoded = [0; 2];
            for code_unit in character.encode_utf16(&mut encoded) {
                output.push_str(&format!("_x{code_unit:X}"));
            }
        }
    }
    output
}

/// Wrap a schema in an optional (null-union) Avro schema.
pub fn optional(schema: AvroSchema) -> AvroSchema {
    if schema == AvroSchema::Null {
        return schema;
    }
    #[expect(clippy::unwrap_used)]
    AvroSchema::Union(UnionSchema::new(vec![AvroSchema::Null, schema]).unwrap())
}

/// Build an Avro record field annotated with Iceberg's field id attribute.
pub fn record_field(
    name: &str,
    schema: AvroSchema,
    field_id: i32,
    required: bool,
) -> AvroRecordField {
    let avro_name = avro_compatible_name(name);
    let mut schema = schema;
    let default = if required {
        None
    } else {
        Some(JsonValue::Null)
    };
    if !required {
        schema = optional(schema);
    }
    let mut field = AvroRecordField {
        name: avro_name.clone(),
        doc: None,
        default,
        aliases: Vec::new(),
        schema,
        custom_attributes: Default::default(),
    };
    field.custom_attributes.insert(
        FIELD_ID_ATTR.to_string(),
        JsonValue::Number(Number::from(field_id)),
    );
    if avro_name != name {
        field.custom_attributes.insert(
            ICEBERG_FIELD_NAME_ATTR.to_string(),
            JsonValue::String(name.to_string()),
        );
    }
    field
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manifests_are_compressed_as_the_table_says() {
        let of = |properties: &[(&str, &str)]| {
            let properties = properties
                .iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect();
            MetadataCompression::of_manifests(&properties).map(|compression| compression.0)
        };
        let gzip = |level| Ok(Codec::Deflate(DeflateSettings::new(level)));
        let zstd = |level| Ok(Codec::Zstandard(ZstandardSettings::new(level)));
        for (codec, level, expected) in [
            ("gzip", "1", gzip(CompressionLevel::BestSpeed)),
            ("GZIP", "9", gzip(CompressionLevel::BestCompression)),
            ("zstd", "3", zstd(3)),
            ("zstd", "-5", zstd(1)),
            ("snappy", "3", Ok(Codec::Snappy)),
            ("uncompressed", "3", Ok(Codec::Null)),
            (
                "lz5",
                "3",
                Err("Unsupported compression codec: lz5".to_string()),
            ),
            (
                "gzip",
                "10",
                Err(format!(
                    "invalid Iceberg table property {MANIFEST_LEVEL}=10: gzip has levels 0 to 9"
                )),
            ),
            (
                "gzip",
                "fast",
                Err(format!(
                    "invalid Iceberg table property {MANIFEST_LEVEL}=fast"
                )),
            ),
        ] {
            assert_eq!(
                of(&[(MANIFEST_CODEC, codec), (MANIFEST_LEVEL, level)]),
                expected,
                "{codec} {level}"
            );
        }
        assert_eq!(of(&[]), Ok(Codec::Null));
        let fast = gzip(CompressionLevel::BestSpeed);
        assert_eq!(of(&[(MANIFEST_CODEC, "gzip")]), fast);
        assert_eq!(of(&[(MANIFEST_CODEC, "zstd")]), zstd(1));
    }

    #[test]
    fn special_iceberg_names_use_avro_compatible_names() {
        let cases = [
            ("9x", "_9x"),
            ("x_", "x_"),
            ("a.b", "a_x2Eb"),
            ("☃", "_x2603"),
            ("a#b", "a_x23b"),
            ("part/name", "part_x2Fname"),
        ];
        for (name, expected) in cases {
            assert_eq!(avro_compatible_name(name), expected);
        }

        let field = record_field("part/name", AvroSchema::String, 1000, true);
        assert_eq!(field.name, "part_x2Fname");
        assert_eq!(
            field.custom_attributes.get(ICEBERG_FIELD_NAME_ATTR),
            Some(&JsonValue::String("part/name".to_string()))
        );

        let field = record_field("value", AvroSchema::String, 1001, true);
        assert!(
            !field
                .custom_attributes
                .contains_key(ICEBERG_FIELD_NAME_ATTR)
        );
    }
}
