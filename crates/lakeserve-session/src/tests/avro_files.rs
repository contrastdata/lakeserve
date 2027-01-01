//! Avro files that are read and written. The expected answers are those of Spark 4.1.1.

use std::fs;
use std::path::Path;

use apache_avro::types::Value;
use apache_avro::{Codec, Reader, Schema, Writer};
use serde_json::json;

use super::tables::{Result, Tables, rows_of};
use super::text_files::TextFiles;

fn record(fields: serde_json::Value) -> String {
    json!({"type": "record", "name": "top", "namespace": "n", "fields": fields}).to_string()
}

fn value(json: &serde_json::Value) -> Value {
    match json {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(value) => Value::Boolean(*value),
        serde_json::Value::Number(number) => match number.as_i64() {
            Some(value) => i32::try_from(value).map_or(Value::Long(value), Value::Int),
            None => Value::Double(number.as_f64().unwrap_or(f64::NAN)),
        },
        serde_json::Value::String(text) => Value::String(text.clone()),
        serde_json::Value::Array(items) => Value::Array(items.iter().map(value).collect()),
        serde_json::Value::Object(fields) => {
            let fields = fields
                .iter()
                .map(|(name, field)| (name.clone(), value(field)));
            Value::Map(fields.collect())
        }
    }
}

/// A file with a block for each of `blocks`.
fn avro(schema: &str, codec: Codec, blocks: &[serde_json::Value]) -> Result<Vec<u8>> {
    let schema = Schema::parse_str(schema)?;
    let mut writer = Writer::with_codec(&schema, Vec::new(), codec)?;
    for block in blocks {
        for row in block.as_array().into_iter().flatten() {
            writer.append_value(value(row).resolve(&schema)?)?;
        }
        writer.flush()?;
    }
    Ok(writer.into_inner()?)
}

fn files(files: &[(&str, &str, serde_json::Value)]) -> Result<TextFiles> {
    let files = files.iter().map(|(name, schema, rows)| {
        let bytes = avro(schema, Codec::Null, std::slice::from_ref(rows))?;
        Ok((*name, bytes))
    });
    TextFiles::new("avro", &files.collect::<Result<Vec<_>>>()?)
}

/// The records of the only file of a folder, the schema and the codec in its header.
fn written(folder: &Path) -> Result<(String, serde_json::Value, String, Vec<Value>)> {
    let mut found = vec![];
    for entry in fs::read_dir(folder)? {
        let name = entry?.file_name().to_string_lossy().into_owned();
        if name.ends_with(".avro") {
            found.push(name);
        }
    }
    let [name] = found.as_slice() else {
        return Err(format!("{} has {found:?}", folder.display()).into());
    };
    let bytes = fs::read(folder.join(name))?;
    let text = String::from_utf8_lossy(&bytes);
    let start = text.find("{\"type\":\"record\"").ok_or("no schema")?;
    let mut schema = serde_json::Deserializer::from_str(&text[start..]).into_iter();
    let schema = schema.next().ok_or("no schema")??;
    let extension = name.split_once('.').ok_or("no extension")?.1.to_string();
    let rows = Reader::new(&bytes[..])?.collect::<std::result::Result<Vec<_>, _>>()?;
    Ok((extension, schema, text.into_owned(), rows))
}

#[tokio::test]
async fn the_types_of_avro_become_those_of_spark() -> Result<()> {
    let inner = json!({"type": "record", "name": "inner", "fields": [
        {"name": "x", "type": "int"},
        {"name": "y", "type": ["null", "string"]},
    ]});
    let logical = |of: &str, name: &str| json!({"type": of, "logicalType": name});
    let files = files(&[
        (
            "types.avro",
            &record(json!([
                {"name": "b", "type": "boolean"},
                {"name": "i", "type": "int"},
                {"name": "l", "type": "long"},
                {"name": "f", "type": "float"},
                {"name": "d", "type": "double"},
                {"name": "s", "type": "string"},
                {"name": "y", "type": "bytes"},
                {"name": "n", "type": "null"},
                {"name": "dt", "type": logical("int", "date")},
                {"name": "tms", "type": logical("long", "timestamp-millis")},
                {"name": "tus", "type": logical("long", "timestamp-micros")},
                {"name": "lms", "type": logical("long", "local-timestamp-millis")},
                {"name": "lus", "type": logical("long", "local-timestamp-micros")},
                {"name": "time", "type": logical("int", "time-millis")},
                {"name": "nanos", "type": logical("long", "timestamp-nanos")},
                {"name": "fixed", "type": {"type": "fixed", "name": "f4", "size": 4}},
                {"name": "e", "type": {"type": "enum", "name": "color", "symbols": ["RED", "BLUE"]}},
            ])),
            json!([{
                "b": true, "i": 1, "l": 2, "f": 1.5, "d": 2.5, "s": "x", "y": [1], "n": null,
                "dt": 19724, "tms": 1_704_164_645_678i64, "tus": 1_704_164_645_678_901i64,
                "lms": 1_704_164_645_678i64, "lus": 1_704_164_645_678_901i64,
                "time": 3_723_000, "nanos": 1, "fixed": "abcd", "e": "BLUE",
            }]),
        ),
        (
            "nested.avro",
            &record(json!([
                {"name": "r", "type": inner},
                {"name": "a", "type": {"type": "array", "items": ["null", "int"]}},
                {"name": "ar", "type": {"type": "array", "items": "inner"}},
                {"name": "m", "type": {"type": "map", "values": "long"}},
                {"name": "mr", "type": {"type": "map", "values": ["null", "n.inner"]}},
            ])),
            json!([{
                "r": {"x": 1, "y": null}, "a": [1, null], "ar": [{"x": 2, "y": "t"}],
                "m": {"k": 7}, "mr": {"w": {"x": 3, "y": "u"}},
            }]),
        ),
        (
            "unions.avro",
            &record(json!([
                {"name": "nu", "type": ["null", "int"]},
                {"name": "un", "type": ["int", "null"]},
                {"name": "il", "type": ["int", "long"]},
                {"name": "fd", "type": ["float", "double"]},
                {"name": "nis", "type": ["null", "int", "long"]},
                {"name": "ni_s", "type": ["null", "int", "string"]},
                {"name": "is_", "type": ["int", "string"]},
                {"name": "one", "type": ["string"]},
            ])),
            json!([
                {"nu": 1, "un": 2, "il": 1, "fd": 1.5, "nis": null, "ni_s": "a", "is_": 5, "one": "q"},
                {"nu": null, "un": null, "il": 1_099_511_627_776i64, "fd": 2.5, "nis": 3, "ni_s": 4, "is_": "z", "one": "r"},
                {"nu": 3, "un": 4, "il": 5, "fd": 0.5, "nis": 6, "ni_s": null, "is_": 7, "one": "s"},
            ]),
        ),
    ])?;
    let types = "typeof(b), typeof(n), typeof(dt), typeof(tms), typeof(tus), typeof(lms), \
                 typeof(lus), typeof(time), typeof(nanos), typeof(fixed), typeof(e)";
    for (select, name, options, expected) in [
        (
            types,
            "types.avro",
            "",
            &[
                "boolean|void|date|timestamp|timestamp|timestamp_ntz|timestamp_ntz|int|bigint|binary|string",
            ][..],
        ),
        (
            "b, i, l, f, d, s, hex(y), n, dt, string(tms), string(tus), string(lms), string(lus), time, \
             nanos, string(fixed), e",
            "types.avro",
            "",
            &[
                "true|1|2|1.5|2.5|x|01||2024-01-02|2024-01-02 03:04:05.678|2024-01-02 03:04:05.678901|2024-01-02 03:04:05.678|2024-01-02 03:04:05.678901|3723000|1|abcd|BLUE",
            ],
        ),
        (
            "to_json(struct(*))",
            "nested.avro",
            "",
            &[
                r#"{"r":{"x":1},"a":[1,null],"ar":[{"x":2,"y":"t"}],"m":{"k":7},"mr":{"w":{"x":3,"y":"u"}}}"#,
            ],
        ),
        // The type that `ar` uses is defined in `r`.
        ("ar[0].y", "nested.avro", "", &["t"]),
        (
            "typeof(il), typeof(fd), typeof(nis), typeof(ni_s), typeof(is_), typeof(one)",
            "unions.avro",
            "",
            &["bigint|double|bigint|struct<member0:int,member1:string>|struct<member0:int,member1:string>|string";
                3],
        ),
        (
            "to_json(struct(*))",
            "unions.avro",
            "",
            &[
                r#"{"nu":1,"un":2,"il":1,"fd":1.5,"ni_s":{"member1":"a"},"is_":{"member0":5},"one":"q"}"#,
                r#"{"il":1099511627776,"fd":2.5,"nis":3,"ni_s":{"member0":4},"is_":{"member1":"z"},"one":"r"}"#,
                r#"{"nu":3,"un":4,"il":5,"fd":0.5,"nis":6,"is_":{"member0":7},"one":"s"}"#,
            ],
        ),
        (
            "typeof(is_)",
            "unions.avro",
            "enableStableIdentifiersForUnionType => true",
            &["struct<member_int:int,member_string:string>"; 3],
        ),
        ("count(*)", "unions.avro", "", &["3"]),
    ] {
        let rows = files.rows(select, name, options).await?;
        assert_eq!(rows, expected, "{select} of {name} {options}");
    }
    Ok(())
}

#[tokio::test]
async fn columns_are_matched_with_the_fields_of_each_file() -> Result<()> {
    let files = files(&[
        (
            "evo/a.avro",
            &record(json!([{"name": "a", "type": "int"}, {"name": "b", "type": "string"}])),
            json!([{"a": 1, "b": "x"}]),
        ),
        (
            "evo/b.avro",
            &record(json!([
                {"name": "b", "type": "string"},
                {"name": "c", "type": "long"},
                {"name": "a", "type": "long"},
            ])),
            json!([{"a": 2, "b": "y", "c": 5}]),
        ),
        (
            "case.avro",
            &record(json!([{"name": "ID", "type": "int"}, {"name": "Name", "type": "string"}])),
            json!([{"ID": 1, "Name": "n"}]),
        ),
        (
            "numbers.avro",
            &record(json!([
                {"name": "i", "type": "int"},
                {"name": "l", "type": "long"},
                {"name": "f", "type": "float"},
                {"name": "dt", "type": {"type": "int", "logicalType": "date"}},
                {"name": "ts", "type": {"type": "long", "logicalType": "timestamp-millis"}},
            ])),
            json!([{"i": 1, "l": 2, "f": 1.5, "dt": 19724, "ts": 1_704_164_645_678i64}]),
        ),
        (
            "recursive.avro",
            r#"{"type": "record", "name": "node", "fields": [{"name": "v", "type": "int"}, {"name": "next", "type": ["null", "node"]}]}"#,
            json!([{"v": 1, "next": null}]),
        ),
        (
            "none.avro",
            &record(json!([{"name": "a", "type": "int"}])),
            json!([]),
        ),
    ])?;
    let renamed = r#"{"type":"record","name":"top","namespace":"n","fields":[{"name":"z","aliases":["a"],"type":"long"},{"name":"q","type":"string","default":"dq"}]}"#;
    for (select, name, options, expected) in [
        (
            "a, b, c, z",
            "evo",
            "schema => 'a bigint, b string, c bigint, z int'",
            &["1|x||", "2|y|5|"][..],
        ),
        (
            "b, count(*) OVER ()",
            "case.avro",
            "schema => 'b int'",
            &["|1"],
        ),
        ("id, name", "case.avro", "", &["1|n"]),
        (
            "id, name",
            "case.avro",
            "schema => 'id int, name string'",
            &["1|n"],
        ),
        (
            "y, x",
            "case.avro",
            "schema => 'x int, y string', positionalFieldMatching => true",
            &["n|1"],
        ),
        (
            "z, q",
            "evo",
            &format!("avroSchema => '{renamed}'"),
            &["1|dq", "2|dq"],
        ),
        (
            "i, l, f, dt, ts",
            "numbers.avro",
            "schema => 'i double, l timestamp, f double, dt timestamp_ntz, ts bigint'",
            &["1.0|1970-01-01T00:00:00.000002Z|1.5|2024-01-02T00:00:00|1704164645678"],
        ),
        ("a", "none.avro", "", &[]),
    ] {
        let path = files.path(name);
        let comma = if options.is_empty() { "" } else { ", " };
        let sql =
            format!("SELECT {select} FROM read_files('{path}', format => 'avro'{comma}{options})");
        let mut rows = rows_of(&files.tables.sql(&sql).await?)?;
        rows.sort();
        assert_eq!(rows, expected, "{sql}");
    }
    for (select, name, options, expected) in [
        (
            "l",
            "numbers.avro",
            "schema => 'l int'",
            "AVRO_INCOMPATIBLE_READ_TYPE",
        ),
        (
            "i",
            "numbers.avro",
            "schema => 'i string'",
            "AVRO_INCOMPATIBLE_READ_TYPE",
        ),
        ("v", "recursive.avro", "", "recursive reference"),
    ] {
        let error = match files.rows(select, name, options).await {
            Ok(rows) => return Err(format!("{select} of {name} gave {rows:?}").into()),
            Err(error) => error.to_string(),
        };
        assert!(error.contains(expected), "{select} of {name}: {error}");
    }
    Ok(())
}

/// The parts of a file that several tasks read have every block once.
#[tokio::test]
async fn files_are_read_in_parts() -> Result<()> {
    let schema = record(json!([{"name": "id", "type": "long"}, {"name": "s", "type": "string"}]));
    let row = |id: i64| json!({"id": id, "s": format!("value {id} {}", "x".repeat(30))});
    let blocks = (0..400).map(|block| {
        let rows = (0..20 + block % 40).map(|index| row(block * 100 + index));
        serde_json::Value::Array(rows.collect())
    });
    let blocks = blocks.collect::<Vec<_>>();
    let ids = (0..400).flat_map(|block| (0..20 + block % 40).map(move |index| block * 100 + index));
    let expected = format!("{}|{}", ids.clone().count(), ids.sum::<i64>());
    let codecs = [
        Codec::Null,
        Codec::Snappy,
        Codec::Deflate(Default::default()),
    ];
    for codec in codecs {
        let tables = Tables::new()?;
        let path = tables.dir.path().join("big.avro");
        fs::write(&path, avro(&schema, codec, &blocks)?)?;
        let sql = format!("SELECT count(s) FROM read_avro('{}')", path.display());
        let count = expected.split('|').next().unwrap_or_default();
        assert_eq!(rows_of(&tables.sql(&sql).await?)?, [count], "{codec:?}");
        for settings in [
            "SET datafusion.optimizer.repartition_file_min_size = 1",
            "SET datafusion.execution.batch_size = 77",
        ] {
            tables.sql(settings).await?;
            let sql = format!("SELECT count(s), sum(id) FROM avro.`{}`", path.display());
            assert_eq!(
                rows_of(&tables.sql(&sql).await?)?,
                [expected.as_str()],
                "{codec:?}"
            );
        }
        let sql = format!("SELECT count(*) FROM avro.`{}`", path.display());
        assert_eq!(rows_of(&tables.sql(&sql).await?)?, [count], "{codec:?}");
    }
    Ok(())
}

#[tokio::test]
async fn files_have_the_schema_that_spark_writes() -> Result<()> {
    let tables = Tables::new()?;
    let decimal = |namespace: &str, size: i32, precision: i32, scale: i32| {
        json!({
            "type": "fixed", "name": "fixed", "namespace": namespace, "size": size,
            "logicalType": "decimal", "precision": precision, "scale": scale,
        })
    };
    let field = |name: &str, of: serde_json::Value| json!({"name": name, "type": of});
    for (query, expected, back) in [
        (
            "SELECT true b, 1Y t, 2S sh, 3 i, 4L l, CAST(1.5 AS FLOAT) f, 2.5D d, 'x' s, X'01' y",
            json!([
                field("b", json!("boolean")),
                field("t", json!("int")),
                field("sh", json!("int")),
                field("i", json!("int")),
                field("l", json!("long")),
                field("f", json!("float")),
                field("d", json!("double")),
                field("s", json!("string")),
                field("y", json!("bytes")),
            ]),
            r#"{"b":true,"t":1,"sh":2,"i":3,"l":4,"f":1.5,"d":2.5,"s":"x","y":"AQ=="}"#,
        ),
        (
            "SELECT DATE'2024-01-02' d, TIMESTAMP'2024-01-02 03:04:05.678901' ts, TIMESTAMP_NTZ'2024-01-02 03:04:05.678901' n, INTERVAL '1' DAY dt, INTERVAL '2-3' YEAR TO MONTH ym",
            json!([
                field("d", json!({"type": "int", "logicalType": "date"})),
                field(
                    "ts",
                    json!({"type": "long", "logicalType": "timestamp-micros"})
                ),
                field(
                    "n",
                    json!({"type": "long", "logicalType": "local-timestamp-micros"})
                ),
                field(
                    "dt",
                    json!({"type": "long", "spark.sql.catalyst.type": "interval day"})
                ),
                field(
                    "ym",
                    json!({"type": "int", "spark.sql.catalyst.type": "interval year to month"})
                ),
            ]),
            r#"{"d":"2024-01-02","ts":"2024-01-02T03:04:05.678Z","n":"2024-01-02T03:04:05.678","dt":"INTERVAL '1' DAY","ym":"INTERVAL '2-3' YEAR TO MONTH"}"#,
        ),
        (
            "SELECT 1.23BD a, CAST(1.5 AS DECIMAL(38, 10)) b, CAST(NULL AS DECIMAL(5, 2)) c",
            json!([
                field("a", decimal("topLevelRecord.a", 2, 3, 2)),
                field("b", decimal("topLevelRecord.b", 16, 38, 10)),
                field("c", json!([decimal("topLevelRecord.c", 3, 5, 2), "null"])),
            ]),
            r#"{"a":1.23,"b":1.5000000000}"#,
        ),
        (
            "SELECT named_struct('x', 1, 's', named_struct('y', CAST(NULL AS STRING))) r, array(1, NULL) a, map('k', named_struct('q', 1L)) mr",
            json!([
                field(
                    "r",
                    json!({
                        "type": "record", "name": "r", "namespace": "topLevelRecord", "fields": [
                            field("x", json!("int")),
                            field("s", json!({
                                "type": "record", "name": "s", "namespace": "topLevelRecord.r",
                                "fields": [field("y", json!(["string", "null"]))],
                            })),
                        ],
                    })
                ),
                field("a", json!({"type": "array", "items": ["int", "null"]})),
                field(
                    "mr",
                    json!({"type": "map", "values": {
                        "type": "record", "name": "mr", "namespace": "topLevelRecord",
                        "fields": [field("q", json!("long"))],
                    }})
                ),
            ]),
            r#"{"r":{"x":1,"s":{}},"a":[1,null],"mr":{"k":{"q":1}}}"#,
        ),
    ] {
        let folder = tempfile::tempdir_in(tables.dir.path())?;
        let folder = folder.path();
        let path = folder.display();
        let write = format!("INSERT OVERWRITE DIRECTORY '{path}' USING avro {query}");
        tables.sql(&write).await?;
        let (extension, schema, _, rows) = written(folder)?;
        assert_eq!(extension, "snappy.avro", "{query}");
        let expected = json!({"type": "record", "name": "topLevelRecord", "fields": expected});
        assert_eq!(schema, expected, "{query}");
        assert_eq!(rows.len(), 1, "{query}");
        let read = format!("SELECT to_json(struct(*)) FROM avro.`{path}`");
        assert_eq!(rows_of(&tables.sql(&read).await?)?, [back], "{query}");
    }
    Ok(())
}

#[tokio::test]
async fn options_give_the_codec_and_the_schema() -> Result<()> {
    let tables = Tables::new()?;
    let given = record(json!([
        {"name": "e", "type": {"type": "enum", "name": "color", "symbols": ["RED", "BLUE"]}},
        {"name": "missing", "type": ["null", "int"]},
        {"name": "a", "type": "long"},
    ]));
    let given = format!("avroSchema '{given}'");
    for (options, extension, codec, name) in [
        (
            "compression 'uncompressed'",
            "avro",
            "null",
            "topLevelRecord",
        ),
        (
            "compression 'DEFLATE'",
            "deflate.avro",
            "deflate",
            "topLevelRecord",
        ),
        (
            "compression 'bzip2'",
            "bzip2.avro",
            "bzip2",
            "topLevelRecord",
        ),
        ("compression 'xz'", "xz.avro", "xz", "topLevelRecord"),
        (
            "compression 'zstandard'",
            "zstandard.avro",
            "zstandard",
            "topLevelRecord",
        ),
        (
            "recordName 'R', recordNamespace 'my.ns'",
            "snappy.avro",
            "snappy",
            "R",
        ),
        (given.as_str(), "snappy.avro", "snappy", "top"),
    ] {
        let folder = tables.dir.path().join(format!("{codec}-{name}"));
        let path = folder.display();
        let write = format!(
            "INSERT OVERWRITE DIRECTORY '{path}' USING avro OPTIONS ({options}) \
             SELECT id AS a, if(id = 1, 'BLUE', 'RED') AS e FROM range(3)"
        );
        tables.sql(&write).await?;
        for entry in fs::read_dir(&folder)? {
            let name = entry?.file_name().to_string_lossy().into_owned();
            assert!(
                name.ends_with(&format!(".{extension}")) || !name.contains(".avro"),
                "{name}"
            );
        }
        let read = format!("SELECT a, e FROM avro.`{path}` ORDER BY a");
        assert_eq!(
            rows_of(&tables.sql(&read).await?)?,
            ["0|RED", "1|BLUE", "2|RED"],
            "{options}"
        );
        let first = fs::read_dir(&folder)?.next().ok_or("no file")??;
        let bytes = fs::read(first.path())?;
        let text = String::from_utf8_lossy(&bytes);
        assert!(
            text.contains(&format!("\"name\":\"{name}\"")),
            "{options}: {text}"
        );
        assert!(text.contains(codec), "{options}: {text}");
    }
    for (query, options, expected) in [
        (
            "SELECT 1 a",
            "OPTIONS (compression 'gzip')",
            "CODEC_SHORT_NAME_NOT_FOUND",
        ),
        ("SELECT 1 `a b`", "", "INVALID_COLUMN_NAME_AS_PATH"),
        (
            "SELECT map(1, 2) m",
            "",
            "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE",
        ),
        (
            "SELECT parse_json('1') v",
            "",
            "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE",
        ),
        (
            "SELECT make_interval(1) i",
            "",
            "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE",
        ),
        (
            "SELECT 1 a, 2 b",
            r#"OPTIONS (avroSchema '{"type":"record","name":"t","fields":[{"name":"a","type":"int"}]}')"#,
            "no match in the Avro schema",
        ),
    ] {
        let path = tables.dir.path().join("refused");
        let path = path.display();
        let sql = format!("INSERT OVERWRITE DIRECTORY '{path}' USING avro {options} {query}");
        let error = match tables.sql(&sql).await {
            Ok(_) => return Err(format!("{sql} succeeded").into()),
            Err(error) => error.to_string(),
        };
        assert!(error.contains(expected), "{sql}: {error}");
    }
    Ok(())
}

#[tokio::test]
async fn tables_of_avro_files_take_rows() -> Result<()> {
    let tables = Tables::new()?;
    let path = tables.dir.path().join("t");
    for sql in [
        format!(
            "CREATE TABLE t (id TINYINT, s STRING, p INT) USING avro PARTITIONED BY (p) LOCATION '{}'",
            path.display()
        ),
        "INSERT INTO t VALUES (1, 'a', 1), (2, NULL, 2), (NULL, 'c', 1)".to_string(),
        "INSERT INTO t SELECT id, 'x', 3 FROM range(5) WHERE id > 10".to_string(),
    ] {
        tables.sql(&sql).await?;
    }
    for (sql, expected) in [
        (
            "SELECT id, s, p FROM t ORDER BY p, id NULLS LAST",
            &["1|a|1", "|c|1", "2||2"][..],
        ),
        ("SELECT s FROM t WHERE p = 2", &[""]),
        ("SELECT count(*) FROM t WHERE p = 1", &["2"]),
    ] {
        assert_eq!(rows_of(&tables.sql(sql).await?)?, expected, "{sql}");
    }
    Ok(())
}
