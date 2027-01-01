//! GEOMETRY and GEOGRAPHY. The expected rows and errors are Spark 4.2's.

use super::tables::{Result, Tables, on_server_stack, rows_of};

/// `POINT (1 2)`.
const POINT: &str = "X'0101000000000000000000F03F0000000000000040'";

#[test]
fn shapes_from_and_to_wkb() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        let big = "00000000013FF00000000000004000000000000000";
        let little = "0101000000000000000000F03F0000000000000040";
        for (select, expected) in [
            (
                format!("hex(st_asbinary(st_geogfromwkb({POINT})))"),
                little.to_string(),
            ),
            (
                format!("hex(st_asbinary(st_geomfromwkb({POINT}), 'xdr'))"),
                big.to_string(),
            ),
            (
                format!("hex(st_asbinary(st_geomfromwkb(X'{big}')))"),
                little.to_string(),
            ),
            (
                format!(
                    "st_asbinary(st_geomfromwkb({POINT}), NULL), st_asbinary(NULL), st_geomfromwkb(NULL), st_geomfromwkb({POINT}, NULL), st_setsrid(st_geomfromwkb({POINT}), NULL)"
                ),
                "||||".to_string(),
            ),
            (
                format!(
                    "st_srid(st_geogfromwkb({POINT})), st_srid(st_geomfromwkb({POINT})), st_srid(st_geomfromwkb({POINT}, 3857)), st_srid(st_setsrid(st_geomfromwkb({POINT}), 4326)), st_srid(NULL)"
                ),
                "4326|0|3857|4326|".to_string(),
            ),
            (
                format!(
                    "typeof(st_geogfromwkb({POINT})), typeof(st_geomfromwkb({POINT})), typeof(st_setsrid(st_geomfromwkb({POINT}), 3857))"
                ),
                "geography(4326)|geometry(0)|geometry(3857)".to_string(),
            ),
            (
                format!(
                    "hex(st_asbinary(st_setsrid(g, 3857), e)) FROM (SELECT st_geomfromwkb({POINT}) AS g, e FROM VALUES ('XDR') AS t(e))"
                ),
                big.to_string(),
            ),
        ] {
            let rows = tables.sql(&format!("SELECT {select}")).await;
            let rows = rows.map_err(|error| format!("{select}: {error}"))?;
            assert_eq!(rows_of(&rows)?, [expected], "{select}");
        }
        Ok(())
    })
}

#[test]
fn wrong_shapes_and_identifiers() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (select, expected) in [
            (
                format!("st_geomfromwkb({POINT}, 9999)"),
                "[ST_INVALID_SRID_VALUE] Invalid or unsupported SRID (spatial reference identifier) value: 9999.",
            ),
            (
                format!("st_setsrid(st_geogfromwkb({POINT}), 3857)"),
                "[ST_INVALID_SRID_VALUE] Invalid or unsupported SRID (spatial reference identifier) value: 3857.",
            ),
            (
                format!("st_asbinary(st_geomfromwkb({POINT}), 'foo')"),
                "[ST_INVALID_ENDIANNESS_VALUE] Endianness 'foo' must be either 'NDR' (little-endian) or 'XDR' (big-endian).",
            ),
            (
                "st_geomfromwkb(X'01')".to_string(),
                "[WKB_PARSE_ERROR] Error parsing WKB: Unexpected end of WKB buffer at position 0",
            ),
            (
                "st_geogfromwkb(X'010100000000000000000069400000000000000040')".to_string(),
                "[WKB_PARSE_ERROR] Error parsing WKB: Invalid coordinate value found at position 5",
            ),
            ("st_srid(1)".to_string(), "takes a GEOMETRY or a GEOGRAPHY"),
        ] {
            let error = tables.sql(&format!("SELECT {select}")).await.err();
            let error = error.map(|error| error.to_string()).unwrap_or_default();
            assert!(error.contains(expected), "{select}: {error}");
        }
        Ok(())
    })
}
