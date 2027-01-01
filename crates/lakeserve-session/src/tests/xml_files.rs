//! Reads of XML files and `schema_of_xml`. The expected answers are those of Spark 4.1.

use super::tables::{Result, Tables, rows_of};
use super::text_files::TextFiles;

const BOOKS: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<!-- a catalog -->
<catalog>
  <book id="b1" lang="en">
    <title>One &amp; two</title>
    <price>10.50</price>
    <pages>100</pages>
    <day>2024-01-02</day>
    <ok>true</ok>
    <author><name>A</name><born>1970</born></author>
    <tag>x</tag><tag>y</tag>
  </book>
  <other>skip</other>
  <book id="b2">
    <title><![CDATA[Three <b>]]></title>
    <price currency="EUR">7</price>
    <pages>many</pages>
    <tag>z</tag>
    <empty/>
  </book>
  <shelf><book id="b3"><title>Deep</title></book></shelf>
  <book/>
</catalog>
"#;

/// The types of the columns and the rows, with NULL as such.
async fn read(files: &TextFiles, name: &str, options: &str) -> Result<Vec<String>> {
    let select = "string(struct(*)), typeof(struct(*))";
    let rows = files.rows(select, name, options).await?;
    let mut lines = vec![];
    for row in rows {
        let (row, types) = row.rsplit_once('|').ok_or("two columns")?;
        if lines.is_empty() {
            let types = types
                .strip_prefix("struct<")
                .and_then(|t| t.strip_suffix('>'));
            lines.push(types.ok_or("a struct")?.to_string());
        }
        lines.push(row.to_string());
    }
    Ok(lines)
}

#[tokio::test]
async fn rows_are_elements_at_any_depth() -> Result<()> {
    let files = TextFiles::new(
        "xml",
        &[
            ("books.xml", BOOKS),
            (
                "nested.xml",
                r#"<rows><row a="1"><row a="2"><x>1</x></row><y>2</y></row><row a="3"/></rows>"#,
            ),
            (
                "mixed.xml",
                r#"<rows><row>text<a>1</a>more</row><row><a t="1">5</a></row><row>9</row></rows>"#,
            ),
            (
                "case.xml",
                "<rows><Row><a>1</a></Row><row><A>2</A><a>3</a></row></rows>",
            ),
            (
                "ns.xml",
                r#"<r:rows xmlns:r="x"><r:row r:id="1"><r:a>1</r:a></r:row><row id="2"><a>2</a></row></r:rows>"#,
            ),
            ("marked.xml", "\u{feff}<row><a>é</a></row>"),
            ("parts/p=1/a.xml", "<r><row><a>1</a></row></r>"),
            ("parts/p=2/b.xml", "<r><row><a>x</a><b>2</b></row></r>"),
            ("empty.xml", ""),
        ],
    )?;
    assert_eq!(
        read(&files, "books.xml", "rowTag => 'book'").await?,
        [
            "_id:string,_lang:string,author:struct<born:bigint,name:string>,day:date,empty:string,\
             ok:boolean,pages:string,price:struct<_VALUE:double,_currency:string>,\
             tag:array<string>,title:string",
            "{b1, en, {1970, A}, 2024-01-02, null, true, 100, {10.5, null}, [x, y], One & two}",
            "{b2, null, null, null, , null, many, {7.0, EUR}, [z], Three <b>}",
            "{b3, null, null, null, null, null, null, null, null, Deep}",
            "{null, null, null, null, null, null, null, null, null, null}",
        ]
    );
    for (name, options, expected) in [
        (
            "nested.xml",
            "rowTag => 'row'",
            &[
                "_a:bigint,row:struct<_a:bigint,x:bigint>,y:bigint",
                "{1, {2, 1}, 2}",
                "{3, null, null}",
            ][..],
        ),
        (
            "mixed.xml",
            "rowTag => 'row'",
            &[
                "_VALUE:array<string>,a:struct<_VALUE:bigint,_t:bigint>",
                "{[text, more], {1, null}}",
                "{null, {5, 1}}",
                "{[9], null}",
            ],
        ),
        (
            "case.xml",
            "rowTag => 'row'",
            &["A:array<bigint>", "{[2, 3]}"],
        ),
        (
            "ns.xml",
            "rowTag => 'row'",
            &["_id:bigint,a:bigint", "{2, 2}"],
        ),
        (
            "ns.xml",
            "rowTag => 'row', ignoreNamespace => true",
            &["_id:bigint,a:bigint", "{1, 1}", "{2, 2}"],
        ),
        ("marked.xml", "rowTag => 'row'", &["a:string", "{é}"]),
        (
            "books.xml",
            "rowTag => 'book', schema => 'title STRING, _id STRING, author MAP<STRING, STRING>'",
            &[
                "title:string,_id:string,author:map<string,string>",
                "{One & two, b1, {name -> A, born -> 1970}}",
                "{Three <b>, b2, null}",
                "{Deep, b3, null}",
                "{null, null, null}",
            ],
        ),
    ] {
        assert_eq!(
            read(&files, name, options).await?,
            expected,
            "{name} {options}"
        );
    }
    let mut parts = files.rows("a, b, p", "parts", "rowTag => 'row'").await?;
    parts.sort();
    assert_eq!(parts, ["1||1", "x|2|2"]);
    let none = files.rows("*", "empty.xml", "rowTag => 'row', schema => 'a INT'");
    assert_eq!(none.await?, [""; 0]);
    let error = files
        .rows("*", "books.xml", "")
        .await
        .err()
        .ok_or("no row tag")?;
    assert!(
        error.to_string().contains("[XML_ROW_TAG_MISSING]"),
        "{error}"
    );
    Ok(())
}

#[tokio::test]
async fn malformed_documents_are_read_by_the_mode() -> Result<()> {
    const CUT: &str = "<r><row><a>1</a></row><row><a>2</a><b>x</b></row><row><a>3</a><b>y";
    const WRONG: &str = "<r><row><a>1</a></row><row><a>2</b></row><row><a>3</a></row></r>";
    const VALUE: &str =
        "<r><row><a>1</a></row><row><a>q</a><b>t</b></row><row><a>3</a><b>u</b></row></r>";
    const LINES: &str = "<row><a>1</a></row>\n<row a=\"2\"/>\n<row><a>x</a>\n<z><a>4</a></z>\n";
    let files = TextFiles::new(
        "xml",
        &[
            ("cut", CUT),
            ("wrong", WRONG),
            ("value", VALUE),
            ("lines", LINES),
        ],
    )?;
    let schema = "schema => 'a INT, b STRING, _corrupt_record STRING'";
    for (name, options, expected) in [
        (
            "cut",
            schema,
            vec![
                "{1, null, null}".to_string(),
                "{2, x, null}".to_string(),
                format!("{{null, null, {CUT}}}"),
            ],
        ),
        (
            "wrong",
            schema,
            vec![
                "{1, null, null}".to_string(),
                format!("{{null, null, {WRONG}}}"),
            ],
        ),
        (
            "value",
            schema,
            vec![
                "{1, null, null}".to_string(),
                format!("{{null, null, {VALUE}}}"),
                "{3, u, null}".to_string(),
            ],
        ),
        (
            "lines",
            schema,
            vec![
                "{1, null, null}".to_string(),
                format!("{{null, null, {LINES}}}"),
            ],
        ),
        (
            "lines",
            &format!("{schema}, multiLine => false"),
            [
                "{1, null, null}",
                "{null, null, null}",
                "{null, null, <row><a>x</a>}",
                "{4, null, null}",
            ]
            .map(str::to_string)
            .to_vec(),
        ),
        (
            "value",
            "schema => 'a INT, b STRING', mode => 'DROPMALFORMED'",
            vec!["{1, null}".to_string(), "{3, u}".to_string()],
        ),
        (
            "cut",
            "mode => 'DROPMALFORMED'",
            vec!["{1, null}".to_string(), "{2, x}".to_string()],
        ),
        (
            "wrong",
            "",
            vec!["{null, 1}".to_string(), format!("{{{WRONG}, null}}")],
        ),
    ] {
        let comma = if options.is_empty() { "" } else { ", " };
        let options = format!("rowTag => 'row'{comma}{options}");
        let rows = files.rows("string(struct(*))", name, &options).await?;
        assert_eq!(rows, expected, "{name} {options}");
    }
    for options in ["schema => 'a INT'", "schema => 'b STRING'"] {
        let options = format!("rowTag => 'row', mode => 'FAILFAST', {options}");
        let failed = files.rows("*", "cut", &options).await;
        assert!(
            failed.is_err_and(|e| e.to_string().contains("MALFORMED_RECORD_IN_PARSING")),
            "{options}"
        );
    }
    let count = files.rows("count(*)", "cut", "rowTag => 'row'").await?;
    assert_eq!(count, ["3"]);
    Ok(())
}

#[tokio::test]
async fn types_are_inferred_with_the_options() -> Result<()> {
    const TYPES: &str = "<r><row><a>1</a><b>1.5</b><c>12345678901234567890</c><d>2024-01-02 03:04:05</d>\
        <e>NaN</e><f>1e3</f><g>+5</g><i>1,000</i><j>1d</j><k>TRUE</k><n>2024-01-02T03:04:05Z</n><o> 7 </o></row></r>";
    const MERGE: &str = r#"<r><row><a>1</a><b>1</b><c>1</c><d><x>1</x></d><e>2024-01-02</e><f>true</f><g><h>1</h></g></row>
        <row><a>1.5</a><b>x</b><c u="1">2</c><d>5</d><e>2024-01-02T00:00:00</e><f>1</f><g/></row></r>"#;
    let files = TextFiles::new("xml", &[("types", TYPES), ("merge", MERGE)])?;
    for (name, options, expected) in [
        (
            "types",
            "",
            "a:bigint,b:double,c:double,d:timestamp,e:string,f:double,g:bigint,i:string,j:string,\
             k:boolean,n:timestamp,o:bigint",
        ),
        (
            "types",
            ", prefersDecimal => true, preferDate => false, ignoreSurroundingSpaces => false",
            "a:bigint,b:decimal(2,1),c:decimal(20,0),d:date,e:string,f:double,g:bigint,\
             i:decimal(4,0),j:string,k:boolean,n:date,o:string",
        ),
        (
            "merge",
            "",
            "a:double,b:string,c:struct<_VALUE:bigint,_u:bigint>,d:string,e:timestamp,f:string,\
             g:struct<h:bigint>",
        ),
        (
            "merge",
            ", excludeAttribute => true, prefersDecimal => true",
            "a:decimal(21,1),b:string,c:bigint,d:string,e:timestamp,f:string,g:struct<h:bigint>",
        ),
        (
            "merge",
            ", attributePrefix => '@', valueTag => 'v', nullValue => '1'",
            "a:double,b:string,c:struct<@u:string,v:bigint>,d:string,e:timestamp,f:string,\
             g:struct<h:bigint>",
        ),
        (
            "merge",
            ", inferSchema => false",
            "a:string,b:string,c:struct<_VALUE:string,_u:string>,d:string,e:string,f:string,\
             g:struct<h:string>",
        ),
    ] {
        let types = read(&files, name, &format!("rowTag => 'row'{options}")).await?;
        assert_eq!(types[0], expected, "{name} {options}");
    }
    let rows = read(&files, "merge", "rowTag => 'row'").await?;
    assert_eq!(
        rows[1..],
        [
            "{1.0, 1, {1, null}, <x>1</x>, 2024-01-02 00:00:00, true, {1}}",
            "{1.5, x, {2, 1}, 5, 2024-01-02 00:00:00, 1, {null}}",
        ]
    );
    Ok(())
}

#[tokio::test]
async fn views_and_tables_read_xml() -> Result<()> {
    let files = TextFiles::new("xml", &[("t/a.xml", "<r><row><a>1</a></row></r>")])?;
    let (tables, path) = (&files.tables, files.path("t"));
    let options = format!("USING xml OPTIONS (rowTag 'row', path '{path}')");
    for (name, statement) in [
        ("v", format!("CREATE TEMPORARY VIEW v {options}")),
        ("t", format!("CREATE TABLE t (a INT) {options}")),
    ] {
        tables.sql(&statement).await?;
        let rows = tables.sql(&format!("SELECT a + 1 FROM {name}")).await?;
        assert_eq!(rows_of(&rows)?, ["2"], "{name}");
    }
    Ok(())
}

#[tokio::test]
async fn the_schema_of_a_text() -> Result<()> {
    let tables = Tables::new()?;
    for (arguments, expected) in [
        ("'<p/>'", "STRUCT<>"),
        ("''", "STRUCT<_corrupt_record: STRING>"),
        (
            "'<p', map('columnNameOfCorruptRecord', 'cr')",
            "STRUCT<cr: STRING>",
        ),
        ("'<p>1</p>'", "STRUCT<_VALUE: BIGINT>"),
        ("'<p><a b=\"1\"> </a></p>'", "STRUCT<a: STRUCT<_b: BIGINT>>"),
        (
            "'<p><a b=\"1\"><c>2</c>t</a><a-b>1</a-b></p>'",
            "STRUCT<a: STRUCT<_VALUE: STRING, _b: BIGINT, c: BIGINT>, `a-b`: BIGINT>",
        ),
        (
            "'<p><a>1</a><a>x</a></p>', map('inferSchema', 'false')",
            "STRUCT<a: ARRAY<STRING>>",
        ),
        (
            "concat('<p>', '<a>1,5</a><b>2.50</b></p>'), map('prefersDecimal', 'true')",
            "STRUCT<a: DECIMAL(2,0), b: DECIMAL(3,2)>",
        ),
    ] {
        let rows = tables
            .sql(&format!("SELECT schema_of_xml({arguments})"))
            .await?;
        assert_eq!(rows_of(&rows)?, [expected], "{arguments}");
    }
    let sql = "SELECT from_xml('<p><a>1</a></p>', schema_of_xml('<p><a>1</a></p>')).a + 1";
    assert_eq!(rows_of(&tables.sql(sql).await?)?, ["2"]);
    for (arguments, error) in [
        ("NULL", "UNEXPECTED_NULL"),
        ("1", "UNEXPECTED_INPUT_TYPE"),
        (
            "'<p', map('mode', 'FAILFAST')",
            "MALFORMED_RECORD_IN_PARSING",
        ),
        ("'<p', map('mode', 'DROPMALFORMED')", "DROPMALFORMED mode"),
        ("string(id)) FROM range(1", "NON_FOLDABLE_INPUT"),
    ] {
        let failed = tables
            .sql(&format!("SELECT schema_of_xml({arguments})"))
            .await;
        assert!(
            failed.is_err_and(|e| e.to_string().contains(error)),
            "{arguments}"
        );
    }
    Ok(())
}
