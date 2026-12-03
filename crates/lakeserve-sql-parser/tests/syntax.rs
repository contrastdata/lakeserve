use lakeserve_common::gold_data::test_gold_set;
use lakeserve_sql_parser::ast::statement::Statement;
use lakeserve_sql_parser::tree::SyntaxGraph;

#[test]
#[expect(clippy::unwrap_used)]
fn test_syntax() {
    test_gold_set(
        "tests/gold_data/syntax.json",
        |()| Ok(SyntaxGraph::build::<Statement>()),
        |e| e,
    )
    .unwrap();
}
