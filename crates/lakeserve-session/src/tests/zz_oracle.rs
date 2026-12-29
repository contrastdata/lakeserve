#![allow(clippy::all)]
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;

use super::tables::{Result, Tables, rows_of};
use crate::optimizer::default_analyzer_rules;
macro_rules! say { ($($x:tt)*) => {{ use std::io::Write; let _ = writeln!(std::io::stderr(), $($x)*); }} }
#[test]
fn oracle() -> Result<()> {
    std::thread::Builder::new()
        .stack_size(256 << 20)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map(|r| r.block_on(run_all()).map_err(|e| say!("{e}")))
        })?
        .join()
        .map_err(|_| "panicked")??
        .ok();
    Err("TEMPORARY".into())
}
async fn run_all() -> Result<()> {
    let t = "(SELECT * FROM VALUES (1,1,10,'a'),(1,2,NULL,'b'),(1,3,30,'c'),(1,4,40,'a'),(2,1,NULL,'d'),(2,2,20,NULL),(2,3,5,'e'),(3,1,7,'x') AS t(g,o,x,s)) t";
    let mut tables = Tables::new()?;
    let state = SessionStateBuilder::new_from_existing(tables.session.state())
        .with_analyzer_rules(default_analyzer_rules())
        .build();
    tables.session = SessionContext::new_with_state(state);
    for file in ["winfilter.tsv", "names.tsv"] {
        let (mut same, mut both, mut n) = (0, 0, 0);
        for line in std::fs::read_to_string(format!(
            "{}/src/tests/zz/{file}",
            env!("CARGO_MANIFEST_DIR")
        ))?
        .lines()
        {
            let Some((sql, want)) = line.split_once('\t') else {
                continue;
            };
            let sql = sql.trim();
            let want = want.trim();
            let run = sql
                .replace("FROM t ", &format!("FROM {t} "))
                .replace("FROM t)", &format!("FROM {t})"));
            if std::env::var("CI").is_ok() && n % 50 == 0 {
                say!("AT {file} {n}")
            }
            let got = match tables.sql(&run).await.and_then(|b| rows_of(&b)) {
                Ok(r) => r.join("|"),
                Err(e) => format!(
                    "ERR {}",
                    e.to_string()
                        .rsplit(": ")
                        .next()
                        .unwrap_or_default()
                        .chars()
                        .take(230)
                        .collect::<String>()
                        + " // "
                        + &e.to_string()
                            .chars()
                            .skip(run.len())
                            .take(230)
                            .collect::<String>()
                ),
            };
            n += 1;
            let used = 0;
            let _ = used;
            if got == want {
                same += 1
            } else if got.starts_with("ERR") && want.starts_with("ERR") {
                both += 1;
                let class = want
                    .split(|c| c == '[' || c == ']')
                    .nth(1)
                    .unwrap_or_default();
                if !got.contains(class) {
                    say!("CLASS {sql}\n   want {want}\n   got  {got}")
                }
            } else {
                say!("DIFF {sql}\n   want {want}\n   got  {got}")
            }
        }
        say!("{file}: {n} queries, {same} same, {both} both fail");
    }
    Err("TEMPORARY".into())
}
