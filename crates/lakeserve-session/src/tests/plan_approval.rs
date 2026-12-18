//! The approved plans of the benchmark statements that the server plans tests compare with.

use std::collections::HashMap;
use std::ffi::OsStr;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use datafusion::physical_plan::{ExecutionPlan, displayable};

use super::server_plans::Suite;
use super::tables::Result;

/// The environment variable that, set, writes the plans of the benchmark statements as their
/// approved plans rather than comparing them, as Spark's `SPARK_GENERATE_GOLDEN_FILES` does.
const APPROVE_PLANS: &str = "LAKESERVE_APPROVE_PLANS";

/// The approved final plans of a suite's statements, one file each, as Spark's
/// `PlanStabilitySuite` and Trino's `BaseCostBasedPlanTest` keep theirs: a change to the optimizer
/// that changes a benchmark plan shows the plans it changes in its diff, so that a fix for one
/// query that changes others is seen where it is reviewed, not when they are next timed.
pub(super) struct ApprovedPlans {
    dir: PathBuf,
    approve: bool,
    changed: Vec<String>,
}

impl ApprovedPlans {
    pub(super) fn of(suite: Suite) -> Result<Self> {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("src/tests/approved_plans")
            .join(suite.directory());
        let approve = std::env::var_os(APPROVE_PLANS).is_some();
        if approve {
            fs::create_dir_all(&dir)?;
        }
        Ok(Self {
            dir,
            approve,
            changed: vec![],
        })
    }

    fn file(&self, name: &str) -> PathBuf {
        self.dir.join(format!("{name}.txt"))
    }

    /// Compares `plan`, the final plan of statement `name`, with its approved plan, or approves it.
    pub(super) fn check(&mut self, name: &str, plan: &Arc<dyn ExecutionPlan>) -> Result<()> {
        let text = approved_text(plan);
        if name == "19" && self.dir.ends_with("tpch") {
            assert!(text.contains("CASE"), "{text}");
        }
        let file = self.file(name);
        if self.approve {
            fs::write(&file, text)?;
        } else if fs::read_to_string(&file).ok().as_deref() != Some(text.as_str()) {
            eprintln!("BEGIN APPROVAL {name}\n{text}END APPROVAL");
            self.changed.push(name.to_string());
        }
        Ok(())
    }

    /// Which plans changed, or approves only the plans of `statements`.
    pub(super) fn finish(self, statements: &[(String, String)]) -> Result<Option<String>> {
        if self.approve {
            for entry in fs::read_dir(&self.dir)? {
                let path = entry?.path();
                let known = path.file_stem().is_some_and(|stem| {
                    statements.iter().any(|(name, _)| stem == OsStr::new(name))
                });
                if !known {
                    fs::remove_file(path)?;
                }
            }
            return Ok(None);
        }
        if self.changed.is_empty() {
            return Ok(None);
        }
        Ok(Some(format!(
            "the plans of {:?} differ from those approved in {}: if the change is intended, \
             approve them with {APPROVE_PLANS}=1 and review their diff",
            self.changed,
            self.dir.display(),
        )))
    }
}

/// The text of a plan as approved: its operators with their details, without what differs from
/// one planning to the next, the files of its scans and the numbers of its generated names.
fn approved_text(plan: &Arc<dyn ExecutionPlan>) -> String {
    let text = displayable(plan.as_ref()).indent(true).to_string();
    let mut lines = vec![];
    let mut names = HashMap::new();
    for line in text.lines() {
        lines.push(renumbered(&without_file_groups(line), &mut names));
    }
    lines.join("\n") + "\n"
}

/// `line` without the files that a scan reads, which name the test's temporary directory.
fn without_file_groups(line: &str) -> String {
    const START: &str = "file_groups={";
    let Some(start) = line.find(START) else {
        return line.to_string();
    };
    let mut depth = 0;
    let mut end = line.len();
    for (offset, character) in line[start + START.len() - 1..].char_indices() {
        match character {
            '{' => depth += 1,
            '}' => {
                depth -= 1;
                if depth == 0 {
                    end = start + START.len() - 1 + offset + 1;
                    break;
                }
            }
            _ => {}
        }
    }
    let rest = line[end..].strip_prefix(", ").unwrap_or(&line[end..]);
    format!("{}{rest}", &line[..start])
}

/// `line` with each generated name, `#` and a number, numbered by its first appearance in the plan
/// rather than by the planning's count of names, which earlier statements advance.
fn renumbered(line: &str, names: &mut HashMap<String, usize>) -> String {
    let mut out = String::with_capacity(line.len());
    let mut characters = line.char_indices().peekable();
    while let Some((index, character)) = characters.next() {
        out.push(character);
        if character != '#' {
            continue;
        }
        let digits = line[index + 1..]
            .chars()
            .take_while(char::is_ascii_digit)
            .count();
        if digits == 0 {
            continue;
        }
        let name = &line[index + 1..index + 1 + digits];
        let next = names.len();
        let number = *names.entry(name.to_string()).or_insert(next);
        out.push_str(&number.to_string());
        for _ in 0..digits {
            characters.next();
        }
    }
    out
}
