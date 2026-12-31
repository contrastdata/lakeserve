use datafusion_common::DFSchema;
use datafusion_expr::{EmptyRelation, LogicalPlanBuilder, lit};
use lakeserve_common_datafusion::options::option_entries;
use lakeserve_execution::options::default_session_options;

use super::*;
use crate::error::PlanError;

fn plan(value: i64) -> Result<LogicalPlan> {
    LogicalPlanBuilder::from(LogicalPlan::EmptyRelation(EmptyRelation {
        produce_one_row: true,
        schema: Arc::new(DFSchema::empty()),
    }))
    .project([lit(value).alias("value")])?
    .build()
}

/// Values that some option or other takes.
const VALUES: [&str; 33] = [
    "true",
    "false",
    "1",
    "2",
    "77",
    "0.5",
    "0.25",
    "4194304",
    "Asia/Tokyo",
    "zstd",
    "zstd(3)",
    "lz4_frame",
    "snappy",
    "none",
    "page",
    "plain",
    "2.0",
    "ns",
    "ms",
    "mysql",
    "tree",
    "json",
    "summary",
    "dev",
    "rows",
    "timing",
    "iso8601",
    "last_win",
    "with_history",
    "midpoint",
    "start_offset",
    "off",
    "other",
];

/// Sessions are told apart by this text alone, so no `Debug` may hide or shorten a value.
#[test]
fn the_text_of_options_has_each_of_them() -> PlanResult<()> {
    let options = default_session_options();
    let extensions = options.extensions.iter().map(|(prefix, _)| prefix);
    assert_eq!(extensions.collect::<Vec<_>>(), ["lakeserve"]);
    let text = options_text(&options);
    let entries = option_entries(&options).collect::<Vec<_>>();
    assert!(entries.len() > 200, "{}", entries.len());
    let mut unchanged = vec![];
    for entry in entries {
        let changed = VALUES.iter().find_map(|value| {
            let mut options = options.clone();
            options.set(&entry.key, value).ok()?;
            option_entries(&options)
                .find(|changed| changed.key == entry.key)
                .is_some_and(|changed| changed.value != entry.value)
                .then(|| options_text(&options))
        });
        match changed {
            Some(changed) => assert_ne!(changed, text, "{}", entry.key),
            None => unchanged.push(entry.key),
        }
    }
    assert_eq!(unchanged, Vec::<String>::new());
    Ok(())
}

#[test]
fn verifying_finds_another_plan_and_other_names() -> PlanResult<()> {
    let kept = KeptPlan {
        plan: plan(1)?,
        fields: Some(vec!["value".to_string()]),
        inputs: Default::default(),
        template: None,
        last_alias: 0,
        bytes: 0,
        physical: Default::default(),
    };
    kept.verify(&plan(1)?, Some(&["value".to_string()]))?;
    for (plan, field) in [(plan(2)?, "value"), (plan(1)?, "other")] {
        let Err(error) = kept.verify(&plan, Some(&[field.to_string()])) else {
            return Err(PlanError::internal("another plan passed"));
        };
        assert!(error.to_string().contains("keep_plans"), "{error}");
    }
    Ok(())
}

#[test]
fn a_server_keeps_plans_within_a_part_of_its_memory() {
    const MIB: usize = 1 << 20;
    for (memory, kept) in [
        (MemoryLimit::Infinite, 32),
        (MemoryLimit::Finite(1024 * MIB), 32),
        (MemoryLimit::Finite(8192 * MIB), 128),
        (MemoryLimit::Finite(65536 * MIB), 256),
    ] {
        let plans = KeptPlans::within(memory);
        let kept = Some((kept * MIB) as u64);
        assert_eq!(plans.plans.policy().max_capacity(), kept);
        assert_eq!(plans.physical.policy().max_capacity(), kept);
    }
}

#[test]
fn a_plan_too_large_is_not_kept() -> PlanResult<()> {
    let plans = KeptPlans::default();
    let key = |user: &str| Key {
        hash: 0,
        cores: None,
        session: SessionKey {
            options: Arc::new(OptionsText::new(String::new())),
            automatic_distinct_rewrite: None,
            default_catalog: Arc::from("catalog"),
            default_database: Namespace {
                head: Arc::from("database"),
                tail: vec![],
            },
        },
        config: Arc::new(PlanConfig {
            session_user_id: user.to_string(),
            ..PlanConfig::default()
        }),
        query: Arc::new(spec::QueryPlan::new(spec::QueryNode::Empty {
            produce_one_row: true,
        })),
    };
    let kept = |bytes| -> Result<KeptPlan> {
        Ok(KeptPlan {
            plan: plan(1)?,
            fields: None,
            inputs: Default::default(),
            template: None,
            last_alias: 0,
            bytes,
            physical: Default::default(),
        })
    };
    plans.insert(key("a"), Arc::new(kept(MAX_PLAN_BYTES + 1)?));
    assert_eq!(plans.len(), 0);
    plans.insert(key("a"), Arc::new(kept(MIN_PLAN_BYTES)?));
    assert_eq!(plans.len(), 1);
    // Keys that hash alike are told apart by what they hold.
    assert!(plans.get(&key("a")).is_some());
    assert!(plans.get(&key("b")).is_none());
    Ok(())
}
