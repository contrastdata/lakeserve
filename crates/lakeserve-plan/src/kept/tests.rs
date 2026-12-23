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

#[test]
fn the_text_of_options_has_each_of_them() -> PlanResult<()> {
    let mut options = default_session_options();
    let text = options_text(&options);
    let entries = option_entries(&options).collect::<Vec<_>>();
    assert!(entries.len() > 200, "{}", entries.len());
    for entry in entries {
        let key = entry
            .key
            .strip_prefix("lakeserve.")
            .unwrap_or(entry.key.as_str());
        let written = match &entry.value {
            Some(value) => format!(";{key}={}:{value};", value.len()),
            None => format!(";{key};"),
        };
        assert!(format!(";{text}").contains(&written), "{written}");
    }
    for (key, value) in [
        ("datafusion.execution.target_partitions", "3"),
        ("datafusion.execution.batch_size", "77"),
        ("lakeserve.reuse.enabled", "false"),
        ("lakeserve.max_staleness_secs", "5"),
    ] {
        let before = options_text(&options);
        options.set(key, value)?;
        assert_ne!(options_text(&options), before, "{key}");
    }
    Ok(())
}

#[test]
fn verifying_finds_another_plan_and_other_names() -> PlanResult<()> {
    let kept = KeptPlan {
        plan: plan(1)?,
        fields: Some(vec!["value".to_string()]),
        files: vec![],
        last_alias: 0,
        bytes: 0,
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
fn a_plan_too_large_is_not_kept() -> PlanResult<()> {
    let plans = KeptPlans::default();
    let key = |user: &str| Key {
        hash: 0,
        session: SessionKey {
            options: String::new(),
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
            files: vec![],
            last_alias: 0,
            bytes,
        })
    };
    plans.insert(key("a"), kept(MAX_PLAN_BYTES + 1)?);
    assert_eq!(plans.len(), 0);
    plans.insert(key("a"), kept(MIN_PLAN_BYTES)?);
    assert_eq!(plans.len(), 1);
    // Keys that hash alike are told apart by what they hold.
    assert!(plans.get(&key("a")).is_some());
    assert!(plans.get(&key("b")).is_none());
    Ok(())
}
