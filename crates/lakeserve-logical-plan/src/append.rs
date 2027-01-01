//! Appends to an existing table, and which of them a server may buffer: those whose rows come
//! with the statement, as VALUES or a client's local relation, with no write options of the
//! statement but the table's location. A server that buffers them commits the rows of many
//! statements together, once it knows the table by its ID.

use std::fmt::Formatter;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::datasource::{MemTable, source_as_provider};
use datafusion_common::{DFSchemaRef, Result, TableReference, not_impl_err};
use datafusion_expr::{Expr, Extension, LogicalPlan, UNNAMED_TABLE, UserDefinedLogicalNodeCore};
use lakeserve_common_datafusion::catalog::{LakehouseExecutionContext, TableSchemaVersion};
use lakeserve_common_datafusion::command::CommandOutput;
use lakeserve_common_datafusion::utils::items::ItemTaker;
use lakeserve_source::append::{AppendTable, ProducerBatch};
use lakeserve_source::datasource::{OptionLayer, SinkInfo, SinkMode};

use crate::barrier::BarrierNode;

/// An append that a server may buffer.
#[derive(Debug, Clone)]
pub struct BufferableAppend<'a> {
    /// The table, as the statement named it.
    pub table: &'a [String],
    pub version: TableSchemaVersion,
    /// Properties of this table as resolved for the write, excluding client write options.
    pub properties: &'a [(String, String)],
    /// The statement's rows, cast and fitted to the table.
    pub input: &'a LogicalPlan,
    /// What the statement answers.
    pub output: CommandOutput,
}

impl<'a> BufferableAppend<'a> {
    /// The append of `input` to `table`, if a server may buffer it.
    pub fn new(
        input: &'a LogicalPlan,
        table: Option<&'a LakehouseExecutionContext>,
        options: &'a [OptionLayer],
        output: CommandOutput,
    ) -> Option<Self> {
        let table = table?;
        let eligible = matches!(output, CommandOutput::Empty | CommandOutput::Count)
            // The buffer runs in a server session and cannot carry a caller's credentials.
            && !table.has_session_credentials()
            && options.iter().all(|layer| match layer {
                OptionLayer::TablePropertyList { .. } | OptionLayer::TableLocation { .. } => true,
                OptionLayer::OptionList { items } => items.iter().all(|(key, _)| key == "path"),
                _ => false,
            })
            && rows_come_with_the_statement(input);
        eligible.then_some(Self {
            table: table.catalog_table(),
            version: table.schema_version?,
            properties: options
                .iter()
                .find_map(|layer| match layer {
                    OptionLayer::TablePropertyList { items } => Some(items.as_slice()),
                    _ => None,
                })
                .unwrap_or_default(),
            input,
            output,
        })
    }
}

/// Whether every row of `plan` comes from the statement itself: its leaves, subqueries' included,
/// are VALUES, empty relations and tables held in memory, as a client's local relation is.
fn rows_come_with_the_statement(plan: &LogicalPlan) -> bool {
    let mut only_rows = true;
    let _ = plan.apply_with_subqueries(|node| {
        only_rows = match node {
            LogicalPlan::Values(_) | LogicalPlan::EmptyRelation(_) => true,
            LogicalPlan::TableScan(scan) => {
                scan.table_name == TableReference::bare(UNNAMED_TABLE)
                    && source_as_provider(&scan.source)
                        .is_ok_and(|provider| provider.is::<MemTable>())
            }
            LogicalPlan::Extension(_) => false,
            node => !node.inputs().is_empty(),
        };
        Ok(if only_rows {
            TreeNodeRecursion::Continue
        } else {
            TreeNodeRecursion::Stop
        })
    });
    only_rows
}

/// The write of type `T` that `plan` is, alone or in a barrier that runs nothing else.
pub fn as_write<T: 'static>(plan: &LogicalPlan) -> Option<&T> {
    let LogicalPlan::Extension(Extension { node }) = plan else {
        return None;
    };
    match node.as_any().downcast_ref::<BarrierNode>() {
        Some(barrier) if barrier.preconditions().is_empty() && barrier.completions().is_empty() => {
            as_write(barrier.plan())
        }
        Some(_) => None,
        None => node.as_any().downcast_ref(),
    }
}

/// Appends the rows of `input` to a source's [`AppendTable`] in one commit. A source returns this
/// from [`create_writer`](lakeserve_source::datasource::DataSource::create_writer).
#[derive(Clone, Debug)]
pub struct AppendNode {
    input: Arc<LogicalPlan>,
    table: Arc<dyn AppendTable>,
    target: Option<LakehouseExecutionContext>,
    options: Vec<OptionLayer>,
    output: CommandOutput,
    producers: Vec<ProducerBatch>,
    schema: DFSchemaRef,
}

impl AppendNode {
    /// The append that `info` describes, to the `table` it names.
    pub fn try_new(info: SinkInfo, table: Arc<dyn AppendTable>) -> Result<Self> {
        if !matches!(info.mode, SinkMode::Append) {
            return not_impl_err!("this table only takes appends");
        }
        let output = if info.sql_insert {
            CommandOutput::Empty
        } else {
            CommandOutput::Count
        };
        Ok(Self {
            input: Arc::new(info.input),
            table,
            target: info.lakehouse_table,
            options: info.options,
            output,
            producers: vec![],
            schema: output.df_schema(),
        })
    }

    pub fn into_plan(self) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(self),
        })
    }

    pub fn table(&self) -> &Arc<dyn AppendTable> {
        &self.table
    }

    pub fn output(&self) -> CommandOutput {
        self.output
    }

    pub fn producers(&self) -> &[ProducerBatch] {
        &self.producers
    }

    /// This append, if a server may buffer it.
    pub fn bufferable(&self) -> Option<BufferableAppend<'_>> {
        BufferableAppend::new(
            &self.input,
            self.target.as_ref(),
            &self.options,
            self.output,
        )
    }

    /// This append as the commit of buffered rows, which advances `producers` and answers with
    /// the row count and snapshot ID.
    pub fn buffered(&self, producers: Vec<ProducerBatch>) -> LogicalPlan {
        let output = CommandOutput::Appended;
        Self {
            output,
            producers,
            schema: output.df_schema(),
            ..self.clone()
        }
        .into_plan()
    }
}

impl PartialEq for AppendNode {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.table, &other.table)
            && self.input == other.input
            && self.target == other.target
            && self.options == other.options
            && self.output == other.output
            && self.producers == other.producers
    }
}

impl Eq for AppendNode {}

impl Hash for AppendNode {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.input.hash(state);
        self.output.hash(state);
        self.producers.hash(state);
    }
}

impl PartialOrd for AppendNode {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        (self == other).then_some(std::cmp::Ordering::Equal)
    }
}

impl UserDefinedLogicalNodeCore for AppendNode {
    fn name(&self) -> &str {
        "Append"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![self.input.as_ref()]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "Append")?;
        if let Some(target) = &self.target {
            write!(f, ": {}", target.catalog_table().join("."))?;
        }
        Ok(())
    }

    fn with_exprs_and_inputs(&self, exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        exprs.zero()?;
        Ok(Self {
            input: Arc::new(inputs.one()?),
            ..self.clone()
        })
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::Schema;
    use datafusion::datasource::provider_as_source;
    use datafusion_expr::LogicalPlanBuilder;

    use super::*;

    #[test]
    fn only_anonymous_client_relations_count_as_inline_rows() -> Result<()> {
        let source = provider_as_source(Arc::new(MemTable::try_new(
            Arc::new(Schema::empty()),
            vec![vec![]],
        )?));
        for (name, inline) in [(UNNAMED_TABLE, true), ("catalog_source", false)] {
            let plan = LogicalPlanBuilder::scan(name, Arc::clone(&source), None)?.build()?;
            assert_eq!(rows_come_with_the_statement(&plan), inline);
        }
        Ok(())
    }
}
