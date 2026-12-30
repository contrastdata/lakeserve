//! What a query's planning asked the history, by which a plan that is kept for later queries is
//! known to be the one that planning would make again: the history answers the same.

use std::cell::RefCell;
use std::future::Future;

use crate::history::{CardinalityHistory, Feedback, JoinKey};
use crate::scan::ScanTable;

/// The most questions that are remembered of a query. One that asks more joins many tables.
const MAX_QUESTIONS: usize = 256;

tokio::task_local! {
    static CONSULTED: RefCell<Consulted>;
}

#[derive(Debug, Clone, PartialEq)]
enum Question {
    Rows {
        key: JoinKey,
        tables: Box<[ScanTable]>,
        answer: Option<Feedback>,
    },
    Joins {
        leaves: Box<[JoinKey]>,
        answer: Vec<(JoinKey, Box<[JoinKey]>)>,
    },
}

/// The questions that a query's planning asked the history, with the answers it got.
#[derive(Debug, Default)]
pub struct Consulted {
    questions: Vec<Question>,
    /// Whether there were more than are remembered.
    more: bool,
}

/// `planning` run, with what it asks the history.
pub async fn consulting<F: Future>(planning: F) -> (F::Output, Consulted) {
    CONSULTED
        .scope(RefCell::default(), async {
            let planned = planning.await;
            (planned, CONSULTED.with(RefCell::take))
        })
        .await
}

fn record(question: impl FnOnce() -> Question) {
    // Nothing asks for what planning consults, unless the plan is to be kept.
    let _ = CONSULTED.try_with(|consulted| {
        let consulted = &mut *consulted.borrow_mut();
        if consulted.questions.len() == MAX_QUESTIONS {
            consulted.more = true;
            return;
        }
        let question = question();
        if !consulted.questions.contains(&question) {
            consulted.questions.push(question);
        }
    });
}

pub(super) fn asked_rows(key: JoinKey, tables: &[ScanTable], answer: Option<Feedback>) {
    record(|| Question::Rows {
        key,
        tables: tables.into(),
        answer,
    });
}

pub(super) fn asked_joins(leaves: &[JoinKey], answer: &[(JoinKey, Box<[JoinKey]>)]) {
    record(|| Question::Joins {
        leaves: leaves.into(),
        answer: answer.to_vec(),
    });
}

impl Consulted {
    /// Whether `history` answers every question as it did.
    pub fn holds(&self, history: Option<&CardinalityHistory>) -> bool {
        let Some(history) = history else {
            return self.questions.is_empty() && !self.more;
        };
        !self.more
            && self.questions.iter().all(|question| match question {
                Question::Rows {
                    key,
                    tables,
                    answer,
                } => history.lookup(*key, tables) == *answer,
                Question::Joins { leaves, answer } => history.joins_of(leaves) == *answer,
            })
    }

    /// Whether the history knew nothing of what it was asked: planning without it, or with less
    /// of it, then makes the same plan.
    pub fn nothing_known(&self) -> bool {
        !self.more
            && self.questions.iter().all(|question| match question {
                Question::Rows { answer, .. } => answer.is_none(),
                Question::Joins { answer, .. } => answer.is_empty(),
            })
    }
}
