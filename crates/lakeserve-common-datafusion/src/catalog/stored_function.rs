//! The functions that a catalog keeps. No catalog has a place for functions whose bodies are SQL
//! that all engines agree on, so each is a property of its database, which every catalog has and
//! which no statement shows.

use datafusion_common::{Result, plan_datafusion_err};
use serde::{Deserialize, Serialize};

use super::FunctionStatus;

const PREFIX: &str = "lakeserve.function.";

/// A function as its database has it, with what of the session that created it its body depends on,
/// so that it means the same in every session.
#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredFunction {
    /// The statement that creates it, without the database in its name.
    pub definition: String,
    /// What calls give it and what it returns, as `DESCRIBE FUNCTION` shows it.
    pub signature: String,
    pub comment: Option<String>,
    pub body: String,
    /// The catalog and the namespace that the names without one in the body are of.
    pub namespace: Vec<String>,
    /// The settings that the body depends on.
    pub settings: Vec<(String, String)>,
}

impl StoredFunction {
    /// The property of the function `name`, which is in lower case.
    pub fn property(name: &str) -> String {
        format!("{PREFIX}{name}")
    }

    /// The function that the property `key` is of, if it is one of a function.
    pub fn name_of(key: &str) -> Option<&str> {
        key.strip_prefix(PREFIX)
    }

    pub fn to_record(&self) -> Result<String> {
        serde_json::to_string(self)
            .map_err(|error| plan_datafusion_err!("cannot store the function: {error}"))
    }

    pub fn from_record(name: &str, record: &str) -> Result<Self> {
        serde_json::from_str(record).map_err(|error| {
            plan_datafusion_err!("cannot read the stored function `{name}`: {error}")
        })
    }

    pub fn status(&self, name: String, catalog: String, namespace: Vec<String>) -> FunctionStatus {
        FunctionStatus {
            catalog: Some(catalog),
            namespace: Some(namespace),
            class_name: "sqlFunction.".to_string(),
            is_temporary: false,
            ..FunctionStatus::sql(
                name,
                self.signature.clone(),
                self.comment.as_deref(),
                &self.body,
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_record_gives_the_function() -> Result<()> {
        let function = StoredFunction {
            definition: "CREATE FUNCTION `f`(x INT) RETURN x + 1".to_string(),
            signature: "f(x INT) RETURNS INT".to_string(),
            comment: None,
            body: "x + 1".to_string(),
            namespace: vec!["spark_catalog".to_string(), "default".to_string()],
            settings: vec![("spark.sql.ansi.enabled".to_string(), "true".to_string())],
        };
        let property = StoredFunction::property("f");
        assert_eq!(StoredFunction::name_of(&property), Some("f"));
        assert_eq!(StoredFunction::name_of("owner"), None);
        let record = function.to_record()?;
        assert_eq!(StoredFunction::from_record("f", &record)?, function);
        assert!(StoredFunction::from_record("f", "{}").is_err());
        Ok(())
    }
}
