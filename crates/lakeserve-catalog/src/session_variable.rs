//! The variables that a session declares with `DECLARE VARIABLE`, which its queries read by name.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock};

use datafusion::arrow::datatypes::FieldRef;
use datafusion_common::ScalarValue;
use datafusion_expr::Expr;

use crate::error::{CatalogError, CatalogObject, CatalogResult};

/// The namespace that variables are in, which their names can have in front.
const NAMESPACE: [&str; 2] = ["system", "session"];

/// A variable with its current value.
#[derive(Debug, Clone)]
pub struct SessionVariable {
    /// The name as it was declared.
    name: String,
    /// The type of the value, with what its metadata tells of it, such as the units of an interval.
    field: FieldRef,
    value: ScalarValue,
    /// What `DEFAULT` stands for in an assignment.
    default: Expr,
}

impl SessionVariable {
    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn field(&self) -> &FieldRef {
        &self.field
    }

    pub fn value(&self) -> &ScalarValue {
        &self.value
    }

    pub fn default(&self) -> &Expr {
        &self.default
    }
}

/// The variables of a session, by their names in lower case.
#[derive(Debug, Default)]
pub struct SessionVariables(RwLock<HashMap<String, Arc<SessionVariable>>>);

impl SessionVariables {
    /// The name in `parts` of a variable, without the namespace of variables if that is in front.
    /// None if another namespace is.
    pub fn unqualified<T: AsRef<str>>(parts: &[T]) -> Option<&str> {
        let (name, namespace) = parts.split_last()?;
        let expected = NAMESPACE.get(NAMESPACE.len().checked_sub(namespace.len())?..)?;
        namespace
            .iter()
            .zip(expected)
            .all(|(part, expected)| part.as_ref().eq_ignore_ascii_case(expected))
            .then_some(name.as_ref())
    }

    /// Declares a variable by each of `names`, all with the same type, default and value.
    pub fn declare(
        &self,
        names: &[String],
        field: &FieldRef,
        value: &ScalarValue,
        default: &Expr,
        replace: bool,
    ) -> CatalogResult<()> {
        Self::check_distinct(names)?;
        let mut variables = self.0.write().map_err(poisoned)?;
        if !replace && let Some(name) = names.iter().find(|x| variables.contains_key(&key(x))) {
            return Err(CatalogError::AlreadyExists(
                CatalogObject::SessionVariable,
                name.clone(),
            ));
        }
        for name in names {
            let variable = SessionVariable {
                name: name.clone(),
                field: field.clone(),
                value: value.clone(),
                default: default.clone(),
            };
            variables.insert(key(name), Arc::new(variable));
        }
        Ok(())
    }

    /// Gives each variable of `names` its value, which has the variable's type.
    pub fn assign(&self, names: &[String], values: Vec<ScalarValue>) -> CatalogResult<()> {
        let mut variables = self.0.write().map_err(poisoned)?;
        // None changes if one is missing.
        if let Some(name) = names.iter().find(|x| !variables.contains_key(&key(x))) {
            return Err(not_found(name));
        }
        for (name, value) in names.iter().zip(values) {
            if let Some(variable) = variables.get_mut(&key(name)) {
                Arc::make_mut(variable).value = value;
            }
        }
        Ok(())
    }

    pub fn remove(&self, name: &str, if_exists: bool) -> CatalogResult<()> {
        let mut variables = self.0.write().map_err(poisoned)?;
        if variables.remove(&key(name)).is_none() && !if_exists {
            return Err(not_found(name));
        }
        Ok(())
    }

    pub fn find(&self, name: &str) -> CatalogResult<Option<Arc<SessionVariable>>> {
        let variables = self.0.read().map_err(poisoned)?;
        // Most sessions have none, and queries look here for each name that they do not know.
        if variables.is_empty() {
            return Ok(None);
        }
        Ok(variables.get(&key(name)).cloned())
    }

    pub fn get(&self, name: &str) -> CatalogResult<Arc<SessionVariable>> {
        self.find(name)?.ok_or_else(|| not_found(name))
    }

    /// Refuses names that are the same without regard to case.
    pub fn check_distinct(names: &[String]) -> CatalogResult<()> {
        let mut seen = HashSet::new();
        match names.iter().find(|name| !seen.insert(key(name))) {
            Some(name) => Err(CatalogError::InvalidArgument(format!(
                "variable {name} appears more than once"
            ))),
            None => Ok(()),
        }
    }
}

fn key(name: &str) -> String {
    name.to_lowercase()
}

fn not_found(name: &str) -> CatalogError {
    CatalogError::NotFound(CatalogObject::SessionVariable, name.to_string())
}

fn poisoned(error: impl std::fmt::Display) -> CatalogError {
    CatalogError::Internal(error.to_string())
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion_expr::lit;

    use super::*;

    fn declare(variables: &SessionVariables, names: &[&str], replace: bool) -> CatalogResult<()> {
        let names: Vec<_> = names.iter().map(|x| x.to_string()).collect();
        let field = Arc::new(Field::new("value", DataType::Int32, true));
        variables.declare(&names, &field, &ScalarValue::from(1), &lit(1), replace)
    }

    #[test]
    fn names_have_the_namespace_of_variables_or_none() {
        let name = |parts: &[&str]| SessionVariables::unqualified(parts).map(str::to_string);
        assert_eq!(name(&["a"]), Some("a".to_string()));
        assert_eq!(name(&["Session", "a"]), Some("a".to_string()));
        assert_eq!(name(&["SYSTEM", "session", "a"]), Some("a".to_string()));
        assert_eq!(name(&["system", "a"]), None);
        assert_eq!(name(&["builtin", "session", "a"]), None);
        assert_eq!(name(&["x", "system", "session", "a"]), None);
        assert_eq!(name(&[]), None);
    }

    #[test]
    fn variables_are_found_without_regard_to_case() {
        let variables = SessionVariables::default();
        declare(&variables, &["Total"], false).unwrap();
        assert_eq!(variables.get("TOTAL").unwrap().name(), "Total");
        assert!(declare(&variables, &["total"], false).is_err());
        declare(&variables, &["total"], true).unwrap();
        assert!(declare(&variables, &["a", "A"], true).is_err());
        variables.remove("TOTAL", false).unwrap();
        assert!(variables.remove("total", false).is_err());
        variables.remove("total", true).unwrap();
    }

    #[test]
    fn an_assignment_changes_all_variables_or_none() {
        let variables = SessionVariables::default();
        declare(&variables, &["a", "b"], false).unwrap();
        let assign = |names: &[&str]| {
            let names: Vec<_> = names.iter().map(|x| x.to_string()).collect();
            variables.assign(&names, vec![ScalarValue::from(5), ScalarValue::from(6)])
        };
        assert!(assign(&["a", "missing"]).is_err());
        assert_eq!(variables.get("a").unwrap().value(), &ScalarValue::from(1));
        assign(&["B", "a"]).unwrap();
        assert_eq!(variables.get("a").unwrap().value(), &ScalarValue::from(6));
        assert_eq!(variables.get("b").unwrap().value(), &ScalarValue::from(5));
    }
}
