use std::collections::HashSet;
use std::sync::{Mutex, PoisonError};

use crate::extension::SessionExtension;

/// The most user-defined types that a session keeps. Past it, a type that the session's client
/// gives is sent back to it as its SQL type.
const MAX_CLIENT_USER_DEFINED_TYPES: usize = 1024;

/// The user-defined types that a session's client gave in its own plans, by the UDT metadata
/// that the plan resolver keeps for each in Arrow field metadata.
///
/// A PySpark client loads the Python class of every user-defined type in a schema it receives,
/// and unpickles the serialized class when it cannot import the class by name. A schema sent to
/// the client therefore keeps a user-defined type only when the session's client gave that exact
/// type itself. UDT metadata from anywhere else, such as a file's embedded Arrow schema or a view
/// that another session created, is not trusted, and the column is sent as its SQL type.
#[derive(Debug, Default)]
pub struct ClientUserDefinedTypes {
    types: Mutex<HashSet<String>>,
}

impl ClientUserDefinedTypes {
    pub fn new() -> Self {
        Self::default()
    }

    /// Records the UDT metadata of a user-defined type that the session's client gave.
    pub fn insert(&self, metadata: &str) {
        // A set of strings is whole even if a thread panicked while holding the lock.
        let mut types = self.types.lock().unwrap_or_else(PoisonError::into_inner);
        if types.len() < MAX_CLIENT_USER_DEFINED_TYPES && !types.contains(metadata) {
            types.insert(metadata.to_string());
        }
    }

    /// Whether the session's client gave no user-defined type.
    pub fn is_empty(&self) -> bool {
        self.types
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    }

    /// Whether the session's client gave the user-defined type of this UDT metadata.
    pub fn contains(&self, metadata: &str) -> bool {
        self.types
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(metadata)
    }
}

impl SessionExtension for ClientUserDefinedTypes {
    fn name() -> &'static str {
        "ClientUserDefinedTypes"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_client_user_defined_types_holds_what_was_given() {
        let types = ClientUserDefinedTypes::new();
        types.insert(r#"{"python_class":"app.PointUDT"}"#);
        assert!(types.contains(r#"{"python_class":"app.PointUDT"}"#));
        assert!(!types.contains(r#"{"python_class":"app.OtherUDT"}"#));
    }

    #[test]
    fn test_client_user_defined_types_is_bounded() {
        let types = ClientUserDefinedTypes::new();
        for i in 0..=MAX_CLIENT_USER_DEFINED_TYPES {
            types.insert(&i.to_string());
        }
        assert!(types.contains("0"));
        assert!(!types.contains(&MAX_CLIENT_USER_DEFINED_TYPES.to_string()));
    }
}
