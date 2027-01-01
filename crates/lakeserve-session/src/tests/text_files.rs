//! Files of text formats that tests read with options.

use std::fs;

use super::tables::{Result, Tables, rows_of};

pub(super) struct TextFiles {
    pub(super) tables: Tables,
    format: &'static str,
}

impl TextFiles {
    pub(super) fn new(format: &'static str, files: &[(&str, &str)]) -> Result<Self> {
        let tables = Tables::new()?;
        for (name, text) in files {
            let path = tables.dir.path().join(name);
            fs::create_dir_all(path.parent().unwrap_or(&path))?;
            fs::write(path, text)?;
        }
        Ok(Self { tables, format })
    }

    /// The path of a file or folder.
    pub(super) fn path(&self, name: &str) -> String {
        self.tables.dir.path().join(name).display().to_string()
    }

    /// The rows of `select` from a file or folder that is read with `options`.
    pub(super) async fn rows(
        &self,
        select: &str,
        name: &str,
        options: &str,
    ) -> Result<Vec<String>> {
        let (format, path) = (self.format, self.path(name));
        let comma = if options.is_empty() { "" } else { ", " };
        let sql = format!("SELECT {select} FROM read_{format}('{path}'{comma}{options})");
        rows_of(&self.tables.sql(&sql).await?)
    }
}
