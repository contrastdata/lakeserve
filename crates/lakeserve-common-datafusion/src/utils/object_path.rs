use std::path::{Path, PathBuf};

use datafusion_common::{DataFusionError, Result};
use object_store::local::LocalFileSystem;
use url::Url;

/// The object store path of `url`, keeping its percent escapes as they are, except that `%20`
/// in a `file` URL is a space.
///
/// Every read, write and delete of a table's files addresses its objects through this
/// function, so that all of them use the keys the writer created: the writer form-urlencodes
/// partition values into directory names (`col=a%3Ab`), and those escapes are part of the key.
/// A local path with a space has no URL without the escape `%20`, which form-urlencoding never
/// writes (it writes a space as `+`), so in a `file` URL it names the space of the path.
pub fn url_to_object_path(url: &Url) -> Result<object_store::path::Path> {
    let is_file = url.scheme() == "file";
    let p = if is_file {
        let path = url.path().replace("%20", " ");
        if cfg!(windows) {
            // Normalize Windows drive/UNC paths without decoding literal partition escapes.
            let mut escaped = url.clone();
            escaped.set_path(&path.replace('%', "%25"));
            escaped
                .to_file_path()
                .map(|path| path.to_string_lossy().into_owned())
                .unwrap_or(path)
        } else {
            // On Unix, keep raw URL path to avoid decoding partition literals like `%3A`.
            path
        }
    } else {
        url.path().to_string()
    };
    // object_store::path::Path requires slash-delimited paths.
    let p = p.replace('\\', "/");
    let path_no_leading = p.strip_prefix('/').unwrap_or(&p);
    object_store::path::Path::parse(path_no_leading)
        .map_err(|e| DataFusionError::External(Box::new(e)))
}

/// The local path that `url`, a `file` URL, names: the file or directory that the local object
/// store keeps the object of [`url_to_object_path`] in.
pub fn file_url_to_local_path(url: &Url) -> Result<PathBuf> {
    LocalFileSystem::new()
        .path_to_filesystem(&url_to_object_path(url)?)
        .map_err(|e| DataFusionError::External(Box::new(e)))
}

/// The `file` URL of the local directory `path`, an absolute path, ending with a slash.
///
/// Fails for a path with a character other than a space that the URL escapes, such as a
/// non-ASCII letter, `%` or `#`: object keys keep such escapes as they are (see
/// [`url_to_object_path`]), so the URL's objects would be in another directory.
pub fn local_directory_url(path: &Path) -> std::result::Result<Url, String> {
    let url = Url::from_directory_path(path)
        .map_err(|()| format!("{} is not an absolute path", path.display()))?;
    match first_escaped_character(url.path()) {
        Some(c) => Err(escaped_character_error(path.display(), c)),
        None => Ok(url),
    }
}

/// Fails for `url`, the `file` URL of a local directory, if its path has an escape other than
/// `%20`, as [`local_directory_url`] fails for a path with the character it spells.
pub fn check_local_directory_url(url: &Url) -> std::result::Result<(), String> {
    match first_escaped_character(url.path()) {
        Some(c) => Err(escaped_character_error(url, c)),
        None => Ok(()),
    }
}

fn escaped_character_error(location: impl std::fmt::Display, c: char) -> String {
    format!(
        "{location} contains {c:?}, a character that a URL escapes, and of those a local warehouse can contain only a space"
    )
}

/// The character that the first escape of `path`, a URL path, other than `%20` spells, with
/// the escapes after it for a character of several bytes.
fn first_escaped_character(path: &str) -> Option<char> {
    let start = path
        .match_indices('%')
        .map(|(i, _)| i)
        .find(|&i| !path[i..].starts_with("%20"))?;
    let mut bytes = Vec::new();
    let mut rest = &path[start..];
    while let Some(byte) = rest
        .strip_prefix('%')
        .and_then(|escape| escape.get(..2))
        .and_then(|hex| u8::from_str_radix(hex, 16).ok())
    {
        bytes.push(byte);
        rest = &rest[3..];
    }
    // A `%` that starts no escape, which a parsed URL keeps as it is, spells itself.
    String::from_utf8_lossy(&bytes).chars().next().or(Some('%'))
}

#[cfg(test)]
mod tests {
    use datafusion_common::{DataFusionError, Result};
    use url::Url;

    use super::{
        check_local_directory_url, file_url_to_local_path, local_directory_url, url_to_object_path,
    };

    fn parsed(raw: &str) -> Result<Url> {
        Url::parse(raw).map_err(|e| DataFusionError::External(Box::new(e)))
    }

    #[test]
    fn object_paths_preserve_partition_escapes() -> Result<()> {
        for (root, prefix) in [
            ("file:///C:/warehouse/", "C:/warehouse/"),
            ("file:///warehouse/", "warehouse/"),
            ("s3://bucket/warehouse/", "warehouse/"),
        ] {
            for partition in [
                "key=AQI%3D",
                "key=%2Fw%3D%3D",
                "key=a%2Fb",
                "key=a%253Ab",
                "key=a+b",
            ] {
                let url = Url::parse(&format!("{root}{partition}/data.parquet"))
                    .map_err(|e| datafusion_common::DataFusionError::External(Box::new(e)))?;
                let expected = format!("{prefix}{partition}/data.parquet");
                assert_eq!(url_to_object_path(&url)?.as_ref(), expected);
            }
        }
        Ok(())
    }

    #[test]
    fn a_space_in_a_file_url_is_a_space_of_the_object_path() -> Result<()> {
        assert_eq!(
            url_to_object_path(&parsed("file:///my%20dir/p=a+b/col=a%3Ab/x%2520.parquet")?)?
                .as_ref(),
            "my dir/p=a+b/col=a%3Ab/x%2520.parquet"
        );
        assert_eq!(
            url_to_object_path(&parsed("s3://bucket/my%20dir/x.parquet")?)?.as_ref(),
            "my%20dir/x.parquet"
        );
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn a_local_directory_url_names_the_directory_its_objects_are_in() -> Result<()> {
        for path in ["/tmp/warehouse", "/tmp/my warehouse", "/tmp/a-b_c.d+e=f@g"] {
            let directory =
                local_directory_url(std::path::Path::new(path)).map_err(DataFusionError::Plan)?;
            assert!(directory.as_str().ends_with('/'), "{directory}");
            assert_eq!(
                file_url_to_local_path(&parsed(&format!("{directory}default/"))?)?,
                std::path::Path::new(path).join("default"),
            );
        }
        for (path, character) in [
            ("/tmp/Jos\u{e9}/warehouse", "'\u{e9}'"),
            ("/tmp/100%/warehouse", "'%'"),
            ("/tmp/a%20b", "'%'"),
            ("/tmp/my dir/a#b", "'#'"),
        ] {
            let error = local_directory_url(std::path::Path::new(path)).err();
            assert!(
                error
                    .as_deref()
                    .is_some_and(|error| error.contains(&format!("contains {character}"))),
                "{path}: {error:?}"
            );
        }
        assert!(local_directory_url(std::path::Path::new("warehouse")).is_err());
        Ok(())
    }

    #[test]
    fn a_local_directory_url_may_escape_only_a_space() -> Result<()> {
        for url in ["file:///tmp/warehouse/", "file:///tmp/my%20warehouse/"] {
            assert_eq!(check_local_directory_url(&parsed(url)?), Ok(()), "{url}");
        }
        for (url, character) in [
            ("file:///tmp/Jos%C3%A9/warehouse/", "'\u{e9}'"),
            ("file:///tmp/Jos\u{e9}/warehouse/", "'\u{e9}'"),
            ("file:///tmp/100%25/warehouse/", "'%'"),
            ("file:///tmp/100%/warehouse/", "'%'"),
            ("file:///tmp/a%2520b/", "'%'"),
            ("file:///tmp/my%20dir/a%23b/", "'#'"),
        ] {
            let error = check_local_directory_url(&parsed(url)?).err();
            assert!(
                error
                    .as_deref()
                    .is_some_and(|error| error.contains(&format!("contains {character}"))),
                "{url}: {error:?}"
            );
        }
        Ok(())
    }
}
