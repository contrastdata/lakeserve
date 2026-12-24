use std::ffi::OsStr;
use std::fs::{create_dir, create_dir_all, write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{PermissionsExt, symlink};

use futures::TryStreamExt;
use object_store::ObjectStoreExt;

use super::*;

/// What a listing returns, with its errors as only that: their text names the lister.
async fn listed(files: BoxStream<'static, Result<ObjectMeta>>) -> Vec<Option<ObjectMeta>> {
    files.map(|file| file.ok()).collect().await
}

/// Lists `path` as `object_store` does and as this module does, which must be the same.
async fn both(path: &std::path::Path) -> Vec<Option<ObjectMeta>> {
    let (local, prefix) = (
        LocalFileSystem::new(),
        Path::from_absolute_path(path).unwrap(),
    );
    let expected = listed(local.list(Some(&prefix))).await;
    assert_eq!(listed(list(&local, Some(&prefix))).await, expected);
    expected
}

fn names(files: &[Option<ObjectMeta>]) -> Vec<&str> {
    let mut names = files
        .iter()
        .flatten()
        .filter_map(|file| file.location.filename())
        .collect::<Vec<_>>();
    names.sort_unstable();
    names
}

#[tokio::test]
async fn files_are_listed_as_the_local_file_system_lists_them() {
    let dir = tempfile::tempdir().unwrap();
    let (root, away) = (dir.path().join("a table"), dir.path().join("away"));
    create_dir_all(root.join("day=1/deeper")).unwrap();
    create_dir_all(root.join("empty")).unwrap();
    create_dir_all(root.join("directory.parquet")).unwrap();
    create_dir_all(away.join("inside")).unwrap();
    let kept = [
        "a.parquet",
        ".hidden",
        "_SUCCESS",
        "day=1/b.parquet",
        "day=1/deeper/c.parquet",
        "directory.parquet/d.parquet",
        // Names that a URL encodes, or that look encoded.
        "e f+g.parquet",
        "h%20i%2Fj.parquet",
        "k?l&m=n;o.parquet",
        "p\u{fc}\u{1f980}.parquet",
        "q\\r~[s]{t}^`|\"<>.parquet",
        "u#.parquet",
        "v#1a",
        "w#",
    ];
    for (index, name) in kept.iter().enumerate() {
        write(root.join(name), vec![b'x'; index]).unwrap();
    }
    // What `object_store` leaves behind of a write that failed.
    write(root.join("staged.parquet#12"), b"x").unwrap();
    write(away.join("inside/x.parquet"), b"x").unwrap();
    write(away.join("y.parquet"), b"yy").unwrap();
    symlink(away.join("y.parquet"), root.join("file link")).unwrap();
    symlink(away.join("inside"), root.join("directory link")).unwrap();
    symlink(away.join("missing"), root.join("broken link")).unwrap();
    let _socket = std::os::unix::net::UnixListener::bind(root.join("socket")).unwrap();

    let files = both(&root).await;
    assert!(files.iter().all(Option::is_some));
    let mut expected = kept
        .iter()
        .filter_map(|name| name.rsplit('/').next())
        .chain(["file link", "x.parquet"])
        .collect::<Vec<_>>();
    expected.sort_unstable();
    assert_eq!(names(&files), expected);
    // Every file is found again by its location, with the same size, time and tag.
    let local = LocalFileSystem::new();
    for file in files.into_iter().flatten() {
        assert_eq!(local.head(&file.location).await.unwrap(), file);
    }
}

#[tokio::test]
async fn a_listing_fails_where_the_local_file_system_fails_and_ends_there() {
    // What spoils the directory `t`, or `t/sub` in it: a link back to a directory that holds it,
    // to itself, or into a file; a name that is not Unicode, that has a control character, or
    // whose directory's is not; and a directory that may not be read.
    type Spoil = fn(&std::path::Path);
    let spoils: [Spoil; 8] = [
        |t| symlink(t, t.join("sub/to the table")).unwrap(),
        |t| symlink(t.join("sub"), t.join("sub/to itself")).unwrap(),
        |t| symlink(t.join("loop"), t.join("loop")).unwrap(),
        |t| symlink(t.join("a/b"), t.join("into a file")).unwrap(),
        |t| write(t.join(OsStr::from_bytes(b"not \xff unicode")), b"x").unwrap(),
        |t| write(t.join("sub/a\ttab"), b"x").unwrap(),
        |t| {
            let odd = t.join(OsStr::from_bytes(b"odd \xfe"));
            create_dir(&odd).unwrap();
            write(odd.join("d"), b"x").unwrap();
        },
        |t| {
            create_dir(t.join("locked")).unwrap();
            std::fs::set_permissions(t.join("locked"), PermissionsExt::from_mode(0o0)).unwrap();
        },
    ];
    for (case, spoil) in spoils.into_iter().enumerate() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("t");
        create_dir_all(root.join("sub")).unwrap();
        for name in ["a", "sub/b", "z"] {
            write(root.join(name), b"x").unwrap();
        }
        assert_eq!(names(&both(&root).await), ["a", "b", "z"]);
        spoil(&root);
        // Root may read all directories.
        if case == 7 && std::fs::read_dir(root.join("locked")).is_ok() {
            continue;
        }
        let files = both(&root).await;
        let failed = files.iter().position(Option::is_none);
        assert_eq!(failed, Some(files.len() - 1), "{case}: {files:?}");
    }
}

#[tokio::test]
async fn files_whose_metadata_cannot_be_read_fail_the_listing() {
    let dir = tempfile::tempdir().unwrap();
    // The table itself, or a directory in it, may be read but not searched.
    for locked in ["", "sub"] {
        let root = dir.path().join(format!("table {locked}"));
        create_dir_all(root.join("sub")).unwrap();
        write(root.join("sub/a.parquet"), b"x").unwrap();
        write(root.join("b.parquet"), b"x").unwrap();
        let prefix = Path::from_absolute_path(&root).unwrap();
        let mode =
            |mode| std::fs::set_permissions(root.join(locked), PermissionsExt::from_mode(mode));
        mode(0o444).unwrap();
        // Root may search all directories.
        let skipped = std::fs::metadata(root.join(locked).join("b.parquet")).is_ok()
            || std::fs::metadata(root.join(locked).join("a.parquet")).is_ok();
        let files = listed(list(&LocalFileSystem::new(), Some(&prefix))).await;
        mode(0o755).unwrap();
        if skipped {
            continue;
        }
        // Not as `object_store` 0.14, which lists what is left without an error.
        assert_eq!(files.last(), Some(&None), "{locked}: {files:?}");
        assert!(names(&files).iter().all(|name| *name == "b.parquet"));
        assert_eq!(names(&both(&root).await), ["a.parquet", "b.parquet"]);
    }
}

#[tokio::test]
async fn a_prefix_without_files_lists_none() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path().join("file"), b"x").unwrap();
    create_dir(dir.path().join("empty")).unwrap();
    create_dir(dir.path().join("staged#1")).unwrap();
    write(dir.path().join("staged#1/f"), b"x").unwrap();
    symlink(dir.path().join("missing"), dir.path().join("broken")).unwrap();
    symlink(dir.path(), dir.path().join("link")).unwrap();
    for name in ["file", "empty", "missing", "missing/deeper", "broken"] {
        assert_eq!(both(&dir.path().join(name)).await, vec![], "{name}");
    }
    // Below a file there can be no directory.
    assert_eq!(both(&dir.path().join("file/below")).await, vec![None]);
    // A prefix that is a link, and one that only `object_store` lists.
    assert!(both(&dir.path().join("link")).await.len() > 1);
    assert_eq!(names(&both(&dir.path().join("staged#1")).await), ["f"]);
    // As it does the root of the file system.
    assert!(
        LocalFileSystem::new()
            .path_to_filesystem(&Path::default())
            .is_err()
    );
}

#[tokio::test]
async fn many_files_are_listed_in_chunks() {
    let dir = tempfile::tempdir().unwrap();
    for count in [CHUNK - 1, CHUNK, CHUNK + 1, 2 * CHUNK] {
        let path = dir.path().join(count.to_string());
        create_dir(&path).unwrap();
        for file in 0..count {
            write(path.join(format!("{file}.parquet")), b"x").unwrap();
        }
        assert_eq!(both(&path).await.len(), count);
    }
}

#[tokio::test]
async fn a_file_that_goes_while_it_is_listed_is_left_out() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t");
    create_dir_all(path.join("later")).unwrap();
    for name in ["a", "b", "c", "later/d"] {
        write(path.join(name), b"x").unwrap();
    }
    let location = Path::from_absolute_path(&path).unwrap();
    let mut walk = Walk::new(path.clone(), location.clone());
    // The directory is read; now its files go, before their `stat`.
    let first = walk.next().unwrap().unwrap();
    std::fs::remove_dir_all(&path).unwrap();
    let rest = walk.collect::<Vec<_>>();
    assert!(first.location.prefix_matches(&location));
    assert!(rest.is_empty(), "{rest:?}");
    let gone = list(&LocalFileSystem::new(), Some(&location));
    assert_eq!(gone.try_collect::<Vec<_>>().await.unwrap(), vec![]);
}
