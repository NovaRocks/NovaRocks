// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use novarocks_web_ui::{AssetTable, Installation};
use std::{
    fs,
    os::unix::fs::symlink,
    path::{Path, PathBuf},
};

fn install(root: &Path) {
    for (path, body) in [
        ("index.html", &b"<html>entry</html>"[..]),
        ("assets/index-a1.js", b"run()"),
        ("assets/nested/style.css", b"body{}"),
        ("assets/font.woff2", b"\0\x01\xff"),
        ("assets/large.css", &[b'x'; 4096]),
        ("static/disabled.html", b"disabled"),
        ("static/icon.svg", b"<svg/>"),
        ("notes.txt", b"private"),
    ] {
        let path = root.join(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, body).unwrap();
    }
}

fn failure(root: &Path) -> PathBuf {
    let error = AssetTable::load(root).err().expect("rejected package");
    assert!(
        error
            .to_string()
            .starts_with(&*error.path().to_string_lossy())
    );
    error.path().to_owned()
}

#[test]
fn the_installation_state_separates_absence_from_faults() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("web-ui");
    assert_eq!(Installation::inspect(&root).unwrap(), Installation::Missing);
    symlink(dir.path().join("gone"), &root).unwrap();
    assert_eq!(Installation::inspect(&root).unwrap_err().path(), root);
    fs::remove_file(&root).unwrap();
    fs::write(&root, "file").unwrap();
    assert!(
        Installation::inspect(&root)
            .unwrap_err()
            .to_string()
            .contains("expected a directory")
    );
    fs::remove_file(&root).unwrap();
    fs::create_dir(&root).unwrap();
    assert_eq!(Installation::inspect(&root).unwrap(), Installation::Empty);
    fs::write(root.join("other"), "").unwrap();
    assert_eq!(Installation::inspect(&root).unwrap(), Installation::Present);
}

#[test]
fn public_paths_return_the_bytes_read_at_load_time() {
    let dir = tempfile::tempdir().unwrap();
    install(dir.path());
    let loaded = AssetTable::load(dir.path()).unwrap();
    let check = |table: &AssetTable, path: &str, body: &[u8], media: &str| {
        let asset = table.get(path).unwrap_or_else(|| panic!("{path}"));
        assert_eq!(asset.body, body, "{path}");
        assert_eq!(asset.media_type, media, "{path}");
    };
    check(&loaded, "/ui/", b"<html>entry</html>", "text/html");
    check(
        &loaded,
        "/ui/assets/index-a1.js",
        b"run()",
        "text/javascript",
    );
    check(
        &loaded,
        "/ui/assets/nested/style.css",
        b"body{}",
        "text/css",
    );
    check(
        &loaded,
        "/ui/assets/font.woff2",
        b"\0\x01\xff",
        "font/woff2",
    );
    check(
        &loaded,
        "/ui/static/disabled.html",
        b"disabled",
        "text/html",
    );
    check(&loaded, "/ui/static/icon.svg", b"<svg/>", "image/svg+xml");
    // A file that compression would not shorten keeps one form.
    assert!(loaded.get("/ui/").unwrap().gzip.is_none());
    let large = loaded.get("/ui/assets/large.css").unwrap();
    assert!(large.gzip.as_ref().unwrap().len() < large.body.len());
    for path in [
        "/ui/notes.txt",
        "/ui/index.html",
        "/ui/assets",
        "/ui/assets/",
        "/ui/assets/missing.js",
        "/ui/assets/../notes.txt",
    ] {
        assert!(loaded.get(path).is_none(), "{path}");
    }

    fs::write(dir.path().join("index.html"), "new").unwrap();
    fs::remove_file(dir.path().join("assets/index-a1.js")).unwrap();
    fs::write(dir.path().join("assets/index-b2.js"), "added()").unwrap();
    check(&loaded, "/ui/", b"<html>entry</html>", "text/html");
    check(
        &loaded,
        "/ui/assets/index-a1.js",
        b"run()",
        "text/javascript",
    );
    assert!(loaded.get("/ui/assets/index-b2.js").is_none());

    let reloaded = AssetTable::load(dir.path()).unwrap();
    check(&reloaded, "/ui/", b"new", "text/html");
    check(
        &reloaded,
        "/ui/assets/index-b2.js",
        b"added()",
        "text/javascript",
    );
    assert!(reloaded.get("/ui/assets/index-a1.js").is_none());
}

#[test]
fn links_are_followed_under_their_logical_paths() {
    let dir = tempfile::tempdir().unwrap();
    let package = dir.path().join("releases/v1");
    install(&package);
    fs::create_dir(package.join("shared")).unwrap();
    fs::write(package.join("shared/chunk.js"), "chunk()").unwrap();
    let root = dir.path().join("web-ui");
    fs::create_dir(&root).unwrap();
    symlink(package.join("index.html"), root.join("index.html")).unwrap();
    symlink(package.join("assets"), root.join("assets")).unwrap();
    fs::create_dir(root.join("static")).unwrap();
    symlink(
        package.join("static/disabled.html"),
        root.join("static/disabled.html"),
    )
    .unwrap();
    symlink(package.join("shared"), root.join("static/lib")).unwrap();

    let table = AssetTable::load(&root).unwrap();
    for (path, body) in [
        ("/ui/", &b"<html>entry</html>"[..]),
        ("/ui/assets/index-a1.js", b"run()"),
        ("/ui/assets/nested/style.css", b"body{}"),
        ("/ui/static/disabled.html", b"disabled"),
        ("/ui/static/lib/chunk.js", b"chunk()"),
    ] {
        assert_eq!(table.get(path).expect(path).body, body);
    }

    let broken = root.join("static/broken.js");
    symlink(package.join("gone.js"), &broken).unwrap();
    assert_eq!(failure(&root), broken);
    fs::remove_file(&broken).unwrap();
    let cycle = root.join("static/loop");
    symlink(&root, &cycle).unwrap();
    assert!(failure(&root).starts_with(&cycle));
}

#[test]
fn an_incomplete_layout_names_the_missing_or_mistyped_item() {
    let dir = tempfile::tempdir().unwrap();
    // The package copied one level too deep has no entry page at its root.
    let nested = dir.path().join("nested");
    install(&nested.join("dist"));
    assert_eq!(failure(&nested), nested.join("index.html"));

    for item in ["index.html", "assets", "static"] {
        let root = dir.path().join(format!("without-{item}"));
        install(&root);
        let path = root.join(item);
        let mistyped = path.is_dir();
        fs::rename(&path, dir.path().join("moved")).unwrap();
        assert_eq!(failure(&root), path);
        if mistyped {
            fs::write(&path, "file").unwrap();
        } else {
            fs::create_dir(&path).unwrap();
        }
        assert_eq!(failure(&root), path);
        let moved = dir.path().join("moved");
        if moved.is_dir() {
            fs::remove_dir_all(moved).unwrap();
        } else {
            fs::remove_file(moved).unwrap();
        }
    }
}
