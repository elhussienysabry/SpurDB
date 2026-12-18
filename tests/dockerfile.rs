// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! `/debug/pprof` has no auth, so the profiler must stay out of every image.

fn read(name: &str) -> String {
    std::fs::read_to_string(format!("{}/{name}", env!("CARGO_MANIFEST_DIR")))
        .unwrap_or_else(|e| panic!("read {name}: {e}"))
}

#[test]
fn no_image_builds_spurdb_with_the_profiler() {
    let dockerfile = read("Dockerfile.source");
    let builds: Vec<&str> = dockerfile
        .lines()
        .filter(|line| line.contains("cargo build"))
        .collect();
    assert!(
        !builds.is_empty(),
        "found no cargo build in Dockerfile.source"
    );
    for line in builds {
        assert!(
            !line.contains("profile"),
            "profiler built into an image: {line}"
        );
    }
}

// The release wheels are built without the profiler: pyproject.toml lists their features.
#[test]
fn the_released_image_installs_this_version_and_compiles_nothing() {
    let dockerfile = read("Dockerfile");
    assert!(
        !dockerfile.contains("cargo build"),
        "Dockerfile installs the release; Dockerfile.source compiles"
    );
    let pinned = format!("ARG SPURDB_VERSION={}\n", env!("CARGO_PKG_VERSION"));
    assert!(
        dockerfile.contains(&pinned),
        "Dockerfile must install the Cargo.toml version: expected `{}`",
        pinned.trim()
    );
    assert!(!read("pyproject.toml").contains("\"profile\""));
}

fn release_features(file: &str) -> Vec<String> {
    let contents = read(file);
    let list = contents
        .lines()
        .find_map(|line| line.strip_prefix("features = ["))
        .unwrap_or_else(|| panic!("{file} has no features list"))
        .strip_suffix(']')
        .unwrap_or_else(|| panic!("{file} features list is not closed"));
    list.split(',')
        .map(|feature| feature.trim().trim_matches('"').to_string())
        .collect()
}

#[test]
fn the_wheel_and_release_archives_ship_the_same_features_including_grpc() {
    let wheel = release_features("pyproject.toml");
    let release = release_features("dist-workspace.toml");
    assert_eq!(wheel, release);
    assert!(wheel.iter().any(|feature| feature == "grpc"));
}
