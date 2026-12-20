// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

// With DUCKDB_STATIC=1 and DUCKDB_LIB_DIR pointing at DuckDB's prebuilt static
// libraries, libduckdb-sys links libduckdb_static.a but not the extensions or the
// C++ runtime it needs. Link those and turn on the startup registration in
// src/query_service/duckdb_engine/prebuilt.rs.
fn main() {
    // rust-embed reads dashboard/dist at compile time; without these, cargo keeps the old embed.
    // Listing build.rs keeps it watched once any rerun-if-changed is present.
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=dashboard/dist");
    println!("cargo::rustc-check-cfg=cfg(duckdb_prebuilt_static)");
    println!("cargo:rerun-if-env-changed=DUCKDB_STATIC");
    println!("cargo:rerun-if-env-changed=DUCKDB_LIB_DIR");
    let engine = std::env::var_os("CARGO_FEATURE_DUCKDB_ENGINE").is_some();
    let bundled = std::env::var_os("CARGO_FEATURE_DUCKDB_BUNDLED").is_some();
    let prebuilt = std::env::var("DUCKDB_STATIC").is_ok_and(|v| v != "0")
        && std::env::var_os("DUCKDB_LIB_DIR").is_some();
    if !engine || bundled || !prebuilt {
        return;
    }
    println!("cargo:rustc-cfg=duckdb_prebuilt_static");
    for lib in [
        "core_functions_extension",
        "duckdb_loadable_extensions",
        "duckdb_httplib",
    ] {
        println!("cargo:rustc-link-lib=static={lib}");
    }
    let cpp = if std::env::var("CARGO_CFG_TARGET_VENDOR").as_deref() == Ok("apple") {
        "c++"
    } else {
        "stdc++"
    };
    println!("cargo:rustc-link-lib={cpp}");
}
