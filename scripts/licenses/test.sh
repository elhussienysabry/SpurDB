#!/usr/bin/env bash
# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

set -euo pipefail
# The fixtures change between generate.sh runs; a shared cache would hide that.
unset SOURCE_NOTICES_CACHE
root=$(cd "$(dirname "$0")/../.." && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
mkdir -p "$tmp/scripts/licenses" "$tmp/licenses/duckdb" "$tmp/licenses/rust-std" "$tmp/bin" "$tmp/crates/duckdb" \
  "$tmp/crates/normal/native" "$tmp/crates/normal/tests" "$tmp/crates/build" "$tmp/crates/pure/src" "$tmp/crates/templated" "$tmp/crates/bare" "$tmp/licenses/crates" \
  "$tmp/sysroot/share/doc/rust" "$tmp/release"
cp "$root/scripts/licenses/"{generate.sh,duckdb.sh,release.sh,source-notices.py} "$tmp/scripts/licenses/"
cp "$root/"{about.hbs,dist-workspace.toml,NOTICE} "$tmp/"
printf 'RUST-STANDARD-LIBRARY\n' > "$tmp/sysroot/share/doc/rust/COPYRIGHT-library.html"
cat > "$tmp/bin/rustc" <<'MOCK'
#!/usr/bin/env bash
case "$1" in
  -V) printf '%s\n' "${RUSTC_VERSION:-rustc fixture}" ;;
  *) printf '%s/sysroot\n' "$PWD" ;;
esac
MOCK
chmod +x "$tmp/bin/rustc"
mkdir -p "$tmp/archive/third_party/lib"
printf '/*\n * Copyright (c) 2014, ARCHIVE-HOLDER\n * Redistribution and use in source and binary forms are permitted.\n */\n' \
  > "$tmp/archive/third_party/lib/lib.cpp"
tar -czf "$tmp/crates/duckdb/duckdb.tar.gz" -C "$tmp/archive" third_party
sha=$(shasum -a 256 "$tmp/crates/duckdb/duckdb.tar.gz" | cut -d ' ' -f 1)
jq -n --arg sha "$sha" '{version:"fixture", archive:"duckdb.tar.gz", sha256:$sha}' > "$tmp/licenses/duckdb/source.json"
printf 'DUCKDB-NOTICES\n' > "$tmp/licenses/duckdb/THIRD-PARTY-LICENSES.txt"
printf '{"rustc": "rustc fixture"}\n' > "$tmp/licenses/rust-std/source.json"
printf 'RUST-STD-DEPENDENCIES\n' > "$tmp/licenses/rust-std/THIRD-PARTY-LICENSES.txt"
printf '// Copyright (c) 2014 PARA-HOLDER\n//\n// Permission is hereby granted to use it.\n\n// The above copyright notice PARA-CONDITION shall be included.\n\n// EXCLUDE-SAME-KIND-PROSE describes the algorithm.\n\n//! EXCLUDE-DOC-PROSE\n' \
  > "$tmp/crates/pure/src/para.rs"
printf '// Copyright (c) Microsoft Corporation.\n// Licensed under the MIT License.\nint m;\n' > "$tmp/crates/normal/native/ms.c"
printf '/* Copyright The Foo Authors\n   SPDX-License-Identifier: BSD-3-Clause */\nint f;\n' > "$tmp/crates/normal/native/foo.c"
printf '/* Copyright (c) 2019 INL-HOLDER\n * Redistribution and use INL-CONDITION are permitted.\n */\n' > "$tmp/crates/normal/native/x.inl"
printf '"""Helpers.\n\nCopyright 2020 PY-HOLDER\n\nPermission is hereby granted PY-GRANT.\n"""\nX = 1\n' > "$tmp/crates/normal/native/p.py"
printf '// Copyright 2020 COPYLEFT-HOLDER\n// Licensed under the GNU Lesser General Public License.\n' > "$tmp/crates/pure/src/lgpl.rs"
printf '// Copyright 2020 SPDX-HOLDER\n// SPDX-License-Identifier: MPL-2.0\n' > "$tmp/crates/pure/src/mpl.rs"
printf 'pure src/lgpl.rs GNU Lesser General Public License\npure src/mpl.rs MPL-2.0\n' > "$tmp/licenses/reviewed-notices.txt"
printf '// Licensed to the Apache Software Foundation (ASF) under one\n// or more contributor license agreements. The ASF licenses this file to you.\n' \
  > "$tmp/crates/pure/src/asf.rs"
printf 'NATIVE-NOTICE\n' > "$tmp/crates/normal/native/LICENSE"
printf 'ROOT-NOTICE\n' > "$tmp/crates/normal/NOTICE"
printf 'SUPPLEMENTAL-COPYRIGHT\n' > "$tmp/crates/normal/COPYRIGHT"
printf 'ATTRIBUTED-AUTHORS\n' > "$tmp/crates/normal/AUTHORS"
printf 'EXCLUDE-ROOT-LICENSE\n' > "$tmp/crates/normal/LICENSE"
printf 'THIRD-PARTY-ATTRIBUTION\n' > "$tmp/crates/normal/LICENSE-THIRD-PARTY"
printf 'TEMPLATED-OWN-LICENSE\n' > "$tmp/crates/templated/LICENSE"
printf 'BARE-UPSTREAM-LICENSE\n' > "$tmp/licenses/crates/bare-1.0.0.txt"
printf 'PURE-COPIED-NOTICE\n' > "$tmp/licenses/crates/pure-1.0.0.embedded.txt"
printf 'EXCLUDE-TEST\n' > "$tmp/crates/normal/tests/LICENSE"
printf '/* Copyright (c) 2020 SOURCE-HOLDER */\nint x;\n' > "$tmp/crates/normal/native/code.c"
printf '// Copyright 2021 EXCLUDE-TEST-HOLDER\n' > "$tmp/crates/normal/tests/code.c"
cat > "$tmp/crates/pure/src/queue.rs" <<'RS'
/* Copyright (c) 2010 PURE-RUST-HOLDER. All rights reserved.
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that PURE-RUST-CONDITION is met.
 */
pub struct Queue;
RS
printf 'EXCLUDE-BUILD\n' > "$tmp/crates/build/NOTICE"
printf 'UI-NOTICES\n' > "$tmp/ui.txt"
cat > "$tmp/bin/cargo" <<'MOCK'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$*" >> cargo.calls
case "$1" in
  deny) [ "${FAIL_DENY:-0}" = 0 ] ;;
  about)
    [ "${FAIL_ABOUT:-0}" = 0 ] || exit 1
    json=false
    for a in "$@"; do [ "$a" = json ] && json=true; done
    while [ "$1" != -o ]; do shift; done
    if $json; then
      jq -n '{licenses:[
        {id:"MIT",source_path:null,used_by:[{crate:{name:"templated",version:"1.0.0"}},{crate:{name:"bare",version:"1.0.0"}}]},
        {id:"Apache-2.0",source_path:null,used_by:[{crate:{name:"normal",version:"1.0.0"}}]}
      ]}' > "$2"
    else
      printf 'RUST-NOTICES\n@@template MIT templated@1.0.0 bare@1.0.0\n@@template Apache-2.0 normal@1.0.0\n' > "$2"
    fi ;;
  tree) printf 'libduckdb-sys vfixture\nnormal v1.0.0\npure v1.0.0\ntemplated v1.0.0\nbare v1.0.0\n' ;;
  metadata)
    jq -n --arg root "$PWD/crates" '{packages:[
      {name:"libduckdb-sys",version:"fixture",source:"registry",manifest_path:($root+"/duckdb/Cargo.toml")},
      {name:"normal",version:"1.0.0",source:"registry",manifest_path:($root+"/normal/Cargo.toml")},
      {name:"pure",version:"1.0.0",source:"registry",manifest_path:($root+"/pure/Cargo.toml")},
      {name:"templated",version:"1.0.0",source:"registry",manifest_path:($root+"/templated/Cargo.toml")},
      {name:"bare",version:"1.0.0",source:"registry",manifest_path:($root+"/bare/Cargo.toml")},
      {name:"build",version:"1.0.0",source:"registry",manifest_path:($root+"/build/Cargo.toml")}
    ]}' ;;
  *) exit 2 ;;
esac
MOCK
chmod +x "$tmp/bin/cargo"
cd "$tmp"
export PATH="$tmp/bin:$PATH"
bash scripts/licenses/generate.sh notices.txt ui.txt duckdb-bundled,dashboard aarch64-apple-darwin
for notice in 'Copyright (c) Microsoft Corporation.' 'Copyright The Foo Authors' 'Copyright (c) 2019 INL-HOLDER' \
  'Permission is hereby granted PY-GRANT.' RUST-NOTICES RUST-STD-DEPENDENCIES PURE-COPIED-NOTICE 'The above copyright notice PARA-CONDITION shall be included.' THIRD-PARTY-ATTRIBUTION TEMPLATED-OWN-LICENSE BARE-UPSTREAM-LICENSE 'Licensed to the Apache Software Foundation (ASF) under one' NATIVE-NOTICE ROOT-NOTICE SUPPLEMENTAL-COPYRIGHT ATTRIBUTED-AUTHORS DUCKDB-NOTICES UI-NOTICES \
  'Copyright (c) 2020 SOURCE-HOLDER' 'Copyright (c) 2010 PURE-RUST-HOLDER. All rights reserved.' \
  'modification, are permitted provided that PURE-RUST-CONDITION is met.' 'Copyright (c) 2014, ARCHIVE-HOLDER' \
  'Redistribution and use in source and binary forms are permitted.'; do
  grep -qxF "$notice" notices.txt
done
if grep -q '^@@template' notices.txt; then echo 'cargo-about template markers leaked into notices' >&2; exit 1; fi
if grep -q EXCLUDE notices.txt; then echo 'Build/test/root-license material leaked into notices' >&2; exit 1; fi
grep -q '^about generate --locked --features duckdb-bundled,dashboard --target aarch64-apple-darwin' cargo.calls
grep -q '^tree --locked --features duckdb-bundled,dashboard --target aarch64-apple-darwin' cargo.calls
grep -q '^metadata .*--features duckdb-bundled,dashboard --filter-platform aarch64-apple-darwin' cargo.calls
cp notices.txt before.txt
cp crates/duckdb/duckdb.tar.gz original-source
printf 'changed source\n' >> crates/duckdb/duckdb.tar.gz
if bash scripts/licenses/generate.sh notices.txt ui.txt duckdb-bundled,dashboard > failure.log 2>&1; then
  echo 'Changed DuckDB sources were accepted' >&2; exit 1
fi
grep -q 'DuckDB sources changed' failure.log
cmp before.txt notices.txt
if FAIL_ABOUT=1 bash scripts/licenses/generate.sh notices.txt > failure.log 2>&1; then
  echo 'Failed Rust license collection was accepted' >&2; exit 1
fi
cmp before.txt notices.txt
cp original-source crates/duckdb/duckdb.tar.gz
mv licenses/crates/bare-1.0.0.txt bare-license
if bash scripts/licenses/generate.sh notices.txt ui.txt duckdb-bundled,dashboard > failure.log 2>&1; then
  echo 'A templated crate without its license text was accepted' >&2; exit 1
fi
grep -q 'bare 1.0.0 ships no license file' failure.log
cmp before.txt notices.txt
mv bare-license licenses/crates/bare-1.0.0.txt
: > licenses/reviewed-notices.txt
if bash scripts/licenses/generate.sh notices.txt ui.txt duckdb-bundled,dashboard > failure.log 2>&1; then
  echo 'An unreviewed LGPL notice was accepted' >&2; exit 1
fi
grep -q 'pure src/lgpl.rs: GNU Lesser General Public' failure.log
grep -q 'pure src/mpl.rs: MPL-2' failure.log
cmp before.txt notices.txt
printf 'pure src/lgpl.rs a dual license this file does not state\n' > licenses/reviewed-notices.txt
if bash scripts/licenses/generate.sh notices.txt ui.txt duckdb-bundled,dashboard > failure.log 2>&1; then
  echo 'A reviewed path without its reviewed wording was accepted' >&2; exit 1
fi
cmp before.txt notices.txt
printf 'pure src/lgpl.rs GNU Lesser General Public License\npure src/mpl.rs MPL-2.0\n' > licenses/reviewed-notices.txt
printf 'STALE\n' > licenses/crates/gone-9.9.9.embedded.txt
if bash scripts/licenses/generate.sh notices.txt ui.txt duckdb-bundled,dashboard > failure.log 2>&1; then
  echo 'A notice for a crate version no longer locked was accepted' >&2; exit 1
fi
grep -q 'gone-9.9.9.embedded.txt matches no locked crate version' failure.log
cmp before.txt notices.txt
rm licenses/crates/gone-9.9.9.embedded.txt
if RUSTC_VERSION='rustc other' bash scripts/licenses/generate.sh notices.txt ui.txt duckdb-bundled,dashboard > failure.log 2>&1; then
  echo 'A changed Rust toolchain was accepted' >&2; exit 1
fi
grep -q 'Rust toolchain changed' failure.log
cmp before.txt notices.txt
bash scripts/licenses/release.sh release/LICENSE.third-party ui.txt aarch64-apple-darwin
grep -q '^deny --locked --exclude-dev --features jemalloc,duckdb-bundled,dashboard,grpc --target aarch64-apple-darwin --config deny-release.toml check licenses' cargo.calls
grep -q 'Copyright 2026 Onehouse' release/LICENSE.third-party
grep -qx RUST-STANDARD-LIBRARY release/LICENSE.rust-standard-library.html
cp release/LICENSE.third-party release-before.txt
if FAIL_DENY=1 bash scripts/licenses/release.sh release/LICENSE.third-party ui.txt aarch64-apple-darwin > failure.log 2>&1; then
  echo 'Rejected release dependency was accepted' >&2; exit 1
fi
cmp release-before.txt release/LICENSE.third-party
mkdir artifacts archive-content
for name in LICENSE.txt NOTICE LICENSE.third-party LICENSE.rust-standard-library.html; do
  printf 'license text\n' > "archive-content/$name"
done
tar -cJf artifacts/spurdb-test.tar.xz archive-content
bash "$root/scripts/licenses/check-archives.sh" artifacts
rm archive-content/NOTICE
tar -cJf artifacts/spurdb-test.tar.xz archive-content
if bash "$root/scripts/licenses/check-archives.sh" artifacts > failure.log 2>&1; then
  echo 'Archive without NOTICE was accepted' >&2; exit 1
fi
grep -q 'missing NOTICE' failure.log
echo 'license collector tests passed'
