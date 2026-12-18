<name>-<version>.txt: the upstream license of a crate that ships no license
file. Without one, cargo-about prints the SPDX template, which names
"<copyright holders>" instead of the crate's holder; generate.sh prints the
file here instead and fails when a crate needs one that is missing.

<name>-<version>.embedded.txt: notices of code a crate copied from another
project without carrying that project's notice; generate.sh appends it.

A file for a crate version that Cargo.lock no longer holds fails generate.sh:
on an upgrade, re-check the new version and rename or update the file.

alloc-stdlib-0.2.4.txt   dropbox/rust-alloc-no-stdlib LICENSE at tag 0.2.4
base64-simd-0.8.0.txt    Nugine/simd LICENSE at tag v0.8.0
vsimd-0.8.0.txt          Nugine/simd LICENSE at tag v0.8.0
tonic-prost-0.14.6.txt   hyperium/tonic LICENSE at tag v0.14.5 (no v0.14.6 tag;
                         the file is unchanged across releases)
duckdb-1.20001.0.txt     duckdb/duckdb-rs LICENSE at tag v1.20001.0
zmij-1.0.23.embedded.txt     vitaut/zmij LICENSE at b32688a (the C++ code
                             zmij is a line-by-line port of)
winnow-0.7.15.embedded.txt   winnow-rs/winnow COPYRIGHT at v0.7.15 (a fork of
                             nom) and rust-bakery/nom LICENSE
metrics-0.24.6.embedded.txt  metrics-rs/metrics COPYRIGHT at metrics-v0.24.6
                             (code from tic, log and beef; not in the crate)
nu-ansi-term-0.50.3.embedded.txt  coloriz 0.2.0 LICENSE (src/rgb.rs and
                             src/gradient.rs come from navierr/coloriz)
rapidhash-4.5.1.embedded.txt Nicoshev/rapidhash LICENSE (a translation of
                             rapidhash.h)
regex-lite-0.1.9.embedded.txt  Bjoern Hoehrmann's UTF-8 DFA decoder, MIT per
                             bjoern.hoehrmann.de/utf-8/decoder/dfa/
snap-1.1.2.embedded.txt      golang/snappy LICENSE (snap is ported from the
                             C++ and Go implementations; Google's C++ notice
                             ships with DuckDB's snappy)
simd-adler32-0.3.10.embedded.txt  chromium/chromium LICENSE (src/imp/neon.rs
                             converts Chromium zlib's adler32_simd.c)
symbolic-common-12.18.3.txt  getsentry/symbolic LICENSE at tag 12.18.3
symbolic-demangle-12.18.3.txt  the same file (one repository)
quad-rand-0.2.3.txt          not-fl3/quad-rand declares MIT and publishes no
                             license text; the standard MIT terms
