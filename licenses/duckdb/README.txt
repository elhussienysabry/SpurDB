These notices cover libduckdb-sys's bundled duckdb.tar.gz: its third_party
directories, license files elsewhere in the tree (ALP), and code in src/ that
names its origin only in prose (robin-hood-hashing, calccrypto's uint128_t,
tomykaira's base64, PostgreSQL's interval_mul, CPython's long-to-decimal
conversion, Apache Arrow nanoarrow), and the Unicode Consortium data the icu
extension's generated tables come from. Cargo license scanners do
not inspect that archive. duckdb.sh also prints the notices embedded in the
archive's source files (scripts/licenses/source-notices.py).

source.json records the crate version, archive hash, upstream revision and
original notice paths. The generator fails if the bundled archive changes.

To update, unpack the new crate's duckdb.tar.gz, identify its third_party
directories, and collect their license and notice files from the matching
DuckDB source revision. Include the root DuckDB license. Outside third_party,
look for license files, and for code that names its origin in prose
(rg -i 'adapted from|taken from|based on|port of|derived from' src extension);
add that origin's license and record the files in source.json. Preserve copyright
and attribution text; select Apache-2.0 for Mbed TLS and BSD-3-Clause for zstd.
The Mbed TLS section contains its Apache license, excluding the GPL alternative.
Review newly added or changed code before updating the version and archive hash.

From 2.0.1 the source archive contains the icu extension, whose generated
tables come from CLDR, the UCD and ICU's time zone data; source.json lists
each table's upstream notices under generated_data_sources. Release builds
enable duckdb/bundled without bundled-icu, so icu is not compiled in; the
query service installs and loads it at runtime.
