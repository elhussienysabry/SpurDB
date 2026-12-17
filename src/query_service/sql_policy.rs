// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Engine-independent read gate: SELECT-only over `traces` and `traces_latest`.
//! The only write guard: DuckDB can write inside the table's location.
//! Never import `query_service::duckdb_engine` from here.

use std::collections::HashSet;
use std::ops::ControlFlow;

use sqlparser::ast::{
    DescribeAlias, Expr, Ident, ObjectName, ObjectNamePart, Query, Select, SetExpr, Statement,
    TableAlias, TableFactor, Value, ValueWithSpan, VisitMut, VisitorMut, With,
};
use sqlparser::dialect::GenericDialect;
use sqlparser::keywords::Keyword;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Token, Tokenizer};

use super::ReadError;

// The consumer contract (docs/configurations.md); extend deliberately.
const ALLOWED_FUNCTIONS: &[&str] = &[
    "count",
    "percentile_cont",
    "sum",
    "avg",
    "min",
    "max",
    "row_number",
    "rank",
    "dense_rank",
    "lag",
    "lead",
    "first_value",
    "last_value",
    "coalesce",
    "nullif",
    "lower",
    "upper",
    "length",
    "char_length",
    "substring",
    "trim",
    "ltrim",
    "rtrim",
    "replace",
    "concat",
    "abs",
    "round",
    "floor",
    "ceil",
    "ceiling",
    "greatest",
    "least",
    "date_trunc",
    "now",
    "current_date",
    "current_timestamp",
    "to_timestamp",
    "epoch_ms",
    // Pure lookups into the map columns and the JSON text columns (`events`, `*_details`).
    "element_at",
    "map_extract",
    "map_keys",
    "map_values",
    "cardinality",
    "json_extract",
    "json_extract_string",
    "json_array_length",
];

fn single_ident(name: &ObjectName) -> Option<&Ident> {
    match name.0.as_slice() {
        [ObjectNamePart::Identifier(ident)] => Some(ident),
        _ => None,
    }
}

fn traces_alias(name: &str) -> TableAlias {
    TableAlias {
        explicit: false,
        name: Ident::new(name),
        columns: Vec::new(),
        at: None,
    }
}

/// Parsed, not built, so the injected subquery re-serializes like user SQL.
fn traces_query() -> Query {
    parse_query("SELECT * FROM traces")
}

/// `traces_latest`: one row per span, the newest `written_at` (writes are
/// at-least-once, so `traces` keeps every retry). `start_time` is in the window
/// key so time filters still reach the scan: without it DuckDB scanned 10x the
/// rows for a one-day filter over 20 days. A span's retries share its start time.
fn latest_query() -> Query {
    parse_query(
        "SELECT * FROM traces QUALIFY row_number() \
         OVER (PARTITION BY trace_id, span_id, start_time ORDER BY written_at DESC) = 1",
    )
}

fn parse_query(sql: &str) -> Query {
    let mut statements =
        Parser::parse_sql(&GenericDialect {}, sql).expect("generated filter SQL must parse");
    match statements.remove(0) {
        Statement::Query(query) => *query,
        other => unreachable!("generated filter SQL must be a query, got: {other}"),
    }
}

struct Scoper {
    // An unscoped CTE name binds unfiltered.
    scopes: Vec<HashSet<String>>,
    pending_withs: Vec<Option<With>>,
    traces_query: Query,
    latest_query: Query,
}

impl Scoper {
    fn cte_in_scope(&self, name: &str) -> bool {
        self.scopes.iter().any(|frame| frame.contains(name))
    }
}

impl VisitorMut for Scoper {
    type Break = ReadError;

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        // DML is a query body wherever a Query is embeddable; none of that is a TableFactor.
        if matches!(
            query.body.as_ref(),
            SetExpr::Insert(_)
                | SetExpr::Update(_)
                | SetExpr::Delete(_)
                | SetExpr::Merge(_)
                | SetExpr::Table(_)
        ) {
            return ControlFlow::Break(ReadError::Rejected(
                "only SELECT queries are allowed".to_string(),
            ));
        }
        if !query.locks.is_empty()
            || query.settings.is_some()
            || query.format_clause.is_some()
            || !query.pipe_operators.is_empty()
            || query.for_clause.is_some()
        {
            return ControlFlow::Break(ReadError::Rejected(
                "locking, SETTINGS, FORMAT, FOR XML/JSON, and pipe-operator clauses are not allowed"
                    .to_string(),
            ));
        }

        if query.with.as_ref().is_some_and(|with| with.recursive) {
            return ControlFlow::Break(ReadError::Rejected(
                "WITH RECURSIVE is not allowed".to_string(),
            ));
        }

        // In order, so each CTE body sees only earlier siblings.
        let mut with = query.with.take();
        let mut frame = HashSet::new();
        if let Some(with) = &mut with {
            for cte in &mut with.cte_tables {
                if cte.from.is_some() {
                    return ControlFlow::Break(ReadError::Rejected(
                        "a CTE's FROM clause is not allowed".to_string(),
                    ));
                }
                let name = cte.alias.name.value.to_ascii_lowercase();
                if name == "traces" || name == "traces_latest" {
                    return ControlFlow::Break(ReadError::Rejected(format!(
                        "a CTE cannot be named {name}"
                    )));
                }
                self.scopes.push(frame.clone());
                let result = VisitMut::visit(cte, self);
                self.scopes.pop();
                if let ControlFlow::Break(err) = result {
                    return ControlFlow::Break(err);
                }
                frame.insert(name);
            }
        }
        self.scopes.push(frame);
        self.pending_withs.push(with);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        self.scopes.pop();
        query.with = self
            .pending_withs
            .pop()
            .expect("pending_withs balanced with scopes: pushed once per pre_visit_query");
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<Self::Break> {
        if select.into.is_some() {
            return ControlFlow::Break(ReadError::Rejected(
                "SELECT INTO is not allowed".to_string(),
            ));
        }
        ControlFlow::Continue(())
    }

    // Other forms tokenize differently in DuckDB (`1L` is `1 AS L`).
    fn post_visit_value(&mut self, value: &mut ValueWithSpan) -> ControlFlow<Self::Break> {
        match &value.value {
            Value::Number(_, false)
            | Value::SingleQuotedString(_)
            | Value::Boolean(_)
            | Value::Null => ControlFlow::Continue(()),
            other => ControlFlow::Break(ReadError::Rejected(format!(
                "unsupported literal form: {other}"
            ))),
        }
    }

    // Backtick quotes to sqlparser but is an operator to DuckDB.
    fn post_visit_ident(&mut self, ident: &mut Ident) -> ControlFlow<Self::Break> {
        match ident.quote_style {
            None | Some('"') => ControlFlow::Continue(()),
            Some(q) => ControlFlow::Break(ReadError::Rejected(format!(
                "identifiers may only be unquoted or double-quoted, not {q:?}: {ident}"
            ))),
        }
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        if let Expr::Function(f) = expr {
            let Some(ident) = single_ident(&f.name) else {
                return ControlFlow::Break(ReadError::Rejected(format!(
                    "qualified function names are not allowed: {}",
                    f.name
                )));
            };
            if !ALLOWED_FUNCTIONS.contains(&ident.value.to_ascii_lowercase().as_str()) {
                return ControlFlow::Break(ReadError::Rejected(format!(
                    "function not allowed: {}",
                    f.name
                )));
            }
        }
        ControlFlow::Continue(())
    }

    // Post-order: the inserted subquery is never revisited.
    fn post_visit_table_factor(
        &mut self,
        table_factor: &mut TableFactor,
    ) -> ControlFlow<Self::Break> {
        match table_factor {
            TableFactor::Table {
                name,
                args,
                alias,
                with_hints,
                version,
                with_ordinality,
                partitions,
                json_path,
                sample,
                index_hints,
            } => {
                if args.is_some() {
                    return ControlFlow::Break(ReadError::Rejected(format!(
                        "table functions are not allowed: {name}"
                    )));
                }
                let Some(ident) = single_ident(name) else {
                    return ControlFlow::Break(ReadError::Rejected(format!(
                        "qualified table references are not allowed: {name}"
                    )));
                };
                let latest = ident.value.eq_ignore_ascii_case("traces_latest");
                if latest || ident.value.eq_ignore_ascii_case("traces") {
                    // The Derived replacement would silently drop these.
                    if !with_hints.is_empty()
                        || version.is_some()
                        || *with_ordinality
                        || !partitions.is_empty()
                        || json_path.is_some()
                        || sample.is_some()
                        || !index_hints.is_empty()
                    {
                        return ControlFlow::Break(ReadError::Rejected(format!(
                            "unsupported modifiers on traces: {name}"
                        )));
                    }
                    let table_alias = alias.clone().unwrap_or_else(|| traces_alias(&ident.value));
                    let scoped = if latest {
                        &self.latest_query
                    } else {
                        &self.traces_query
                    };
                    *table_factor = TableFactor::Derived {
                        lateral: false,
                        subquery: Box::new(scoped.clone()),
                        alias: Some(table_alias),
                        sample: None,
                    };
                } else if !self.cte_in_scope(&ident.value.to_ascii_lowercase()) {
                    return ControlFlow::Break(ReadError::Rejected(format!(
                        "unknown relation: {name}"
                    )));
                }
            }
            TableFactor::Derived { .. } | TableFactor::NestedJoin { .. } => {}
            other => {
                return ControlFlow::Break(ReadError::Rejected(format!(
                    "unsupported table expression: {other}"
                )));
            }
        }
        ControlFlow::Continue(())
    }
}

/// Re-serialized so the engine runs exactly what was validated.
#[derive(Debug, PartialEq, Eq)]
pub enum Checked {
    Query(String),
    Explain(String),
}

/// A single `SELECT` or plain `EXPLAIN` of one, with `traces_latest` expanded.
pub fn validate(sql: &str) -> Result<Checked, ReadError> {
    let statements = Parser::parse_sql(&GenericDialect {}, sql)
        .map_err(|e| ReadError::InvalidQuery(e.to_string()))?;
    if statements.len() != 1 {
        return Err(ReadError::Rejected(format!(
            "expected exactly one statement, got {}",
            statements.len()
        )));
    }
    match statements.into_iter().next().expect("checked len == 1") {
        Statement::Query(query) => scope(query).map(Checked::Query),
        // Exhaustive, so a new EXPLAIN field fails to compile.
        Statement::Explain {
            describe_alias: DescribeAlias::Explain,
            analyze: false,
            verbose: false,
            query_plan: false,
            estimate: false,
            statement,
            format: None,
            options: None,
        } => match *statement {
            Statement::Query(query) => scope(query).map(Checked::Explain),
            other => Err(ReadError::Rejected(format!(
                "only EXPLAIN of a SELECT is allowed, got: {other}"
            ))),
        },
        other => Err(ReadError::Rejected(format!(
            "only SELECT and plain EXPLAIN SELECT are allowed, got: {other}"
        ))),
    }
}

pub fn looks_like_explain(sql: &str) -> bool {
    let Ok(tokens) = Tokenizer::new(&GenericDialect {}, sql).tokenize() else {
        return false;
    };
    tokens
        .iter()
        .find(|t| !matches!(t, Token::Whitespace(_)))
        .is_some_and(|t| matches!(t, Token::Word(w) if w.keyword == Keyword::EXPLAIN && w.quote_style.is_none()))
}

#[cfg(any(test, feature = "test-util"))]
pub fn validate_and_scope(sql: &str) -> Result<String, ReadError> {
    match validate(sql)? {
        Checked::Query(scoped) => Ok(scoped),
        Checked::Explain(_) => Err(ReadError::Rejected(
            "only SELECT queries are allowed here".to_string(),
        )),
    }
}

fn scope(mut query: Box<Query>) -> Result<String, ReadError> {
    let mut scoper = Scoper {
        scopes: Vec::new(),
        pending_withs: Vec::new(),
        traces_query: traces_query(),
        latest_query: latest_query(),
    };
    if let ControlFlow::Break(err) = VisitMut::visit(query.as_mut(), &mut scoper) {
        return Err(err);
    }
    reserialize(&Statement::Query(query))
}

pub fn string_literals(sql: &str) -> Vec<String> {
    Tokenizer::new(&GenericDialect {}, sql)
        .tokenize()
        .unwrap_or_default()
        .into_iter()
        .filter_map(|t| match t {
            Token::SingleQuotedString(s) => Some(s),
            _ => None,
        })
        .collect()
}

/// Validated must equal executed: a Display/parse asymmetry fails closed.
fn reserialize(statement: &Statement) -> Result<String, ReadError> {
    let rewritten = statement.to_string();
    let same = Parser::parse_sql(&GenericDialect {}, &rewritten)
        .is_ok_and(|reparsed| reparsed.len() == 1 && reparsed[0] == *statement);
    if !same {
        return Err(ReadError::Rejected("query not supported".to_string()));
    }
    Ok(rewritten)
}

#[cfg(test)]
mod tests {
    use super::{
        looks_like_explain, reserialize, string_literals, validate, validate_and_scope, Checked,
        ReadError,
    };
    use sqlparser::dialect::GenericDialect;
    use sqlparser::parser::Parser;

    #[test]
    fn looks_like_explain_agrees_with_validate_and_never_labels_a_select() {
        for (sql, want) in [
            ("EXPLAIN SELECT 1", true),
            ("  -- c\n /* x */ explain SELECT * FROM traces", true),
            ("EXPLAIN COPY traces TO '/tmp/x'", true),
            ("EXPLAIN SELEC", true),
            ("SELECT 1", false),
            ("/* EXPLAIN */ SELECT 1", false),
            ("-- EXPLAIN\nSELECT 1", false),
            ("SELECT 'EXPLAIN'", false),
            ("explainer", false),
            ("\"EXPLAIN\"", false),
            ("'unterminated", false),
        ] {
            assert_eq!(looks_like_explain(sql), want, "{sql}");
        }
        for sql in [
            "EXPLAIN SELECT * FROM traces",
            "/* c */ EXPLAIN SELECT * FROM traces",
            "SELECT * FROM traces",
            "/* EXPLAIN */ SELECT * FROM traces",
            "WITH e AS (SELECT * FROM traces) SELECT * FROM e",
            "(SELECT * FROM traces)",
        ] {
            let checked = validate(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(
                matches!(checked, Checked::Explain(_)),
                looks_like_explain(sql),
                "{sql}"
            );
        }
    }

    /// What every `traces` reference becomes.
    const WRAPPED: &str = "(SELECT * FROM traces)";

    fn ok(sql: &str) -> String {
        validate_and_scope(sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
    }
    fn rejected(sql: &str) {
        assert!(validate_and_scope(sql).is_err(), "must reject: {sql}");
    }

    #[test]
    fn traces_is_read_through_the_wrapper() {
        let out = ok("SELECT count(*) FROM traces");
        assert!(out.contains(WRAPPED), "{out}");
        rejected("SELECT * FROM spans");
    }

    #[test]
    fn percentile_cont_is_allowed_and_scoped() {
        let out =
            ok("SELECT percentile_cont(0.95) WITHIN GROUP (ORDER BY usage_total) FROM traces");
        assert!(out.contains(WRAPPED), "{out}");
        assert!(out.to_lowercase().contains("percentile_cont"), "{out}");
    }

    #[test]
    fn a_table_function_inside_within_group_is_rejected() {
        let sql = "SELECT percentile_cont(0.5) WITHIN GROUP \
                   (ORDER BY (SELECT count(*) FROM read_csv('/etc/passwd'))) FROM traces";
        assert!(matches!(
            validate_and_scope(sql),
            Err(ReadError::Rejected(_))
        ));
    }

    #[test]
    fn every_spelling_of_traces_is_scoped() {
        for sql in ["SELECT * FROM Traces", "SELECT * FROM \"TRACES\""] {
            let out = ok(sql);
            assert!(out.contains(WRAPPED), "{sql} -> {out}");
        }
        let out = ok("SELECT * FROM traces s JOIN traces t ON s.span_id = t.parent_span_id");
        assert_eq!(out.matches(WRAPPED).count(), 2, "{out}");
    }

    #[test]
    fn an_alias_survives_scoping() {
        let out = ok("SELECT s.span_id FROM traces AS s");
        assert!(out.contains(") AS s"), "{out}");
    }

    #[test]
    fn nested_and_cte_references_are_scoped() {
        let out = ok(
            "WITH x AS (SELECT * FROM traces) SELECT * FROM x WHERE span_id IN (SELECT span_id FROM traces)",
        );
        assert_eq!(out.matches(WRAPPED).count(), 2, "{out}");
    }

    #[test]
    fn only_a_single_select_is_accepted() {
        for sql in [
            "INSERT INTO traces VALUES (1)",
            "DELETE FROM traces",
            "COPY traces TO '/tmp/x.csv'",
            "ATTACH '/tmp/x.db'",
            "SET enable_external_access = true",
            "PRAGMA database_list",
            "CREATE TABLE t AS SELECT * FROM traces",
            "SELECT 1; SELECT 2",
            "",
            "not sql",
        ] {
            rejected(sql);
        }
    }

    #[test]
    fn other_relations_are_rejected_at_any_depth() {
        for sql in [
            "SELECT * FROM read_csv('/etc/passwd')",
            "SELECT * FROM iceberg_scan('s3://b/t/metadata/v1.metadata.json')",
            "SELECT * FROM traces WHERE span_id IN (SELECT * FROM read_parquet('/x'))",
            "WITH x AS (SELECT * FROM read_text('/etc/passwd')) SELECT * FROM x",
            "SELECT * FROM traces JOIN glob('/*') ON true",
            "SELECT * FROM main.traces",
            "SELECT * FROM temp.traces",
            "SELECT * FROM information_schema.tables",
            "SELECT * FROM duckdb_settings()",
            "SELECT * FROM other_table",
            "SELECT * FROM unnest([1, 2])",
        ] {
            rejected(sql);
        }
    }

    #[test]
    fn standard_sql_parses() {
        ok("SELECT name, count(*) AS n FROM traces WHERE start_time > 0 GROUP BY name ORDER BY n DESC LIMIT 10");
        ok("SELECT s.span_id, p.span_id FROM traces s LEFT JOIN traces p ON s.parent_span_id = p.span_id");
        ok("SELECT trace_id, row_number() OVER (PARTITION BY trace_id ORDER BY start_time) FROM traces");
    }

    #[test]
    fn time_functions_and_intervals_parse() {
        for sql in [
            "SELECT current_date FROM traces",
            "SELECT date_trunc('day', now()) FROM traces",
            "SELECT EXTRACT(hour FROM now()) FROM traces",
            "SELECT * FROM traces WHERE start_time > now() - INTERVAL '1 hour'",
        ] {
            ok(sql);
        }
    }

    #[test]
    fn both_sides_of_a_union_are_scoped() {
        let out = ok("SELECT * FROM traces UNION ALL SELECT * FROM traces WHERE trace_id = 't1'");
        assert_eq!(out.matches(WRAPPED).count(), 2, "{out}");
    }

    #[test]
    fn scalar_and_exists_subqueries_are_scoped() {
        let out = ok("SELECT (SELECT count(*) FROM traces) FROM traces \
             WHERE EXISTS (SELECT 1 FROM traces WHERE traces.trace_id = 't1')");
        assert_eq!(out.matches(WRAPPED).count(), 3, "{out}");
    }

    #[test]
    fn a_subquery_in_a_join_is_scoped() {
        let out = ok("SELECT * FROM traces JOIN (SELECT * FROM traces) t ON true");
        assert_eq!(out.matches(WRAPPED).count(), 2, "{out}");
    }

    #[test]
    fn a_writable_cte_is_rejected_not_silently_scoped() {
        for sql in [
            "WITH x AS (DELETE FROM traces RETURNING *) SELECT * FROM x",
            "WITH x AS (INSERT INTO traces (name) VALUES ('evil') RETURNING *) SELECT * FROM x",
            "WITH x AS (UPDATE traces SET name = 'evil' RETURNING *) SELECT * FROM x",
            "SELECT * FROM (INSERT INTO traces (name) VALUES ('evil') RETURNING *) AS t",
        ] {
            rejected(sql);
        }
    }

    #[test]
    fn a_cte_name_from_a_sibling_scope_is_not_visible() {
        rejected(r#"SELECT * FROM (WITH x AS (SELECT 1) SELECT 1) q, x"#);
    }

    #[test]
    fn a_cte_named_traces_is_rejected() {
        for sql in [
            "WITH traces AS (SELECT * FROM traces) SELECT * FROM traces",
            "WITH \"TRACES\" AS (SELECT 1) SELECT * FROM \"TRACES\"",
        ] {
            rejected(sql);
        }
    }

    #[test]
    fn only_the_allowlisted_literal_forms_are_accepted() {
        for sql in [
            "SELECT * FROM traces WHERE trace_id = $$abc$$",
            "SELECT * FROM traces WHERE trace_id = e'abc'",
            "SELECT * FROM traces WHERE trace_id = B'abc'",
            "SELECT * FROM traces WHERE trace_id = R'abc'",
            "SELECT * FROM traces WHERE trace_id = N'abc'",
            "SELECT * FROM traces WHERE trace_id = X'ab'",
            "SELECT * FROM traces WHERE trace_id = ?",
        ] {
            rejected(sql);
        }
        ok("SELECT * FROM traces WHERE trace_id = 't1' AND start_time > 0 AND is_root = true AND parent_span_id IS NULL");
    }

    #[test]
    fn select_into_locking_settings_format_and_pipes_are_rejected() {
        for sql in [
            "SELECT * INTO other_table FROM traces",
            "SELECT * FROM traces FOR UPDATE",
            "SELECT * FROM traces FOR SHARE",
            "SELECT * FROM traces SETTINGS enable_optimizer = false",
            "SELECT * FROM traces FORMAT JSONCompact",
            "FROM traces |> WHERE true",
        ] {
            rejected(sql);
        }
    }

    #[test]
    fn only_allowlisted_functions_are_accepted() {
        for sql in [
            "SELECT current_setting('foo') FROM traces",
            "SELECT getenv('HOME') FROM traces",
            "SELECT which_secret('s3') FROM traces",
            "SELECT * FROM traces WHERE duckdb_settings() IS NOT NULL",
            "SELECT pg_catalog.now() FROM traces",
        ] {
            rejected(sql);
        }
        ok("SELECT COUNT(*), SUM(1), Lower('X') FROM traces");
    }

    #[test]
    fn a_cte_body_cannot_reference_itself_or_a_later_sibling() {
        for sql in [
            r#"WITH "/data/t/a.parquet" AS (SELECT * FROM "/data/t/a.parquet") SELECT * FROM "/data/t/a.parquet""#,
            "WITH a AS (SELECT * FROM b), b AS (SELECT 1) SELECT * FROM a",
        ] {
            rejected(sql);
        }
        ok("WITH a AS (SELECT 1), b AS (SELECT * FROM a) SELECT * FROM b");
    }

    #[test]
    fn with_recursive_is_rejected() {
        rejected("WITH RECURSIVE t AS (SELECT 1) SELECT * FROM t");
    }

    #[test]
    fn a_ctes_from_clause_is_rejected() {
        let err = validate_and_scope(r#"WITH x (SELECT 1) FROM "/data/a.parquet" SELECT *"#)
            .expect_err("must reject");
        assert!(
            matches!(&err, ReadError::Rejected(m) if m.contains("FROM clause")),
            "{err:?}"
        );
    }

    #[test]
    fn an_ast_that_does_not_round_trip_is_rejected() {
        let stmt = Parser::parse_sql(&GenericDialect {}, "WITH x (SELECT 1) FROM foo SELECT *")
            .unwrap()
            .remove(0);
        let err = reserialize(&stmt).expect_err("must not round-trip");
        assert!(
            matches!(&err, ReadError::Rejected(m) if m == "query not supported"),
            "{err:?}"
        );
        assert!(
            reserialize(&Parser::parse_sql(&GenericDialect {}, "SELECT 1").unwrap()[0]).is_ok()
        );
    }

    #[test]
    fn backtick_quoted_identifiers_are_rejected() {
        rejected("SELECT `x FROM read_csv('/etc/passwd') --` FROM traces");
    }

    #[test]
    fn a_backtick_in_a_cte_definition_is_rejected() {
        for sql in [
            "WITH `a FROM read_csv('/etc/passwd') --` AS (SELECT 1) SELECT 1 FROM traces",
            "WITH x (`c`) AS (SELECT 1) SELECT 1 FROM traces",
            "WITH `x` AS (SELECT 1) SELECT * FROM x",
        ] {
            rejected(sql);
        }
    }

    #[test]
    fn a_double_quote_inside_an_identifier_round_trips() {
        let out = ok(r#"SELECT 1 AS "a""b" FROM traces"#);
        assert!(out.contains(r#""a""b""#), "{out}");
    }

    #[test]
    fn traces_modifiers_long_literals_and_for_xml_json_are_rejected() {
        for sql in [
            "SELECT * FROM traces TABLESAMPLE (10 PERCENT)",
            "SELECT * FROM traces TABLESAMPLE BERNOULLI (10)",
            "SELECT * FROM traces WHERE start_time > 1L",
            "SELECT * FROM traces FOR XML AUTO",
        ] {
            rejected(sql);
        }
    }

    fn explained(sql: &str) -> String {
        match validate(sql) {
            Ok(Checked::Explain(inner)) => inner,
            other => panic!("{sql}: want Explain, got {other:?}"),
        }
    }

    #[test]
    fn explain_scopes_its_select_exactly_as_the_select_alone() {
        let inner = explained("EXPLAIN SELECT * FROM traces");
        assert!(inner.contains(WRAPPED), "{inner}");
        assert!(!inner.to_uppercase().contains("EXPLAIN"), "{inner}");
        assert_eq!(inner, ok("SELECT * FROM traces"));
        assert_eq!(
            validate("SELECT * FROM traces").unwrap(),
            Checked::Query(inner)
        );
    }

    #[test]
    fn only_a_plain_explain_of_a_select_is_accepted() {
        for sql in [
            "EXPLAIN ANALYZE SELECT * FROM traces",
            "EXPLAIN VERBOSE SELECT * FROM traces",
            "EXPLAIN FORMAT JSON SELECT * FROM traces",
            "EXPLAIN (FORMAT JSON) SELECT * FROM traces",
            "EXPLAIN (ANALYZE) SELECT * FROM traces",
            "EXPLAIN QUERY PLAN SELECT * FROM traces",
            "EXPLAIN ESTIMATE SELECT * FROM traces",
            "DESCRIBE SELECT * FROM traces",
            "DESC SELECT * FROM traces",
            "EXPLAIN traces",
            "EXPLAIN EXPLAIN SELECT * FROM traces",
            "EXPLAIN COPY traces TO '/tmp/x.csv'",
            "EXPLAIN INSERT INTO traces VALUES (1)",
            "EXPLAIN SELECT * FROM read_csv('/x')",
            "EXPLAIN SELECT * FROM other_table",
            "EXPLAIN SELECT 1 FROM traces; SELECT 2",
        ] {
            assert!(validate(sql).is_err(), "must reject: {sql}");
        }
    }

    #[test]
    fn validate_and_scope_still_refuses_an_explain() {
        rejected("EXPLAIN SELECT * FROM traces");
    }

    #[test]
    fn string_literals_are_the_quoted_strings_only() {
        let sql = ok(r#"SELECT "a'b" FROM traces WHERE name = 'it''s /x' AND n > 1"#);
        assert_eq!(string_literals(&sql), ["it's /x"]);
    }

    #[test]
    fn traces_latest_is_scoped_and_keeps_the_newest_write_per_span() {
        let out = ok("SELECT count(*) FROM traces_latest");
        assert!(
            out.contains("PARTITION BY trace_id, span_id, start_time ORDER BY written_at DESC"),
            "{out}"
        );
        assert!(
            !out.contains("traces_latest WHERE"),
            "replaced, not passed through: {out}"
        );
        // Unaliased, the relation keeps its own name for qualified columns.
        ok("SELECT traces_latest.span_id FROM traces_latest");
        ok("SELECT l.span_id FROM traces_latest l JOIN traces t ON t.span_id = l.span_id");
        ok("SELECT count(*) FROM TRACES_LATEST");
    }

    #[test]
    fn traces_latest_cannot_be_shadowed_or_qualified() {
        rejected("WITH traces_latest AS (SELECT 1) SELECT * FROM traces_latest");
        rejected("SELECT * FROM main.traces_latest");
        rejected("SELECT * FROM traces_latest TABLESAMPLE (10 PERCENT)");
    }

    #[test]
    fn map_and_json_columns_are_queryable() {
        for sql in [
            "SELECT attributes['http.response.status_code'] FROM traces",
            "SELECT element_at(resource_attributes, 'host.name') FROM traces_latest",
            "SELECT map_keys(scope_attributes), map_values(attributes), cardinality(attributes) FROM traces",
            "SELECT map_extract(attributes, 'error.type') FROM traces",
            "SELECT json_array_length(events), json_extract_string(events, '$[0].name') FROM traces",
            "SELECT json_extract(events, '$[0].attributes') FROM traces WHERE provider_name = 'openai'",
        ] {
            ok(sql);
        }
        // The allowlist still blocks anything that reads outside the table.
        rejected("SELECT read_json('/etc/passwd') FROM traces");
        rejected("SELECT json_execute_serialized_sql('x') FROM traces");
    }
}
