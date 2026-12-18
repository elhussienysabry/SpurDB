// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Records to Arrow `RecordBatch`, the boundary every sink receives.

pub use crate::common::schema::{is_time_column, Kind};
use crate::writer::sink::{SinkError, Value};
#[cfg(any(test, feature = "test-util"))]
use crate::writer::sink::{SpanRecord, Table};
use arrow::array::{
    Array, ArrayRef, BooleanBuilder, Int64Builder, ListBuilder, MapBuilder, StringBuilder,
    TimestampMicrosecondArray,
};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use std::collections::BTreeMap;
#[cfg(any(test, feature = "test-util"))]
use std::collections::HashMap;
use std::sync::Arc;

#[derive(Debug, Clone)]
pub struct TableBatch {
    #[cfg(any(test, feature = "test-util"))]
    pub table: Table,
    pub batch: RecordBatch,
}

/// Keep the highest `written_at` per record key within a flush; ties keep the earlier.
#[cfg(any(test, feature = "test-util"))]
fn precombine<'a>(records: &[&'a SpanRecord]) -> Vec<&'a SpanRecord> {
    let mut winner: HashMap<(&str, &str), usize> = HashMap::with_capacity(records.len());
    let mut collapsed = false;

    for (i, r) in records.iter().enumerate() {
        let key = (r.key.trace_id.as_str(), r.key.span_id.as_str());
        match winner.get(&key) {
            Some(&j) if records[j].written_at_micros >= r.written_at_micros => collapsed = true,
            Some(_) => {
                winner.insert(key, i);
                collapsed = true;
            }
            None => {
                winner.insert(key, i);
            }
        }
    }

    if !collapsed {
        return records.to_vec();
    }

    // A superseded row takes the winner's position: order is stable, not preserved.
    let mut keep: Vec<usize> = winner.into_values().collect();
    keep.sort_unstable();
    keep.into_iter().map(|i| records[i]).collect()
}

/// One trace-table batch, keeping the newest complete record per key.
#[cfg(any(test, feature = "test-util"))]
pub fn build(records: &[SpanRecord]) -> Result<Vec<TableBatch>, SinkError> {
    let rows: Vec<&SpanRecord> = records
        .iter()
        .filter(|record| !record.columns.is_empty())
        .collect();
    let rows = precombine(&rows);
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    Ok(vec![TableBatch {
        table: Table::Traces,
        batch: build_one(&rows)?,
    }])
}

#[cfg(any(test, feature = "test-util"))]
fn build_one(records: &[&SpanRecord]) -> Result<RecordBatch, SinkError> {
    let names = crate::common::schema::v1();
    let kinds: BTreeMap<&str, Kind> = names.iter().copied().collect();
    let order: Vec<&str> = names.iter().map(|(name, _)| *name).collect();

    let mut builders: Vec<Builder> = order
        .iter()
        .map(|c| Builder::new(kinds[*c], is_time_column(c)))
        .collect();
    let slot: HashMap<&str, usize> = order.iter().enumerate().map(|(i, c)| (*c, i)).collect();

    for r in records {
        for (k, v) in &r.columns {
            if let Some(&i) = slot.get(k) {
                builders[i].push(v);
            }
        }
        for b in builders.iter_mut() {
            b.finish_row();
        }
    }

    let mut fields = Vec::with_capacity(order.len());
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(order.len());
    for (col, b) in order.iter().zip(builders) {
        let (dt, arr) = b.finish();
        fields.push(Field::new(*col, dt, true));
        arrays.push(arr);
    }

    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
        .map_err(|e| SinkError::Encode(e.to_string()))
}

enum Builder {
    Bool(BooleanBuilder, bool),
    I64(Int64Builder, bool, /* is_time */ bool),
    Str(StringBuilder, bool),
    StrList(ListBuilder<StringBuilder>, bool),
    StrMap(MapBuilder<StringBuilder, StringBuilder>, bool),
    JsonMap(StringBuilder, bool),
}

impl Builder {
    fn new(kind: Kind, is_time: bool) -> Self {
        match kind {
            Kind::Bool => Builder::Bool(BooleanBuilder::new(), false),
            Kind::I64 => Builder::I64(Int64Builder::new(), false, is_time),
            Kind::Str => Builder::Str(StringBuilder::new(), false),
            Kind::StrList => Builder::StrList(ListBuilder::new(StringBuilder::new()), false),
            Kind::StrMap => Builder::StrMap(
                MapBuilder::new(None, StringBuilder::new(), StringBuilder::new()),
                false,
            ),
            Kind::JsonMap => Builder::JsonMap(StringBuilder::new(), false),
        }
    }

    /// A value disagreeing with the column's type becomes a null.
    fn push(&mut self, v: &Value) {
        match (&mut *self, v) {
            (Builder::Bool(b, set), Value::Bool(x)) => {
                b.append_value(*x);
                *set = true;
            }
            (Builder::I64(b, set, _), Value::I64(x)) => {
                b.append_value(*x);
                *set = true;
            }
            (Builder::Str(b, set), Value::Str(x)) => {
                b.append_value(x);
                *set = true;
            }
            (Builder::StrList(b, set), Value::StrList(xs)) => {
                for x in xs {
                    b.values().append_value(x);
                }
                b.append(true);
                *set = true;
            }
            (Builder::StrMap(b, set), Value::StrMap(values)) => {
                for (key, value) in values {
                    b.keys().append_value(key);
                    b.values().append_value(value);
                }
                b.append(true).expect("one value per metadata key");
                *set = true;
            }
            (Builder::JsonMap(b, set), Value::I64Map(m)) => {
                b.append_value(json_map(m));
                *set = true;
            }
            (Builder::JsonMap(b, set), Value::F64Map(m)) => {
                b.append_value(json_map(m));
                *set = true;
            }
            _ => self.push_null(),
        }
    }

    fn push_str(&mut self, x: &str) {
        match self {
            Builder::Str(b, set) => {
                b.append_value(x);
                *set = true;
            }
            _ => self.push_null(),
        }
    }

    fn push_i64(&mut self, x: i64) {
        match self {
            Builder::I64(b, set, _) => {
                b.append_value(x);
                *set = true;
            }
            _ => self.push_null(),
        }
    }

    fn push_bool(&mut self, x: bool) {
        match self {
            Builder::Bool(b, set) => {
                b.append_value(x);
                *set = true;
            }
            _ => self.push_null(),
        }
    }

    fn push_str_list(&mut self, xs: &[String]) {
        match self {
            Builder::StrList(b, set) => {
                for x in xs {
                    b.values().append_value(x);
                }
                b.append(true);
                *set = true;
            }
            _ => self.push_null(),
        }
    }

    fn push_json(&mut self, x: &str) {
        match self {
            Builder::JsonMap(b, set) => {
                b.append_value(x);
                *set = true;
            }
            _ => self.push_null(),
        }
    }

    fn push_null(&mut self) {
        match self {
            Builder::Str(b, set) | Builder::JsonMap(b, set) => {
                b.append_null();
                *set = true;
            }
            Builder::Bool(b, set) => {
                b.append_null();
                *set = true;
            }
            Builder::I64(b, set, _) => {
                b.append_null();
                *set = true;
            }
            Builder::StrMap(b, set) => {
                b.append(false).expect("one value per metadata key");
                *set = true;
            }
            Builder::StrList(b, set) => {
                b.append(false);
                *set = true;
            }
        }
    }

    fn finish_row(&mut self) {
        if !self.row_set() {
            self.push_null();
        }
        self.clear_row();
    }

    fn row_set(&self) -> bool {
        match self {
            Builder::Bool(_, s)
            | Builder::Str(_, s)
            | Builder::StrMap(_, s)
            | Builder::StrList(_, s)
            | Builder::JsonMap(_, s) => *s,
            Builder::I64(_, s, _) => *s,
        }
    }

    fn clear_row(&mut self) {
        match self {
            Builder::Bool(_, s)
            | Builder::Str(_, s)
            | Builder::StrMap(_, s)
            | Builder::StrList(_, s)
            | Builder::JsonMap(_, s) => *s = false,
            Builder::I64(_, s, _) => *s = false,
        }
    }

    fn finish(self) -> (DataType, ArrayRef) {
        match self {
            Builder::Bool(mut b, _) => (DataType::Boolean, Arc::new(b.finish()) as ArrayRef),
            Builder::I64(mut b, _, is_time) => {
                let values = b.finish();
                if is_time {
                    (
                        DataType::Timestamp(TimeUnit::Microsecond, None),
                        Arc::new(TimestampMicrosecondArray::from(
                            values.iter().collect::<Vec<Option<i64>>>(),
                        )) as ArrayRef,
                    )
                } else {
                    (DataType::Int64, Arc::new(values) as ArrayRef)
                }
            }
            Builder::Str(mut b, _) => (DataType::Utf8, Arc::new(b.finish()) as ArrayRef),
            Builder::StrMap(mut b, _) => {
                let array = b.finish();
                (array.data_type().clone(), Arc::new(array))
            }
            Builder::StrList(mut b, _) => {
                let arr = b.finish();
                (arr.data_type().clone(), Arc::new(arr) as ArrayRef)
            }
            Builder::JsonMap(mut b, _) => (DataType::Utf8, Arc::new(b.finish()) as ArrayRef),
        }
    }
}

fn json_map<V: serde::Serialize>(m: &std::collections::HashMap<String, V>) -> String {
    // Keys are client data: serialise properly. Non-finite floats become null, never `inf`.
    let sorted: BTreeMap<&str, &V> = m.iter().map(|(k, v)| (k.as_str(), v)).collect();
    serde_json::to_string(&sorted).expect("a map of numbers always serialises")
}

pub struct ColumnWriter {
    names: &'static [(&'static str, Kind)],
    builders: Vec<Builder>,
    #[cfg(any(test, feature = "test-util"))]
    slots: HashMap<&'static str, usize>,
    all_to_slot: Vec<Option<usize>>,
    appended_bytes: usize,
    rows: usize,
    /// Kept across requests so precombine is flush-wide.
    keys: std::collections::HashMap<String, (i64, usize)>,
    superseded: std::collections::HashSet<usize>,
}

impl ColumnWriter {
    pub fn new(schema_version: crate::common::schema::SchemaVersion) -> Self {
        let names = schema_version.columns();
        Self {
            names,
            builders: names
                .iter()
                .map(|(c, k)| Builder::new(*k, is_time_column(c)))
                .collect(),
            #[cfg(any(test, feature = "test-util"))]
            slots: names
                .iter()
                .enumerate()
                .map(|(i, (c, _))| (*c, i))
                .collect(),
            all_to_slot: crate::common::schema::ALL_COLUMNS
                .iter()
                .map(|c| names.iter().position(|(n, _)| n == c))
                .collect(),
            appended_bytes: 0,
            rows: 0,
            keys: std::collections::HashMap::new(),
            superseded: std::collections::HashSet::new(),
        }
    }

    /// Newest-wins: false means an existing row is at least as new. Ties keep the earlier row.
    pub fn claim_key_parts(&mut self, trace_id: &str, span_id: &str, written_at: i64) -> bool {
        let k = Self::key_of_parts(trace_id, span_id);
        match self.keys.get(&k) {
            Some(&(prev_ts, _)) if prev_ts >= written_at => false,
            Some(&(_, prev_row)) => {
                self.superseded.insert(prev_row);
                self.keys.insert(k, (written_at, self.rows));
                true
            }
            None => {
                self.keys.insert(k, (written_at, self.rows));
                true
            }
        }
    }

    fn key_of_parts(trace_id: &str, span_id: &str) -> String {
        let mut k = String::with_capacity(trace_id.len() + span_id.len() + 1);
        k.push_str(trace_id);
        k.push('\x1f');
        k.push_str(span_id);
        k
    }

    pub fn appended_bytes(&self) -> usize {
        self.appended_bytes
    }

    /// Unknown columns are ignored; the schema test catches them.
    #[cfg(any(test, feature = "test-util"))]
    pub fn set(&mut self, column: &str, value: &Value) {
        if let Some(&i) = self.slots.get(column) {
            self.builders[i].push(value);
        }
    }

    pub fn end_row(&mut self) {
        for b in self.builders.iter_mut() {
            b.finish_row();
        }
        self.rows += 1;
    }

    pub fn rows(&self) -> usize {
        self.rows
    }
}

impl crate::writer::sink::RowOut for ColumnWriter {
    fn set_str(&mut self, col: usize, v: &str) {
        if let Some(Some(i)) = self.all_to_slot.get(col) {
            self.appended_bytes += v.len();
            self.builders[*i].push_str(v);
        }
    }
    fn set_i64(&mut self, col: usize, v: i64) {
        if let Some(Some(i)) = self.all_to_slot.get(col) {
            self.appended_bytes += 8;
            self.builders[*i].push_i64(v);
        }
    }
    fn set_bool(&mut self, col: usize, v: bool) {
        if let Some(Some(i)) = self.all_to_slot.get(col) {
            self.appended_bytes += 1;
            self.builders[*i].push_bool(v);
        }
    }
    fn set_str_list(&mut self, col: usize, v: Vec<String>) {
        if let Some(Some(i)) = self.all_to_slot.get(col) {
            self.appended_bytes += v.iter().map(|s| s.len() + 1).sum::<usize>();
            self.builders[*i].push_str_list(&v);
        }
    }
    fn set_str_map(&mut self, col: usize, v: std::collections::BTreeMap<String, String>) {
        if let Some(Some(index)) = self.all_to_slot.get(col) {
            self.appended_bytes += v
                .iter()
                .map(|(key, value)| key.len() + value.len())
                .sum::<usize>();
            self.builders[*index].push(&Value::StrMap(v));
        }
    }
    fn set_i64_map(&mut self, col: usize, v: std::collections::HashMap<String, i64>) {
        if let Some(Some(i)) = self.all_to_slot.get(col) {
            let j = json_map(&v);
            self.appended_bytes += j.len();
            self.builders[*i].push_json(&j);
        }
    }
    fn set_f64_map(&mut self, col: usize, v: std::collections::HashMap<String, f64>) {
        if let Some(Some(i)) = self.all_to_slot.get(col) {
            let j = json_map(&v);
            self.appended_bytes += j.len();
            self.builders[*i].push_json(&j);
        }
    }
}

impl ColumnWriter {
    pub fn finish(self) -> Result<Option<TableBatch>, SinkError> {
        if self.rows == 0 || self.rows == self.superseded.len() {
            return Ok(None);
        }
        let mut fields = Vec::with_capacity(self.names.len());
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(self.names.len());
        for ((name, _), b) in self.names.iter().zip(self.builders) {
            let (dt, arr) = b.finish();
            fields.push(Field::new(*name, dt, true));
            arrays.push(arr);
        }
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
            .map_err(|e| SinkError::Encode(e.to_string()))?;
        let batch = if self.superseded.is_empty() {
            batch
        } else {
            let keep: arrow::array::UInt32Array = (0..self.rows)
                .filter(|i| !self.superseded.contains(i))
                .map(|i| Some(i as u32))
                .collect();
            let cols = batch
                .columns()
                .iter()
                .map(|c| arrow::compute::take(c.as_ref(), &keep, None))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| SinkError::Encode(e.to_string()))?;
            RecordBatch::try_new(batch.schema(), cols)
                .map_err(|e| SinkError::Encode(e.to_string()))?
        };
        Ok(Some(TableBatch {
            #[cfg(any(test, feature = "test-util"))]
            table: Table::Traces,
            batch,
        }))
    }
}

#[cfg(test)]
mod schema_tests {
    use super::*;
    use crate::writer::sink::{RecordKey, SpanRecord, Value};

    fn records(span_id: &str, written_at: i64, input: Option<&str>) -> Vec<SpanRecord> {
        let mut columns = crate::writer::sink::Columns::new();
        columns.insert("span_id", Value::Str(span_id.into()));
        columns.insert("name", Value::Str("llm-call".into()));
        columns.insert("written_at", Value::I64(written_at));
        columns.insert("start_time", Value::I64(1_000));
        if let Some(input) = input {
            columns.insert("input", Value::Str(input.into()));
        }
        vec![SpanRecord {
            key: RecordKey {
                trace_id: "t1".into(),
                span_id: span_id.into(),
            },
            table: Table::Traces,
            written_at_micros: written_at,
            columns,
        }]
    }

    #[test]
    fn non_finite_cost_values_serialise_to_valid_json() {
        let mut costs = HashMap::new();
        costs.insert("input".to_string(), f64::INFINITY);
        costs.insert("total".to_string(), f64::NAN);
        let mut records = records("s1", 1_000, None);
        records[0]
            .columns
            .insert("cost_details", Value::F64Map(costs));
        let batches = build(&records).unwrap();
        let column = batches[0].batch.column_by_name("cost_details").unwrap();
        let json = column
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap()
            .value(0);
        let parsed: serde_json::Value = serde_json::from_str(json).unwrap();
        assert_eq!(parsed["input"], serde_json::Value::Null);
        assert_eq!(parsed["total"], serde_json::Value::Null);
    }

    #[test]
    fn v1_writes_one_row_per_span_with_payload_columns() {
        let mut records = records("s1", 1_000, Some("question"));
        records.extend(self::records("s2", 1_000, Some("other")));
        let batches = build(&records).unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].table, Table::Traces);
        assert_eq!(batches[0].batch.num_rows(), 2);
        assert_eq!(
            batches[0]
                .batch
                .column_by_name("input")
                .unwrap()
                .null_count(),
            0
        );
    }

    #[test]
    fn newest_complete_record_does_not_inherit_an_older_payload() {
        let mut input = records("s1", 1_000, Some("stale payload"));
        input.extend(records("s1", 3_000, None));
        input.extend(records("s1", 2_000, Some("late stale payload")));
        let batches = build(&input).unwrap();
        assert_eq!(batches[0].batch.num_rows(), 1);
        assert_eq!(
            batches[0]
                .batch
                .column_by_name("input")
                .unwrap()
                .null_count(),
            1
        );
        let timestamp = batches[0]
            .batch
            .column_by_name("written_at")
            .unwrap()
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(timestamp.value(0), 3_000);
    }
}
