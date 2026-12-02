//! Export talash query results as Apache Arrow record batches, so columnar
//! engines (DataFusion, DuckDB, Polars) can consume them.
//!
//! Attribute column types depend on every row of the export, so the scan is
//! first collected into a compact column-wise buffer and batches are built from
//! that. Strings are interned once per export; dictionary columns share one
//! values array across all batches, which also keeps the IPC file writer from
//! re-sending dictionaries.

use std::collections::HashMap;
use std::fs::File;
use std::io::BufWriter;
use std::path::Path;
use std::sync::Arc;

use arrow_array::builder::{ListBuilder, StringBuilder};
use arrow_array::types::Int32Type;
use arrow_array::{
    Array, ArrayRef, BooleanArray, DictionaryArray, FixedSizeBinaryArray, Float64Array, Int32Array,
    Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray, UInt32Array, UInt64Array,
};
use arrow_buffer::{Buffer, NullBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use talash_core::Lake;
use talash_types::{Error, Filter, ListRef, Result, RunKind, Status, TextStore};

#[derive(Clone, Debug)]
pub struct ExportOptions {
    /// Rows per record batch.
    pub batch_rows: usize,
    /// Add `inputs` and `outputs` (List<Utf8>) columns.
    pub payloads: bool,
    /// Stop after this many runs.
    pub limit: Option<usize>,
}

impl Default for ExportOptions {
    fn default() -> Self {
        ExportOptions { batch_rows: 8192, payloads: false, limit: None }
    }
}

fn arrow_err(e: arrow_schema::ArrowError) -> Error {
    Error::Invalid(format!("arrow: {e}"))
}

/// Run the export into memory; every batch shares the returned schema.
pub fn export<T: TextStore>(
    lake: &Lake<T>,
    filter: &Filter,
    opts: &ExportOptions,
) -> Result<(SchemaRef, Vec<RecordBatch>)> {
    let built = collect(lake, filter, opts)?;
    let mut batches = Vec::with_capacity(built.len().div_ceil(built.batch_rows));
    for lo in (0..built.len()).step_by(built.batch_rows) {
        batches.push(built.batch(lo, (lo + built.batch_rows).min(built.len()))?);
    }
    Ok((built.schema.clone().unwrap(), batches))
}

/// Export into an Arrow IPC file; batches are built one at a time. Returns the row count.
pub fn write_ipc_file<T: TextStore>(
    lake: &Lake<T>,
    filter: &Filter,
    opts: &ExportOptions,
    path: &Path,
) -> Result<usize> {
    let built = collect(lake, filter, opts)?;
    let file = BufWriter::new(File::create(path)?);
    let mut w = arrow_ipc::writer::FileWriter::try_new(file, built.schema.as_ref().unwrap()).map_err(arrow_err)?;
    for lo in (0..built.len()).step_by(built.batch_rows) {
        let b = built.batch(lo, (lo + built.batch_rows).min(built.len()))?;
        w.write(&b).map_err(arrow_err)?;
    }
    w.finish().map_err(arrow_err)?;
    use std::io::Write;
    w.into_inner().map_err(arrow_err)?.flush()?;
    Ok(built.len())
}

#[derive(Default)]
struct Interner {
    map: HashMap<Arc<str>, u32>,
    vals: Vec<Arc<str>>,
}

impl Interner {
    fn id(&mut self, s: &str) -> u32 {
        if let Some(&i) = self.map.get(s) {
            return i;
        }
        let a: Arc<str> = Arc::from(s);
        let i = self.vals.len() as u32;
        self.vals.push(a.clone());
        self.map.insert(a, i);
        i
    }
    fn array(&self) -> ArrayRef {
        Arc::new(StringArray::from_iter_values(self.vals.iter().map(|s| &**s)))
    }
}

#[derive(Clone, Copy)]
enum Cell {
    S(u32),
    I(i64),
    F(f64),
    B(bool),
}

const HAS_STR: u8 = 1;
const HAS_INT: u8 = 2;
const HAS_FLOAT: u8 = 4;
const HAS_BOOL: u8 = 8;

#[derive(Default)]
struct AttrCol {
    /// Ascending row indexes that have a value.
    rows: Vec<u32>,
    cells: Vec<Cell>,
    dict: Interner,
    seen: u8,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Dict,
    Int,
    Float,
    Bool,
    Utf8,
}

impl Kind {
    fn of(seen: u8) -> Kind {
        match seen {
            HAS_STR => Kind::Dict,
            HAS_INT => Kind::Int,
            HAS_BOOL => Kind::Bool,
            s if s & (HAS_STR | HAS_BOOL) == 0 => Kind::Float,
            _ => Kind::Utf8,
        }
    }
    fn data_type(self) -> DataType {
        match self {
            Kind::Dict => dict_type(),
            Kind::Int => DataType::Int64,
            Kind::Float => DataType::Float64,
            Kind::Bool => DataType::Boolean,
            Kind::Utf8 => DataType::Utf8,
        }
    }
}

fn dict_type() -> DataType {
    DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8))
}

fn ts_type() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
}

fn list_utf8() -> DataType {
    DataType::List(Arc::new(Field::new("item", DataType::Utf8, true)))
}

#[derive(Default)]
struct Built {
    project: Arc<str>,
    batch_rows: usize,
    payloads: bool,
    run_id: Vec<u128>,
    trace_id: Vec<u128>,
    parent: Vec<u128>,
    thread: Vec<u128>,
    start: Vec<u64>,
    end: Vec<u64>,
    status: Vec<u8>,
    kind: Vec<u8>,
    tokens: Vec<u32>,
    cost: Vec<u64>,
    name: Vec<u32>,
    names: Interner,
    /// Tag ids of row i are `tag_ids[tag_off[i]..tag_off[i + 1]]`.
    tag_off: Vec<u32>,
    tag_ids: Vec<u32>,
    tags: Interner,
    attr_ix: HashMap<Box<str>, usize>,
    attr_keys: Vec<Box<str>>,
    attrs: Vec<AttrCol>,
    in_off: Vec<u32>,
    in_msgs: Vec<String>,
    out_off: Vec<u32>,
    out_msgs: Vec<String>,
    // Derived by `finish`.
    schema: Option<SchemaRef>,
    order: Vec<usize>,
    kinds: Vec<Kind>,
    attr_values: Vec<Option<ArrayRef>>,
    name_values: Option<ArrayRef>,
    tag_values: Option<ArrayRef>,
    /// Shared dictionary values (project, status, kind); the IPC file writer
    /// rejects a dictionary that is rebuilt per batch.
    fixed: Vec<ArrayRef>,
}

#[derive(Clone, Copy)]
enum Raw<'a> {
    S(&'a str),
    I(i64),
    F(f64),
    B(bool),
}

fn parse(b: &[u8]) -> Option<Raw<'_>> {
    let (&tag, rest) = b.split_first()?;
    Some(match tag {
        b's' => Raw::S(std::str::from_utf8(rest).ok()?),
        b'i' => Raw::I(i64::from_le_bytes(rest.try_into().ok()?)),
        b'f' => Raw::F(f64::from_bits(u64::from_le_bytes(rest.try_into().ok()?))),
        b'b' if rest.len() == 1 => Raw::B(rest[0] != 0),
        _ => return None,
    })
}

fn collect<T: TextStore>(lake: &Lake<T>, filter: &Filter, opts: &ExportOptions) -> Result<Built> {
    let mut b = Built {
        project: filter.project.clone(),
        batch_rows: opts.batch_rows.max(1),
        payloads: opts.payloads,
        tag_off: vec![0],
        in_off: vec![0],
        out_off: vec![0],
        ..Default::default()
    };
    let limit = opts.limit.unwrap_or(usize::MAX);
    let mut err: Option<Error> = None;
    let mut msgs: Vec<String> = Vec::new();
    if limit > 0 {
        lake.scan(filter, &mut |d| {
            let row = b.run_id.len() as u32;
            b.run_id.push(d.row.run_id);
            b.trace_id.push(d.trace_id);
            b.parent.push(d.row.parent_id);
            b.thread.push(d.thread_id);
            b.start.push(d.row.start);
            b.end.push(if d.row.status == Status::Open { 0 } else { d.row.end });
            b.status.push(d.row.status as u8);
            b.kind.push(d.row.kind as u8);
            b.tokens.push(d.row.tokens);
            b.cost.push(d.row.cost_nanos);
            let mut name = None;
            for &(key, bytes) in d.values {
                let Some(raw) = parse(bytes) else {
                    err = Some(Error::Corrupt(format!("undecodable value for key {key}")));
                    return false;
                };
                match (key, raw) {
                    ("name", Raw::S(s)) => {
                        name.get_or_insert_with(|| b.names.id(s));
                    }
                    ("tag", Raw::S(s)) => {
                        let id = b.tags.id(s);
                        b.tag_ids.push(id);
                    }
                    ("name" | "tag", _) => {}
                    _ => {
                        let ix = match b.attr_ix.get(key) {
                            Some(&i) => i,
                            None => {
                                let i = b.attrs.len();
                                b.attrs.push(AttrCol::default());
                                b.attr_keys.push(key.into());
                                b.attr_ix.insert(key.into(), i);
                                i
                            }
                        };
                        let col = &mut b.attrs[ix];
                        if col.rows.last() == Some(&row) {
                            continue; // first value of a repeated key wins
                        }
                        let (cell, flag) = match raw {
                            Raw::S(s) => (Cell::S(col.dict.id(s)), HAS_STR),
                            Raw::I(i) => (Cell::I(i), HAS_INT),
                            Raw::F(f) => (Cell::F(f), HAS_FLOAT),
                            Raw::B(v) => (Cell::B(v), HAS_BOOL),
                        };
                        col.seen |= flag;
                        col.rows.push(row);
                        col.cells.push(cell);
                    }
                }
            }
            let name = name.unwrap_or_else(|| b.names.id(""));
            b.name.push(name);
            b.tag_off.push(b.tag_ids.len() as u32);
            if opts.payloads {
                for (list, off, out) in
                    [(d.inputs, &mut b.in_off, &mut b.in_msgs), (d.outputs, &mut b.out_off, &mut b.out_msgs)]
                {
                    msgs.clear();
                    if let Err(e) = read(lake, &filter.project, list, &mut msgs) {
                        err = Some(e);
                        return false;
                    }
                    out.append(&mut msgs);
                    off.push(out.len() as u32);
                }
            }
            b.run_id.len() < limit
        });
    }
    if let Some(e) = err {
        return Err(e);
    }
    b.finish();
    Ok(b)
}

fn read<T: TextStore>(lake: &Lake<T>, project: &str, list: ListRef, out: &mut Vec<String>) -> Result<()> {
    lake.read_messages(project, list, out)
}

impl Built {
    fn len(&self) -> usize {
        self.run_id.len()
    }

    fn finish(&mut self) {
        let mut order: Vec<usize> = (0..self.attrs.len()).collect();
        order.sort_by(|&a, &b| self.attr_keys[a].cmp(&self.attr_keys[b]));
        let mut ids = 0i64;
        let mut fields = vec![
            dict_field("project", false, &mut ids),
            Field::new("run_id", DataType::FixedSizeBinary(16), false),
            Field::new("trace_id", DataType::FixedSizeBinary(16), false),
            Field::new("parent_id", DataType::FixedSizeBinary(16), true),
            Field::new("thread_id", DataType::FixedSizeBinary(16), true),
            Field::new("start", ts_type(), false),
            Field::new("end", ts_type(), true),
            dict_field("status", false, &mut ids),
            dict_field("kind", false, &mut ids),
            dict_field("name", false, &mut ids),
            Field::new("tokens", DataType::UInt32, false),
            Field::new("cost_nanos", DataType::UInt64, false),
            Field::new("latency_micros", DataType::UInt64, true),
            Field::new("tags", list_utf8(), false),
        ];
        for &i in &order {
            let kind = Kind::of(self.attrs[i].seen);
            self.kinds.push(kind);
            self.attr_values.push((kind == Kind::Dict).then(|| self.attrs[i].dict.array()));
            let fname = format!("attr.{}", self.attr_keys[i]);
            fields.push(if kind == Kind::Dict {
                dict_field(&fname, true, &mut ids)
            } else {
                Field::new(fname, kind.data_type(), true)
            });
        }
        if self.payloads {
            fields.push(Field::new("inputs", list_utf8(), false));
            fields.push(Field::new("outputs", list_utf8(), false));
        }
        self.order = order;
        let strs = |items: &[&str]| -> ArrayRef { Arc::new(StringArray::from_iter_values(items.iter().copied())) };
        self.fixed = vec![
            strs(&[&self.project]),
            strs(&(0..3).map(|i| Status::from_u8(i).as_str()).collect::<Vec<_>>()),
            strs(&(0..6).map(|i| RunKind::from_u8(i).as_str()).collect::<Vec<_>>()),
        ];
        self.name_values = Some(self.names.array());
        self.tag_values = Some(self.tags.array());
        self.schema = Some(Arc::new(Schema::new(fields)));
    }

    fn batch(&self, lo: usize, hi: usize) -> Result<RecordBatch> {
        let n = hi - lo;
        let mut cols: Vec<ArrayRef> = Vec::with_capacity(self.order.len() + 16);

        let dict = |keys: Vec<i32>, values: ArrayRef| -> ArrayRef {
            Arc::new(DictionaryArray::<Int32Type>::new(Int32Array::from(keys), values))
        };
        cols.push(dict(vec![0; n], self.fixed[0].clone()));
        let ids = |v: &[u128], nullable: bool| -> ArrayRef {
            let mut bytes = Vec::with_capacity(n * 16);
            for x in &v[lo..hi] {
                bytes.extend_from_slice(&x.to_be_bytes());
            }
            let nulls = nullable.then(|| NullBuffer::from(v[lo..hi].iter().map(|&x| x != 0).collect::<Vec<_>>()));
            Arc::new(FixedSizeBinaryArray::new(16, Buffer::from_vec(bytes), nulls))
        };
        cols.push(ids(&self.run_id, false));
        cols.push(ids(&self.trace_id, false));
        cols.push(ids(&self.parent, true));
        cols.push(ids(&self.thread, true));

        let ts = |v: Vec<i64>, nulls: Option<NullBuffer>| -> ArrayRef {
            Arc::new(TimestampMicrosecondArray::new(ScalarBuffer::from(v), nulls).with_timezone("UTC"))
        };
        let closed: Vec<bool> = self.status[lo..hi].iter().map(|&s| s != Status::Open as u8).collect();
        cols.push(ts(self.start[lo..hi].iter().map(|&x| x as i64).collect(), None));
        cols.push(ts(self.end[lo..hi].iter().map(|&x| x as i64).collect(), Some(NullBuffer::from(closed.clone()))));

        cols.push(dict(self.status[lo..hi].iter().map(|&s| s as i32).collect(), self.fixed[1].clone()));
        cols.push(dict(self.kind[lo..hi].iter().map(|&s| s as i32).collect(), self.fixed[2].clone()));
        cols.push(dict(
            self.name[lo..hi].iter().map(|&s| s as i32).collect(),
            self.name_values.clone().unwrap(),
        ));

        cols.push(Arc::new(UInt32Array::from(self.tokens[lo..hi].to_vec())));
        cols.push(Arc::new(UInt64Array::from(self.cost[lo..hi].to_vec())));
        let latency: Vec<u64> = (lo..hi).map(|i| self.end[i].saturating_sub(self.start[i])).collect();
        cols.push(Arc::new(UInt64Array::new(ScalarBuffer::from(latency), Some(NullBuffer::from(closed)))));

        let tag_values = self.tag_values.as_ref().unwrap();
        let mut tags = ListBuilder::new(StringBuilder::new());
        let tag_strs = tag_values.as_any().downcast_ref::<StringArray>().unwrap();
        for i in lo..hi {
            for &t in &self.tag_ids[self.tag_off[i] as usize..self.tag_off[i + 1] as usize] {
                tags.values().append_value(tag_strs.value(t as usize));
            }
            tags.append(true);
        }
        cols.push(Arc::new(tags.finish()));

        for (slot, &ai) in self.order.iter().enumerate() {
            let col = &self.attrs[ai];
            let a = col.rows.partition_point(|&r| (r as usize) < lo);
            let b = col.rows.partition_point(|&r| (r as usize) < hi);
            let at = |r: u32| r as usize - lo;
            let arr: ArrayRef = match self.kinds[slot] {
                Kind::Dict => {
                    let mut keys = vec![0i32; n];
                    let mut valid = vec![false; n];
                    for (&r, c) in col.rows[a..b].iter().zip(&col.cells[a..b]) {
                        if let Cell::S(id) = *c {
                            keys[at(r)] = id as i32;
                            valid[at(r)] = true;
                        }
                    }
                    let keys = Int32Array::new(ScalarBuffer::from(keys), Some(NullBuffer::from(valid)));
                    let values = self.attr_values[slot].clone().unwrap();
                    Arc::new(DictionaryArray::<Int32Type>::new(keys, values))
                }
                Kind::Int => {
                    let mut v = vec![None; n];
                    for (&r, c) in col.rows[a..b].iter().zip(&col.cells[a..b]) {
                        if let Cell::I(x) = *c {
                            v[at(r)] = Some(x);
                        }
                    }
                    Arc::new(Int64Array::from(v))
                }
                Kind::Float => {
                    let mut v = vec![None; n];
                    for (&r, c) in col.rows[a..b].iter().zip(&col.cells[a..b]) {
                        match *c {
                            Cell::F(x) => v[at(r)] = Some(x),
                            Cell::I(x) => v[at(r)] = Some(x as f64),
                            _ => {}
                        }
                    }
                    Arc::new(Float64Array::from(v))
                }
                Kind::Bool => {
                    let mut v = vec![None; n];
                    for (&r, c) in col.rows[a..b].iter().zip(&col.cells[a..b]) {
                        if let Cell::B(x) = *c {
                            v[at(r)] = Some(x);
                        }
                    }
                    Arc::new(BooleanArray::from(v))
                }
                Kind::Utf8 => {
                    let mut v: Vec<Option<String>> = vec![None; n];
                    for (&r, c) in col.rows[a..b].iter().zip(&col.cells[a..b]) {
                        v[at(r)] = Some(match *c {
                            Cell::S(id) => col.dict.vals[id as usize].to_string(),
                            Cell::I(x) => x.to_string(),
                            Cell::F(x) => x.to_string(),
                            Cell::B(x) => x.to_string(),
                        });
                    }
                    Arc::new(StringArray::from(v))
                }
            };
            cols.push(arr);
        }

        if self.payloads {
            for (off, msgs) in [(&self.in_off, &self.in_msgs), (&self.out_off, &self.out_msgs)] {
                let mut lb = ListBuilder::new(StringBuilder::new());
                for i in lo..hi {
                    for m in &msgs[off[i] as usize..off[i + 1] as usize] {
                        lb.values().append_value(m);
                    }
                    lb.append(true);
                }
                cols.push(Arc::new(lb.finish()));
            }
        }
        RecordBatch::try_new(self.schema.clone().unwrap(), cols).map_err(arrow_err)
    }
}

/// Each dictionary field needs its own id, or the IPC file writer treats the
/// shared id as one dictionary being replaced.
fn dict_field(name: &str, nullable: bool, next: &mut i64) -> Field {
    *next += 1;
    Field::new_dict(name, dict_type(), nullable, *next - 1, false)
}
