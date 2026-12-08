//! Reads one Delta data file with its deletion vector applied.
//!
//! A split carries the file, the DV descriptor JSON that Spark hands the scan, and the physical
//! schema to read. No table snapshot is needed. Parquet reading, column matching (field id, then
//! name) and type widening are the kernel's; this module adds the DV and the Arrow stream. Which
//! object store a file is read from is decided in [`crate::store`].
use std::collections::BTreeMap;
use std::ops::Range;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;

use arrow_array::{
    Array, BooleanArray, Int64Array, RecordBatch, RecordBatchOptions, RecordBatchReader,
};
use arrow_schema::{ArrowError, Schema as ArrowSchema, SchemaRef as ArrowSchemaRef};
use arrow_select::filter::filter_record_batch;
use delta_kernel::actions::deletion_vector::DeletionVectorDescriptor;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::schema::{MetadataColumnSpec, SchemaRef, StructType};
use delta_kernel::{Engine, FileMeta, PredicateRef};
use url::Url;

use crate::store::{self, SharedEngine};

/// A data file as the kernel wants it.
pub struct DataFile {
    pub meta: FileMeta,
    /// The byte range of the file this split covers, or None for the whole file. Only the row
    /// groups that start inside it are read.
    pub range: Option<Range<u64>>,
}

impl DataFile {
    /// Restricts the read to the split `[start, start + length)` of the file. A split that covers
    /// the whole file, or has no length (unknown), reads the whole file.
    pub fn set_split(&mut self, start: i64, length: i64) {
        self.range = if start < 0 || length <= 0 {
            None
        } else {
            let (start, end) = (start as u64, (start as u64).saturating_add(length as u64));
            (start > 0 || end < self.meta.size).then_some(start..end)
        };
    }
}

/// Parses a data file location: an absolute local path, or a URL (`file://`, `s3://`, `s3a://`,
/// `gs://`, `abfss://`, ...). A relative path has no store to read from, so it is rejected.
///
/// The path part is a raw file path or object key, as Spark gives it after unescaping the Hive
/// partition-directory escapes: `p=a%25b` is a directory whose name contains the characters `%25`,
/// not `%`. It is percent-encoded here, so the store, which decodes a URL path, asks for exactly
/// that key.
pub fn parse_location(file_path: &str) -> Result<Url, String> {
    // Never put the raw string in an error: it may carry credentials or a signature.
    let shown = store::redact_text(file_path);
    let not_absolute = || format!("not an absolute path: {shown}");
    let bad = |why: &str| {
        format!("data file location must be an absolute path or a URL ({why}): {shown}")
    };
    if file_path.starts_with('/') {
        return Url::from_file_path(file_path).map_err(|_| not_absolute());
    }
    let (scheme, rest) = file_path.split_once(':').ok_or_else(|| bad("no scheme"))?;
    let scheme_ok = scheme
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic())
        && scheme
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'));
    if !scheme_ok {
        return Err(bad("bad scheme"));
    }
    if scheme.eq_ignore_ascii_case("file") {
        // `file:/p`, `file:///p`, `file://localhost/p`: the path is what follows the authority.
        let path = match rest.strip_prefix("//") {
            Some(after) => &after[after.find('/').unwrap_or(after.len())..],
            None => rest,
        };
        return Url::from_file_path(path).map_err(|_| not_absolute());
    }
    let after = rest.strip_prefix("//").ok_or_else(|| bad("no authority"))?;
    let (authority, path) = after.split_at(after.find('/').unwrap_or(after.len()));
    Url::parse(&format!("{scheme}://{authority}{}", encode_path(path)))
        .map_err(|e| bad(&e.to_string()))
}

/// Percent-encodes every byte of a raw path except unreserved characters and `/`.
fn encode_path(path: &str) -> String {
    let mut out = String::with_capacity(path.len());
    for b in path.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~' | b'/') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Resolves the file's size when the caller does not know it (`file_size <= 0`), with one `head`
/// request on its store.
pub fn resolve_file(
    location: Url,
    file_size: i64,
    engine: &SharedEngine,
) -> Result<DataFile, String> {
    let size = if file_size > 0 {
        file_size as u64
    } else {
        engine
            .storage_handler()
            .head(&location)
            .map_err(|e| format!("cannot stat {}: {e}", store::redact(&location)))?
            .size
    };
    Ok(DataFile {
        meta: FileMeta {
            location,
            last_modified: 0,
            size,
        },
        range: None,
    })
}

/// Parses the physical schema: Delta schema JSON, as in the table's `schemaString` but with
/// physical column names (column mapping) and field-id metadata where the table has them.
pub fn parse_schema(schema_json: &str) -> Result<SchemaRef, String> {
    if schema_json.is_empty() {
        return Err("physical_schema_json is required".into());
    }
    let schema: StructType =
        serde_json::from_str(schema_json).map_err(|e| format!("bad physical schema: {e}"))?;
    Ok(Arc::new(schema))
}

/// Resolves a DV descriptor JSON to the sorted positions of deleted rows. `None` means no DV.
///
/// `table_root` is a directory URL, needed only for storage type `u` (a UUID file relative to the
/// table). Inline (`i`) and absolute-path (`p`) DVs resolve without it.
///
/// A DV file can live in a different bucket than the data file (an absolute-path DV), so it is read
/// with the engine for its own URL; `data_engine` serves inline DVs, which need no I/O.
pub fn resolve_deleted_rows(
    descriptor_json: &str,
    table_root: &str,
    options: &BTreeMap<String, String>,
    data_engine: &Arc<SharedEngine>,
) -> Result<Option<Vec<u64>>, String> {
    if descriptor_json.is_empty() {
        return Ok(None);
    }
    let descriptor: DeletionVectorDescriptor = serde_json::from_str(descriptor_json)
        .map_err(|e| format!("bad deletion vector descriptor: {e}"))?;
    let root = if table_root.is_empty() {
        let is_table_relative = serde_json::from_str::<serde_json::Value>(descriptor_json)
            .ok()
            .and_then(|v| {
                v.get("storageType")
                    .and_then(|s| s.as_str())
                    .map(|s| s == "u")
            })
            .unwrap_or(false);
        if is_table_relative {
            return Err(
                "deletion vector is table-relative (storageType u) but no table root was given"
                    .into(),
            );
        }
        // Inline and absolute-path DVs never look at the root.
        url::Url::parse("file:///").expect("valid url")
    } else {
        let mut root = url::Url::parse(table_root)
            .map_err(|e| format!("bad table root {}: {e}", store::redact_text(table_root)))?;
        if !root.path().ends_with('/') {
            root.set_path(&format!("{}/", root.path()));
        }
        root
    };
    let engine = match descriptor
        .absolute_path(&root)
        .map_err(|e| format!("bad deletion vector location: {e}"))?
    {
        Some(dv_url) => store::engine_for(&dv_url, options)?,
        None => data_engine.clone(),
    };
    let rows = descriptor
        .row_indexes(engine.storage_handler(), &root)
        .map_err(|e| format!("failed to read deletion vector: {e}"))?;
    // The kernel does not compare what it decoded with what the log says. A mismatch means a
    // truncated or wrong file, and reading on would return rows that should be deleted.
    if rows.len() as i64 != descriptor.cardinality {
        return Err(format!(
            "deletion vector has {} rows but its descriptor says {}",
            rows.len(),
            descriptor.cardinality
        ));
    }
    if !rows.windows(2).all(|w| w[0] < w[1]) {
        return Err("deletion vector positions are not sorted and unique".into());
    }
    Ok(Some(rows))
}

/// Name of the helper column that carries each row's position in its file. Not part of the output.
const ROW_INDEX_COLUMN: &str = "__delta_cpp_row_index";

/// Drops the rows of `batch` whose file position is in `deleted` (sorted, unique), and removes the
/// row-index column. Positions come from the column, not from counting rows: the kernel may skip
/// row groups (predicate pushdown), after which a batch no longer starts where the last one ended.
pub fn drop_deleted(batch: RecordBatch, deleted: &[u64]) -> Result<RecordBatch, ArrowError> {
    let idx = batch.schema().index_of(ROW_INDEX_COLUMN)?;
    let positions = batch
        .column(idx)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| ArrowError::SchemaError("row index column is not a long".into()))?;
    let n = positions.len();
    let mut keep = vec![true; n];
    let mut any = false;
    if n > 0 {
        // Row indexes ascend within a file; only deleted rows between the first and last matter.
        let (first, last) = (positions.value(0) as u64, positions.value(n - 1) as u64);
        let lo = deleted.partition_point(|d| *d < first);
        let hi = deleted.partition_point(|d| *d <= last);
        for d in &deleted[lo..hi] {
            if let Ok(i) = positions.values().binary_search(&(*d as i64)) {
                keep[i] = false;
                any = true;
            }
        }
    }
    let mut columns = batch.columns().to_vec();
    let mut fields = batch.schema().fields().to_vec();
    columns.remove(idx);
    fields.remove(idx);
    // With every real column projected away (`count(*)`), only the row count is left to carry.
    let options = RecordBatchOptions::new().with_row_count(Some(n));
    let batch =
        RecordBatch::try_new_with_options(Arc::new(ArrowSchema::new(fields)), columns, &options)?;
    if any {
        filter_record_batch(&batch, &BooleanArray::from(keep))
    } else {
        Ok(batch)
    }
}

/// Gives `batch` exactly the schema the stream declared. The Parquet reader keeps the file's own
/// names for nested children (`item` or `element` in a list, `key_value` or `entries` in a map) and
/// its own field metadata, so batches of different files differ from the declared schema, and from
/// each other, in ways a consumer of an Arrow stream is entitled not to see. Columns are cast only
/// when the schemas differ; for equal data types a cast is a cheap re-wrap.
fn conform(batch: RecordBatch, declared: &ArrowSchemaRef) -> Result<RecordBatch, ArrowError> {
    if batch.schema() == *declared {
        return Ok(batch);
    }
    if batch.num_columns() != declared.fields().len() {
        return Err(ArrowError::SchemaError(format!(
            "the file has {} of the {} requested columns",
            batch.num_columns(),
            declared.fields().len()
        )));
    }
    let columns = batch
        .columns()
        .iter()
        .zip(declared.fields())
        .map(|(c, f)| {
            arrow_cast::cast(c, f.data_type()).map_err(|e| {
                ArrowError::SchemaError(format!("column {} does not fit its type: {e}", f.name()))
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(declared.clone(), columns, &options)
}

type KernelBatches = delta_kernel::FileDataReadResultIterator;

fn external<E: std::error::Error + Send + Sync + 'static>(e: E) -> ArrowError {
    ArrowError::ExternalError(Box::new(e))
}

/// Streams the live rows of one file, one kernel batch at a time.
struct LiveRows {
    batches: KernelBatches,
    schema: ArrowSchemaRef,
    /// Whether the batches carry the row-index helper column, to be removed on the way out.
    helper: bool,
    /// Sorted positions of deleted rows. May be empty.
    deleted: Vec<u64>,
    /// True when the whole file is read, so every deleted position must exist in it. False once a
    /// predicate may skip row groups: the rows after the last one read are then unknown.
    whole_file: bool,
    /// One past the highest file position seen so far.
    rows_seen: u64,
    done: bool,
}

impl LiveRows {
    fn convert(
        &mut self,
        data: Box<dyn delta_kernel::EngineData>,
    ) -> Result<RecordBatch, ArrowError> {
        let batch = ArrowEngineData::try_from_engine_data(data)
            .map_err(external)
            .map(RecordBatch::from)?;
        let batch = if self.helper {
            self.drop_helper(batch)?
        } else {
            batch
        };
        conform(batch, &self.schema)
    }

    fn drop_helper(&mut self, batch: RecordBatch) -> Result<RecordBatch, ArrowError> {
        let positions = batch
            .column_by_name(ROW_INDEX_COLUMN)
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .ok_or_else(|| ArrowError::SchemaError("kernel returned no row index".into()))?;
        if let Some(last) = positions.len().checked_sub(1) {
            self.rows_seen = self.rows_seen.max(positions.value(last) as u64 + 1);
        }
        drop_deleted(batch, &self.deleted)
    }
}

impl Iterator for LiveRows {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        // A panic here (the kernel's executor panics in the calling thread when an I/O worker
        // dies) must not unwind into the C++ caller, which would abort the process.
        let next = match catch_unwind(AssertUnwindSafe(|| self.batches.next())) {
            Ok(next) => next,
            Err(payload) => {
                self.done = true;
                return Some(Err(ArrowError::ExternalError(
                    format!(
                        "reading the file panicked: {}",
                        crate::util::panic_message(&*payload)
                    )
                    .into(),
                )));
            }
        };
        match next {
            Some(Err(e)) => {
                self.done = true;
                Some(Err(external(e)))
            }
            Some(Ok(data)) => {
                let result = self.convert(data);
                if result.is_err() {
                    self.done = true;
                }
                Some(result)
            }
            None => {
                self.done = true;
                // A DV that points past the end of the file means it belongs to a different
                // version of the file, so the result cannot be trusted.
                match self.deleted.last() {
                    Some(d) if self.whole_file && *d >= self.rows_seen => {
                        Some(Err(ArrowError::ExternalError(
                            format!(
                                "deletion vector references row {d} but the file has {} rows",
                                self.rows_seen
                            )
                            .into(),
                        )))
                    }
                    _ => None,
                }
            }
        }
    }
}

impl RecordBatchReader for LiveRows {
    fn schema(&self) -> ArrowSchemaRef {
        self.schema.clone()
    }
}

/// Opens the file on `engine` and returns a reader over its live rows. `predicate`, if given, lets
/// the kernel skip row groups it proves cannot match; it never removes rows inside a group.
pub fn open_with(
    engine: &SharedEngine,
    file: &DataFile,
    physical_schema: SchemaRef,
    deleted: Option<&[u64]>,
    predicate: Option<PredicateRef>,
) -> Result<impl RecordBatchReader + Send + 'static, String> {
    let arrow_schema: ArrowSchema = physical_schema
        .as_ref()
        .try_into_arrow()
        .map_err(|e: ArrowError| format!("schema to arrow: {e}"))?;
    let deleted = deleted.map(<[u64]>::to_vec).unwrap_or_default();
    // Ask the kernel for each row's real position in the file when there is a DV to apply. Also
    // when no column is wanted (`count(*)`): the kernel cannot read an empty schema, so it reads
    // the position alone and the batches are emptied of columns on the way out.
    let helper = !deleted.is_empty() || physical_schema.fields().len() == 0;
    let read_schema = if !helper {
        physical_schema
    } else {
        Arc::new(
            physical_schema
                .add_metadata_column(ROW_INDEX_COLUMN, MetadataColumnSpec::RowIndex)
                .map_err(|e| format!("cannot add row index column: {e}"))?,
        )
    };
    let whole_file = predicate.is_none() && file.range.is_none();
    // Always through the single-file path: it is the one that can read ahead.
    let batches = engine
        .default_parquet_handler()
        .read_parquet_file_range(
            &file.meta,
            read_schema,
            predicate,
            file.range.clone(),
            crate::store::read_ahead(),
        )
        .map_err(|e| format!("open parquet: {e}"))?;
    Ok(LiveRows {
        batches,
        schema: Arc::new(arrow_schema),
        helper,
        deleted,
        whole_file,
        rows_seen: 0,
        done: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::Int32Array;
    use delta_kernel::EngineData;

    /// Batches of `(first_file_position, rows)`; the value in each row equals its file position.
    fn live_rows(batches: Vec<(i64, i64)>, deleted: Vec<u64>, whole_file: bool) -> LiveRows {
        let data: Vec<delta_kernel::KernelResult<Box<dyn EngineData>>> = batches
            .into_iter()
            .map(|(start, n)| {
                let pos = Int64Array::from((start..start + n).collect::<Vec<_>>());
                let col =
                    Int32Array::from((start..start + n).map(|p| p as i32).collect::<Vec<_>>());
                let b = RecordBatch::try_from_iter([
                    ("v", Arc::new(col) as _),
                    (ROW_INDEX_COLUMN, Arc::new(pos) as _),
                ])
                .unwrap();
                Ok(Box::new(ArrowEngineData::new(b)) as Box<dyn EngineData>)
            })
            .collect();
        LiveRows {
            batches: Box::new(data.into_iter()),
            schema: Arc::new(ArrowSchema::new(vec![arrow_schema::Field::new(
                "v",
                arrow_schema::DataType::Int32,
                false,
            )])),
            helper: true,
            deleted,
            whole_file,
            rows_seen: 0,
            done: false,
        }
    }

    #[test]
    fn dv_past_the_end_of_the_file_is_an_error() {
        let results: Vec<_> = live_rows(vec![(0, 4)], vec![1, 9], true).collect();
        assert!(results[0].is_ok());
        let err = results[1].as_ref().unwrap_err().to_string();
        assert!(
            err.contains("references row 9 but the file has 4 rows"),
            "{err}"
        );
        assert_eq!(results.len(), 2, "stream ends after the error");
    }

    #[test]
    fn dv_inside_the_file_ends_cleanly() {
        let results: Vec<_> = live_rows(vec![(0, 4), (4, 4)], vec![3, 4], true).collect();
        assert!(results.iter().all(|r| r.is_ok()));
        assert_eq!(results.len(), 2);
    }

    #[test]
    fn batches_that_do_not_start_at_zero_use_their_real_positions() {
        // Row group 0 (positions 0..4) was skipped; the first batch starts at position 4.
        let out: Vec<_> = live_rows(vec![(4, 4)], vec![1, 5, 7], false)
            .collect::<Result<_, _>>()
            .unwrap();
        let v: Vec<i32> = out[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .values()
            .to_vec();
        assert_eq!(v, [4, 6]);
        assert_eq!(out[0].num_columns(), 1, "row index column is removed");
    }

    #[test]
    fn deleted_rows_in_skipped_groups_are_not_an_error() {
        let results: Vec<_> = live_rows(vec![(4, 4)], vec![1, 20], false).collect();
        assert!(results.iter().all(|r| r.is_ok()), "{results:?}");
    }

    /// A file of three row groups of 4 rows each, `v` = 0..12, written to a fresh temp directory.
    fn three_row_groups() -> (std::path::PathBuf, DataFile) {
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let dir = std::env::temp_dir().join(format!("delta-cpp-rg-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("rg.parquet");
        let col = Int32Array::from((0..12).collect::<Vec<_>>());
        let batch = RecordBatch::try_from_iter([("v", Arc::new(col) as _)]).unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(4))
            .build();
        let mut w = ArrowWriter::try_new(
            std::fs::File::create(&path).unwrap(),
            batch.schema(),
            Some(props),
        )
        .unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        let size = std::fs::metadata(&path).unwrap().len();
        let meta = FileMeta {
            location: Url::from_file_path(&path).unwrap(),
            last_modified: 0,
            size,
        };
        (dir, DataFile { meta, range: None })
    }

    fn read_v(
        file: &DataFile,
        deleted: &[u64],
        predicate: Option<PredicateRef>,
    ) -> Result<Vec<i32>, ArrowError> {
        let engine = store::engine_for(&file.meta.location, &BTreeMap::new()).unwrap();
        let schema = parse_schema(
            r#"{"type":"struct","fields":[{"name":"v","type":"integer","nullable":true,"metadata":{}}]}"#,
        )
        .unwrap();
        let reader = open_with(&engine, file, schema, Some(deleted), predicate).unwrap();
        let mut out = vec![];
        for b in reader {
            let b = b?;
            assert_eq!(b.num_columns(), 1, "helper column must not leak");
            out.extend(
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values(),
            );
        }
        Ok(out)
    }

    #[test]
    fn dv_is_applied_by_file_position_when_row_groups_are_skipped() {
        use delta_kernel::expressions::{column_expr, Expression, Predicate};
        let (dir, file) = three_row_groups();
        // Delete one row in each group: positions 1, 5 and 10.
        let deleted = [1u64, 5, 10];
        // No predicate: every group is read.
        assert_eq!(
            read_v(&file, &deleted, None).unwrap(),
            [0, 2, 3, 4, 6, 7, 8, 9, 11]
        );
        // `v >= 4` proves group 0 (values 0..=3) cannot match, so the kernel skips it. The batch
        // then starts at position 4, and the deleted rows must still be 5 and 10.
        let pred: PredicateRef =
            Arc::new(Predicate::ge(column_expr!("v"), Expression::literal(4i32)));
        assert_eq!(
            read_v(&file, &deleted, Some(pred)).unwrap(),
            [4, 6, 7, 8, 9, 11]
        );
        // A DV entry inside a skipped group is not an error when a predicate is in play.
        let pred: PredicateRef =
            Arc::new(Predicate::ge(column_expr!("v"), Expression::literal(8i32)));
        assert_eq!(read_v(&file, &deleted, Some(pred)).unwrap(), [8, 9, 11]);
        std::fs::remove_dir_all(dir).ok();
    }

    // ---- split ranges ------------------------------------------------------------------------

    /// Where each row group of `file` starts, and the file size.
    fn row_group_starts(file: &DataFile) -> Vec<u64> {
        use parquet::file::reader::{FileReader, SerializedFileReader};
        let path = file.meta.location.to_file_path().unwrap();
        let reader = SerializedFileReader::new(std::fs::File::open(path).unwrap()).unwrap();
        reader
            .metadata()
            .row_groups()
            .iter()
            .map(|rg| rg.column(0).byte_range().0)
            .collect()
    }

    fn read_split(
        file: &DataFile,
        range: Option<Range<u64>>,
        deleted: &[u64],
        predicate: Option<PredicateRef>,
    ) -> Vec<i32> {
        let split = DataFile {
            meta: file.meta.clone(),
            range,
        };
        read_v(&split, deleted, predicate).unwrap()
    }

    #[test]
    fn splits_of_a_file_read_each_row_group_once() {
        let (dir, file) = three_row_groups();
        let starts = row_group_starts(&file);
        let size = file.meta.size;
        assert_eq!(starts.len(), 3);
        let deleted = [1u64, 5, 10];
        // Three splits that cut the file just before each row group, as Spark would.
        let first = read_split(&file, Some(0..starts[1]), &deleted, None);
        let second = read_split(&file, Some(starts[1]..starts[2]), &deleted, None);
        let third = read_split(&file, Some(starts[2]..size), &deleted, None);
        assert_eq!(first, [0, 2, 3]);
        assert_eq!(second, [4, 6, 7]);
        // Row 10 is deleted by its position in the whole file, not in the split.
        assert_eq!(third, [8, 9, 11]);
        let whole = read_split(&file, None, &deleted, None);
        assert_eq!([first, second, third].concat(), whole);
        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn a_row_group_belongs_to_the_split_that_holds_its_first_byte() {
        let (dir, file) = three_row_groups();
        let starts = row_group_starts(&file);
        let size = file.meta.size;
        // A cut in the middle of group 1: the group starts in the first split, and only there.
        let cut = starts[1] + 1;
        assert_eq!(
            read_split(&file, Some(0..cut), &[], None),
            (0..8).collect::<Vec<_>>()
        );
        assert_eq!(
            read_split(&file, Some(cut..size), &[], None),
            (8..12).collect::<Vec<_>>()
        );
        // A split that starts no row group reads nothing, without error.
        assert!(read_split(&file, Some(starts[0] + 1..starts[1] - 1), &[], None).is_empty());
        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn a_pushed_filter_keeps_dv_positions_inside_a_split() {
        use delta_kernel::expressions::{column_expr, Expression, Predicate};
        let (dir, file) = three_row_groups();
        let starts = row_group_starts(&file);
        let deleted = [1u64, 5, 10];
        // `v >= 4` rules out group 0, which this split holds: nothing is left to read, and the DV
        // entry for row 1 is not an error.
        let pred: PredicateRef =
            Arc::new(Predicate::ge(column_expr!("v"), Expression::literal(4i32)));
        assert!(read_split(&file, Some(0..starts[1]), &deleted, Some(pred.clone())).is_empty());
        // The split of group 1 reads from file position 4, so row 5 is still the deleted one.
        assert_eq!(
            read_split(&file, Some(starts[1]..starts[2]), &deleted, Some(pred)),
            [4, 6, 7]
        );
        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn a_split_covering_the_file_or_with_no_length_reads_the_whole_file() {
        let (dir, mut file) = three_row_groups();
        let size = file.meta.size as i64;
        for (start, length) in [(0, size), (0, size + 100), (0, 0), (0, -1), (-1, 10)] {
            file.set_split(start, length);
            assert!(file.range.is_none(), "({start}, {length})");
        }
        file.set_split(10, 20);
        assert_eq!(file.range, Some(10..30));
        std::fs::remove_dir_all(dir).ok();
    }

    // ---- locations ---------------------------------------------------------------------------

    /// The object-store key a URL addresses, as `object_store` decodes it.
    fn key(url: &Url) -> String {
        object_store::path::Path::from_url_path(url.path())
            .unwrap()
            .to_string()
    }

    #[test]
    fn a_percent_in_a_path_is_part_of_the_key() {
        // Spark wrote the partition value `pct%` as the directory `p=pct%25`; the split carries
        // that name, unescaped once. It must not be decoded a second time.
        for (path, expected) in [
            ("s3://bkt/t/p=pct%25/f.parquet", "t/p=pct%25/f.parquet"),
            ("s3a://bkt/pct%41dir/f.parquet", "pct%41dir/f.parquet"),
            (
                "gs://bkt/t/ts=2026-01-01 00%3A00%3A00/f.parquet",
                "t/ts=2026-01-01 00%3A00%3A00/f.parquet",
            ),
            ("s3://bkt/t/p=a#b?c[d]/f.parquet", "t/p=a#b?c[d]/f.parquet"),
            ("s3://bkt/t/p=é +{*^}/f.parquet", "t/p=é +{*^}/f.parquet"),
            (
                "abfss://c@acct.dfs.core.windows.net/t/p=x%3D/f",
                "t/p=x%3D/f",
            ),
        ] {
            let url = parse_location(path).unwrap();
            assert_eq!(key(&url), expected, "{path}");
        }
    }

    #[test]
    fn the_authority_is_not_encoded() {
        let url = parse_location("abfss://container@acct.dfs.core.windows.net/t/f").unwrap();
        assert_eq!(url.username(), "container");
        assert_eq!(url.host_str(), Some("acct.dfs.core.windows.net"));
        let url = parse_location("s3://bkt").unwrap();
        assert_eq!(url.host_str(), Some("bkt"));
    }

    #[test]
    fn local_paths_keep_their_percent_signs() {
        for path in [
            "/tmp/a%20b/f",
            "/tmp/pct%41dir/f",
            "file:///tmp/a%25b/f",
            "file:/tmp/x%41/f",
        ] {
            let url = parse_location(path).unwrap();
            let expected = path
                .trim_start_matches("file://")
                .trim_start_matches("file:");
            assert_eq!(
                url.to_file_path().unwrap().to_str().unwrap(),
                expected,
                "{path}"
            );
        }
    }

    #[test]
    fn a_file_with_a_percent_escape_in_its_path_is_read() {
        let (dir, file) = three_row_groups();
        let odd = dir.join("pct%41dir");
        std::fs::create_dir_all(&odd).unwrap();
        let target = odd.join("rg.parquet");
        std::fs::copy(file.meta.location.to_file_path().unwrap(), &target).unwrap();
        let located = DataFile {
            meta: FileMeta {
                location: parse_location(target.to_str().unwrap()).unwrap(),
                last_modified: 0,
                size: file.meta.size,
            },
            range: None,
        };
        assert_eq!(
            read_v(&located, &[], None).unwrap(),
            (0..12).collect::<Vec<_>>()
        );
        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn bad_locations_are_errors() {
        for path in ["", "relative/path", "s3:/one-slash", "1x://b/k", "://b/k"] {
            assert!(parse_location(path).is_err(), "{path:?}");
        }
    }

    // ---- panics ------------------------------------------------------------------------------

    #[test]
    fn a_panic_while_reading_becomes_an_error() {
        struct Panics;
        impl Iterator for Panics {
            type Item = delta_kernel::KernelResult<Box<dyn EngineData>>;
            fn next(&mut self) -> Option<Self::Item> {
                panic!("TokioMultiThreadExecutor has crashed")
            }
        }
        let mut rows = live_rows(vec![], vec![], true);
        rows.batches = Box::new(Panics);
        let err = rows.next().unwrap().unwrap_err().to_string();
        assert!(
            err.contains("panicked") && err.contains("has crashed"),
            "{err}"
        );
        assert!(rows.next().is_none(), "the stream ends after the error");
    }

    /// A file of `groups` row groups of 4 rows each, and its metadata.
    fn many_row_groups(groups: i32) -> (std::path::PathBuf, FileMeta) {
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let dir = std::env::temp_dir().join(format!("delta-cpp-ra-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("ra.parquet");
        let col = Int32Array::from((0..groups * 4).collect::<Vec<_>>());
        let batch = RecordBatch::try_from_iter([("v", Arc::new(col) as _)]).unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(4))
            .build();
        let mut w = ArrowWriter::try_new(
            std::fs::File::create(&path).unwrap(),
            batch.schema(),
            Some(props),
        )
        .unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        let meta = FileMeta {
            location: Url::from_file_path(&path).unwrap(),
            last_modified: 0,
            size: std::fs::metadata(&path).unwrap().len(),
        };
        (dir, meta)
    }

    /// A store that records when every read started and ended and which bytes it asked for.
    #[derive(Debug)]
    struct RecordingStore<S> {
        inner: S,
        gets: std::sync::Mutex<Vec<(std::time::Instant, std::time::Instant, Range<u64>)>>,
    }

    impl<S: object_store::ObjectStore> std::fmt::Display for RecordingStore<S> {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "RecordingStore({})", self.inner)
        }
    }

    #[async_trait::async_trait]
    impl<S: object_store::ObjectStore> object_store::ObjectStore for RecordingStore<S> {
        async fn put_opts(
            &self,
            location: &object_store::path::Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &object_store::path::Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        async fn get_opts(
            &self,
            location: &object_store::path::Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            let asked = match &options.range {
                Some(object_store::GetRange::Bounded(r)) => r.clone(),
                _ => 0..u64::MAX,
            };
            let start = std::time::Instant::now();
            let got = self.inner.get_opts(location, options).await;
            self.gets
                .lock()
                .unwrap()
                .push((start, std::time::Instant::now(), asked));
            got
        }
        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<
                'static,
                object_store::Result<object_store::path::Path>,
            >,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
        {
            self.inner.delete_stream(locations)
        }
        fn list(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// What a read did: the values, the byte ranges asked of the store, and how many of its
    /// requests were in flight while the consumer was busy with a batch.
    struct Run {
        values: Vec<i32>,
        elapsed: std::time::Duration,
        asked: Vec<Range<u64>>,
        overlapped: usize,
    }

    /// Reads every row of `meta` from a store that takes `latency` per request, spending
    /// `consume` on each batch like a slow consumer.
    fn run_read(
        meta: &FileMeta,
        latency: std::time::Duration,
        consume: std::time::Duration,
        range: Option<Range<u64>>,
        predicate: Option<PredicateRef>,
        ahead: delta_kernel_default_engine::parquet::ReadAhead,
    ) -> Run {
        use delta_kernel_default_engine::DefaultEngineBuilder;
        use delta_kernel_default_engine::executor::tokio::TokioMultiThreadExecutor;
        use object_store::throttle::{ThrottleConfig, ThrottledStore};
        // An in-memory copy: the throttle wrapper cannot wrap the local file system.
        let memory = object_store::memory::InMemory::new();
        let location = object_store::path::Path::from_url_path(meta.location.path()).unwrap();
        let bytes = std::fs::read(meta.location.to_file_path().unwrap()).unwrap();
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(object_store::ObjectStoreExt::put(
                &memory,
                &location,
                bytes.into(),
            ))
            .unwrap();
        let store = Arc::new(RecordingStore {
            inner: ThrottledStore::new(
                memory,
                ThrottleConfig {
                    wait_get_per_call: latency,
                    ..Default::default()
                },
            ),
            gets: Default::default(),
        });
        let engine = DefaultEngineBuilder::new(store.clone())
            .with_task_executor(Arc::new(
                TokioMultiThreadExecutor::new_owned_runtime(Some(2), None).unwrap(),
            ))
            .build();
        let schema = parse_schema(
            r#"{"type":"struct","fields":[{"name":"v","type":"integer","nullable":true,"metadata":{}}]}"#,
        )
        .unwrap();
        let start = std::time::Instant::now();
        let batches = engine
            .default_parquet_handler()
            .read_parquet_file_range(meta, schema, predicate, range, ahead)
            .unwrap();
        let mut values = Vec::new();
        let mut busy = Vec::new();
        for batch in batches {
            let batch = batch.unwrap();
            let batch = ArrowEngineData::try_from_engine_data(batch).unwrap();
            let col = batch.record_batch().column(0);
            values.extend(col.as_any().downcast_ref::<Int32Array>().unwrap().values());
            let from = std::time::Instant::now();
            std::thread::sleep(consume);
            busy.push((from, std::time::Instant::now()));
        }
        let elapsed = start.elapsed();
        let gets = store.gets.lock().unwrap().clone();
        let overlapped = gets
            .iter()
            .filter(|(s, e, _)| busy.iter().any(|(from, to)| s < to && e > from))
            .count();
        Run {
            values,
            elapsed,
            asked: gets.into_iter().map(|(_, _, r)| r).collect(),
            overlapped,
        }
    }

    #[test]
    fn reading_ahead_returns_the_same_rows_and_overlaps_the_fetches() {
        use delta_kernel_default_engine::parquet::ReadAhead;
        let (dir, meta) = many_row_groups(8);
        let wait = std::time::Duration::from_millis(60);
        let run = |ahead| run_read(&meta, wait, wait, None, None, ahead);
        let off = run(ReadAhead::default());
        let rg_only = run(ReadAhead {
            next_row_group: true,
            batches: 0,
        });
        let both = run(ReadAhead {
            next_row_group: true,
            batches: 4,
        });
        eprintln!(
            "on demand {:?}, row group ahead {:?}, both {:?}",
            off.elapsed, rg_only.elapsed, both.elapsed
        );
        let expected: Vec<i32> = (0..32).collect();
        assert_eq!(off.values, expected);
        assert_eq!(rg_only.values, expected);
        assert_eq!(both.values, expected);
        // Not wall-clock ratios, which a loaded machine can bend: whether a fetch was in flight
        // while the consumer was busy with a batch. On demand, a fetch starts only when the
        // consumer asks for the next batch, so none are.
        assert_eq!(off.overlapped, 0, "on demand fetched while consuming");
        assert!(rg_only.overlapped >= 3, "{}", rg_only.overlapped);
        assert!(both.overlapped >= 3, "{}", both.overlapped);
        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn reading_ahead_stays_inside_the_split() {
        use delta_kernel_default_engine::parquet::ReadAhead;
        let (dir, meta) = many_row_groups(8);
        let none = std::time::Duration::ZERO;
        let ahead = ReadAhead {
            next_row_group: true,
            batches: 4,
        };
        let half = meta.size / 2;
        let first = run_read(&meta, none, none, Some(0..half), None, ahead).values;
        let second = run_read(&meta, none, none, Some(half..meta.size), None, ahead).values;
        let mut all = first.clone();
        all.extend(&second);
        assert_eq!(all, (0..32).collect::<Vec<i32>>(), "{first:?} {second:?}");
        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn reading_ahead_does_not_fetch_row_groups_the_predicate_skips() {
        use delta_kernel::expressions::{column_expr, Expression, Predicate};
        use delta_kernel_default_engine::parquet::ReadAhead;
        use parquet::file::reader::{FileReader, SerializedFileReader};
        let (dir, meta) = many_row_groups(8);
        // Four values per group, so `v = 0, 8, 16, 24` keeps groups 0, 2, 4 and 6.
        let wanted = |v: i32| Predicate::eq(column_expr!("v"), Expression::literal(v));
        let pred: PredicateRef = Arc::new(Predicate::or_from([0, 8, 16, 24].map(wanted)));
        let file = std::fs::File::open(meta.location.to_file_path().unwrap()).unwrap();
        let groups: Vec<Range<u64>> = SerializedFileReader::new(file)
            .unwrap()
            .metadata()
            .row_groups()
            .iter()
            .map(|g| {
                let (start, len) = g.column(0).byte_range();
                start..start + len
            })
            .collect();
        let none = std::time::Duration::ZERO;
        let ahead = ReadAhead {
            next_row_group: true,
            batches: 0,
        };
        let run = run_read(&meta, none, none, None, Some(pred), ahead);
        // The read keeps whole groups: 0..4, 8..12, 16..20, 24..28.
        let kept: Vec<i32> = [0, 2, 4, 6].iter().flat_map(|g| g * 4..g * 4 + 4).collect();
        assert_eq!(run.values, kept);
        // No request touches a group the predicate rules out, whether asked for by the stream or
        // by a prefetch.
        for skipped in [1usize, 3, 5, 7] {
            let g = &groups[skipped];
            let touched: Vec<_> = run
                .asked
                .iter()
                .filter(|r| r.start < g.end && r.end > g.start)
                .collect();
            assert!(
                touched.is_empty(),
                "group {skipped} {g:?} fetched: {touched:?}"
            );
        }
        std::fs::remove_dir_all(dir).ok();
    }

    /// A file with a non-null column with a field id, a list, a struct and a map.
    fn nested_file() -> (std::path::PathBuf, DataFile) {
        use arrow_array::builder::{Int32Builder, ListBuilder, MapBuilder, StringBuilder};
        use arrow_array::{ArrayRef, StructArray};
        use arrow_schema::{DataType, Field};
        use parquet::arrow::ArrowWriter;
        let dir = std::env::temp_dir().join(format!("delta-cpp-nested-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("nested.parquet");
        let id = Int32Array::from(vec![10, 11, 12, 13]);
        let mut list = ListBuilder::new(Int32Builder::new());
        let mut map = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
        for i in 0..4 {
            list.values().append_value(i);
            list.values().append_null();
            list.append(true);
            map.keys().append_value(format!("k{i}"));
            map.values().append_value(i);
            map.append(true).unwrap();
        }
        let list = list.finish();
        let map = map.finish();
        let s = StructArray::from(vec![
            (
                Arc::new(Field::new("a", DataType::Int32, true)),
                Arc::new(Int32Array::from(vec![Some(1), None, Some(3), None])) as ArrayRef,
            ),
            (
                Arc::new(Field::new("b", DataType::Utf8, true)),
                Arc::new(arrow_array::StringArray::from(vec!["w", "x", "y", "z"])) as ArrayRef,
            ),
        ]);
        let id_field = Field::new("id", DataType::Int32, false)
            .with_metadata([("PARQUET:field_id".to_string(), "1".to_string())]);
        let schema = Arc::new(ArrowSchema::new(vec![
            id_field,
            Field::new("l", list.data_type().clone(), true),
            Field::new("s", s.data_type().clone(), true),
            Field::new("m", map.data_type().clone(), true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(id), Arc::new(list), Arc::new(s), Arc::new(map)],
        )
        .unwrap();
        let mut w =
            ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), schema, None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        let size = std::fs::metadata(&path).unwrap().len();
        let meta = FileMeta {
            location: Url::from_file_path(&path).unwrap(),
            last_modified: 0,
            size,
        };
        (dir, DataFile { meta, range: None })
    }

    #[test]
    fn batches_have_the_declared_schema_for_nested_nullable_and_field_id_columns() {
        let (dir, file) = nested_file();
        let engine = store::engine_for(&file.meta.location, &BTreeMap::new()).unwrap();
        let schema = parse_schema(
            r#"{"type":"struct","fields":[
              {"name":"id","type":"integer","nullable":false,"metadata":{"parquet.field.id":1}},
              {"name":"l","type":{"type":"array","elementType":"integer","containsNull":true},
               "nullable":true,"metadata":{}},
              {"name":"s","type":{"type":"struct","fields":[
                 {"name":"a","type":"integer","nullable":true,"metadata":{}},
                 {"name":"b","type":"string","nullable":true,"metadata":{}}]},
               "nullable":true,"metadata":{}},
              {"name":"m","type":{"type":"map","keyType":"string","valueType":"integer",
               "valueContainsNull":true},"nullable":true,"metadata":{}}]}"#,
        )
        .unwrap();
        for deleted in [None, Some(&[1u64][..])] {
            let reader = open_with(&engine, &file, schema.clone(), deleted, None).unwrap();
            let declared = reader.schema();
            let mut rows = 0;
            for b in reader {
                let b = b.unwrap();
                assert_eq!(b.schema(), declared, "deleted={deleted:?}");
                rows += b.num_rows();
            }
            assert_eq!(rows, if deleted.is_some() { 3 } else { 4 });
        }
        std::fs::remove_dir_all(dir).ok();
    }
}
