//! cxx bridge that reads one Delta data file, deletion vector applied, as an Arrow C stream.

use std::collections::BTreeMap;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;

mod filter;
mod reader;
pub mod store;
mod util;

// The cxx::bridge expansion uses fully-qualified paths that trip `unused_qualifications`.
#[allow(unused_qualifications)]
#[cxx::bridge]
pub mod ffi {
    /// One split: a data file plus the DV descriptor Spark gave the scan.
    struct FfiDeltaScanContext {
        /// Table directory as a URL (`file:///...`). Needed only for table-relative (`u`) DVs; "" if
        /// unknown. Never guessed from the data file path.
        table_root: String,
        /// Data file: an absolute local path, or a URL (`file://`, `s3://`, `s3a://`, `gs://`,
        /// `abfs://`, `abfss://`, `az://`). Read with the node's own cloud identity unless
        /// `props_*` say otherwise.
        ///
        /// The path part is RAW, not URL-encoded: a space is a space and `%` is a literal `%`.
        /// It is encoded here, once, so that the store asks for exactly that key. Gluten sends the
        /// name Spark gave the split with the partition-directory escapes undone
        /// (`unescapePathName(file.filePath.toString)` in `VeloxIteratorApi.constructSplitInfo`),
        /// which is the key the writer used. A caller that holds an encoded URL must decode it
        /// first, or `a%20b` is read as the key `a%2520b`. (`table_root` is the opposite: a URL.)
        file_path: String,
        /// File size in bytes; <= 0 if unknown (one extra `head` request).
        file_size: i64,
        /// Deletion vector descriptor as JSON (the decoded `row_index_filter_id_encoded`); ""
        /// means the file has no DV.
        dv_descriptor_json: String,
        /// Physical schema to read, as Delta schema JSON (the shape of a table's `schemaString`),
        /// using physical column names and carrying field-id metadata where the table has it.
        /// Required. The kernel matches file columns by field id, then name, and widens types.
        physical_schema_json: String,
        /// Object-store options as parallel key/value lists, in `object_store`'s config-key syntax
        /// (e.g. `aws_region`, `aws_endpoint`, `aws_allow_http`, `azure_storage_account_name`).
        /// Applied on top of the environment and the node's identity; keys the store does not
        /// recognise are ignored. They may hold credentials and are never logged. Splits with the
        /// same bucket and options share one connection pool, so keep them stable across splits.
        props_keys: Vec<String>,
        props_values: Vec<String>,
        /// Filter to use for skipping row groups: a serialized Substrait `ExtendedExpression`
        /// (filter, base schema and function table), with column names as in
        /// `physical_schema_json`. Empty means none. It is only a hint: unsupported parts are
        /// ignored, rows inside a kept row group are not filtered, and the caller must still apply
        /// the real filter.
        substrait_filter_bytes: Vec<u8>,
    }

    unsafe extern "C++" {
        include!("arrow/c/abi.h");
        type ArrowArrayStream;
    }

    extern "Rust" {
        type DeltaFileReader;

        /// Validates the context and resolves the DV. Fails on a bad descriptor, a DV whose count
        /// disagrees with its descriptor, or an unsupported file location.
        fn new_delta_file_reader(ctx: FfiDeltaScanContext) -> Result<Box<DeltaFileReader>>;

        /// Opens the file and returns a stream of its live rows. The caller owns the pointer and
        /// must pass it to `delta_free_arrow_stream` exactly once.
        fn read(self: &DeltaFileReader) -> Result<*mut ArrowArrayStream>;

        /// Restricts the read to the byte range `[start, start + length)` of the file, the split
        /// Spark gave the scan: only the row groups that start inside it are read, so the splits
        /// of one file together read each row exactly once. Call it before `read`. Without it, or
        /// with `length <= 0` or a range covering the whole file, the whole file is read.
        fn set_byte_range(self: &mut DeltaFileReader, start: i64, length: i64);

        /// How many conjuncts of the pushed filter the reader can use, 0 if none. For diagnostics.
        fn pushed_conjuncts(self: &DeltaFileReader) -> u32;

        /// Frees a stream returned by `read`. Null is a no-op.
        unsafe fn delta_free_arrow_stream(ptr: *mut ArrowArrayStream);
    }
}

/// A validated split: the engine for its store, location, resolved deleted rows and schema.
pub struct DeltaFileReader {
    engine: Arc<store::SharedEngine>,
    file: reader::DataFile,
    schema: delta_kernel::schema::SchemaRef,
    deleted: Option<Vec<u64>>,
    pushed: Option<filter::Pushed>,
}

pub fn new_delta_file_reader(
    ctx: ffi::FfiDeltaScanContext,
) -> Result<Box<DeltaFileReader>, String> {
    guarded("new_delta_file_reader", || new_reader(ctx))
}

fn new_reader(ctx: ffi::FfiDeltaScanContext) -> Result<Box<DeltaFileReader>, String> {
    guard_no_runtime("new_delta_file_reader")?;
    if ctx.props_keys.len() != ctx.props_values.len() {
        return Err("props_keys / props_values length mismatch".to_string());
    }
    let options: BTreeMap<String, String> = ctx
        .props_keys
        .iter()
        .cloned()
        .zip(ctx.props_values.iter().cloned())
        .collect();
    let location = reader::parse_location(&ctx.file_path)?;
    let engine = store::engine_for(&location, &options)?;
    let file = reader::resolve_file(location, ctx.file_size, &engine)?;
    let schema = reader::parse_schema(&ctx.physical_schema_json)?;
    let deleted =
        reader::resolve_deleted_rows(&ctx.dv_descriptor_json, &ctx.table_root, &options, &engine)?;
    // The filter is a hint: Velox applies the real one. Bytes that do not decode (a Substrait
    // version this build does not read, say) must not fail the read, so they push nothing. Only
    // that error is handled here: `lower` has no other, and a new kind would have to be decided.
    let pushed = match filter::lower(&ctx.substrait_filter_bytes, &schema) {
        Ok(pushed) => pushed,
        Err(filter::DecodeError(e)) => {
            static WARNED: std::sync::Once = std::sync::Once::new();
            WARNED.call_once(|| {
                eprintln!(
                    "delta-cpp: reading without filter pushdown, the filter was not usable: {e}"
                )
            });
            None
        }
    };
    Ok(Box::new(DeltaFileReader {
        engine,
        file,
        schema,
        deleted,
        pushed,
    }))
}

impl DeltaFileReader {
    pub fn pushed_conjuncts(&self) -> u32 {
        self.pushed.as_ref().map_or(0, |p| p.conjuncts)
    }

    pub fn set_byte_range(&mut self, start: i64, length: i64) {
        self.file.set_split(start, length);
    }

    pub fn read(&self) -> Result<*mut ffi::ArrowArrayStream, String> {
        guarded("read", || {
            guard_no_runtime("read")?;
            let reader = reader::open_with(
                &self.engine,
                &self.file,
                self.schema.clone(),
                self.deleted.as_deref(),
                self.pushed.as_ref().map(|p| p.predicate.clone()),
            )?;
            Ok(util::create_raw_pointer_for_record_batch_reader(reader))
        })
    }
}

/// # Safety
/// `ptr` must come from `read` and be freed exactly once, or be null.
pub unsafe fn delta_free_arrow_stream(ptr: *mut ffi::ArrowArrayStream) {
    // A panic must not cross the FFI boundary; there is no caller to report to, so drop it.
    let _ = catch_unwind(AssertUnwindSafe(|| unsafe { util::free_arrow_stream(ptr) }));
}

/// Runs `f`, turning a panic into an error. A panic that reached the C++ caller would abort the
/// process; the kernel's executor panics in the calling thread when one of its I/O workers dies
/// (for example on a request the object store could not build).
fn guarded<T>(what: &str, f: impl FnOnce() -> Result<T, String>) -> Result<T, String> {
    catch_unwind(AssertUnwindSafe(f)).unwrap_or_else(|payload| {
        Err(format!(
            "delta-cpp {what}() panicked: {}",
            util::panic_message(&*payload)
        ))
    })
}

/// `block_on` panics inside a tokio runtime; return an error instead of aborting the process.
fn guard_no_runtime(what: &str) -> Result<(), String> {
    if tokio::runtime::Handle::try_current().is_ok() {
        return Err(format!(
            "delta-cpp {what}() called from within a tokio runtime; call from a plain thread"
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod guard_tests {
    use super::*;

    #[test]
    fn a_panic_in_an_entry_point_is_an_error() {
        let err = guarded::<()>("read", || panic!("boom {}", 7)).unwrap_err();
        assert!(err.contains("read()") && err.contains("boom 7"), "{err}");
        let err = guarded::<()>("read", || panic!("static")).unwrap_err();
        assert!(err.contains("static"), "{err}");
        assert_eq!(guarded("read", || Ok(3)).unwrap(), 3);
        assert_eq!(guarded::<()>("read", || Err("e".into())).unwrap_err(), "e");
    }
}
