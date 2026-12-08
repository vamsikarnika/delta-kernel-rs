use arrow_array::ffi_stream::{ArrowArrayStreamReader, FFI_ArrowArrayStream};
use arrow_array::{Array, Int32Array, Int64Array, RecordBatch};
use delta_kernel::actions::deletion_vector::DeletionVectorDescriptor;
use serde_json::{json, Value};

use crate::ffi::FfiDeltaScanContext;
use crate::{delta_free_arrow_stream, new_delta_file_reader};

const VALUE_INT: &str = r#"{"type":"struct","fields":[{"name":"value","type":"integer","nullable":true,"metadata":{}}]}"#;
const DATA_FILE: &str = "part-00000-fae5310a-a37d-4e51-827b-c3d5516560ca-c000.snappy.parquet";

fn table_dir() -> std::path::PathBuf {
    std::fs::canonicalize(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../kernel/tests/data/table-with-dv-small"
    ))
    .unwrap()
}

fn root_url() -> url::Url {
    url::Url::from_directory_path(table_dir()).unwrap()
}

/// The descriptor exactly as it sits in the log (storageType `u`). The table holds the values
/// 0..=9 and the DV deletes 0 and 9.
fn logged_descriptor() -> Value {
    let log =
        std::fs::read_to_string(table_dir().join("_delta_log/00000000000000000001.json")).unwrap();
    log.lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .find_map(|v| v.get("add").and_then(|a| a.get("deletionVector")).cloned())
        .expect("fixture has a DV")
}

fn ctx(root: &str, dv: &str) -> FfiDeltaScanContext {
    FfiDeltaScanContext {
        table_root: root.to_string(),
        file_path: table_dir().join(DATA_FILE).to_string_lossy().into_owned(),
        file_size: 635,
        dv_descriptor_json: dv.to_string(),
        physical_schema_json: VALUE_INT.to_string(),
        props_keys: vec![],
        props_values: vec![],
        substrait_filter_bytes: vec![],
    }
}

/// Goes through the same calls and Arrow C stream hand-off that Velox makes.
fn read_batches(ctx: FfiDeltaScanContext) -> Result<Vec<RecordBatch>, String> {
    let reader = new_delta_file_reader(ctx)?;
    let ptr = reader.read()?;
    let stream = unsafe { ArrowArrayStreamReader::from_raw(ptr as *mut FFI_ArrowArrayStream) }
        .map_err(|e| e.to_string());
    let out = stream.and_then(|s| s.collect::<Result<Vec<_>, _>>().map_err(|e| e.to_string()));
    unsafe { delta_free_arrow_stream(ptr) };
    out
}

fn read_values(ctx: FfiDeltaScanContext) -> Result<Vec<i32>, String> {
    let mut out = vec![];
    for batch in read_batches(ctx)? {
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        out.extend(col.values().iter().copied());
    }
    Ok(out)
}

const LIVE: [i32; 8] = [1, 2, 3, 4, 5, 6, 7, 8];

#[test]
fn no_dv_reads_every_row() {
    assert_eq!(
        read_values(ctx("", "")).unwrap(),
        (0..10).collect::<Vec<_>>()
    );
}

#[test]
fn table_relative_dv_drops_deleted_rows() {
    let dv = logged_descriptor().to_string();
    assert_eq!(read_values(ctx(root_url().as_str(), &dv)).unwrap(), LIVE);
}

#[test]
fn table_root_without_trailing_slash_is_accepted() {
    let dv = logged_descriptor().to_string();
    let root = root_url().as_str().trim_end_matches('/').to_string();
    assert_eq!(read_values(ctx(&root, &dv)).unwrap(), LIVE);
}

#[test]
fn table_relative_dv_without_root_is_an_error_not_a_guess() {
    let dv = logged_descriptor().to_string();
    let err = read_values(ctx("", &dv)).unwrap_err();
    assert!(err.contains("no table root"), "{err}");
}

#[test]
fn extra_descriptor_fields_are_tolerated() {
    let mut dv = logged_descriptor();
    dv["maxRowIndex"] = json!(9);
    assert_eq!(
        read_values(ctx(root_url().as_str(), &dv.to_string())).unwrap(),
        LIVE
    );
}

#[test]
fn absolute_path_dv_needs_no_table_root() {
    let mut dv = logged_descriptor();
    let desc: DeletionVectorDescriptor = serde_json::from_value(dv.clone()).unwrap();
    let abs = desc.absolute_path(&root_url()).unwrap().expect("on disk");
    dv["storageType"] = json!("p");
    dv["pathOrInlineDv"] = json!(abs.to_string());
    assert_eq!(read_values(ctx("", &dv.to_string())).unwrap(), LIVE);
}

#[test]
fn bare_path_dv_is_rejected() {
    let mut dv = logged_descriptor();
    let desc: DeletionVectorDescriptor = serde_json::from_value(dv.clone()).unwrap();
    let abs = desc.absolute_path(&root_url()).unwrap().expect("on disk");
    dv["storageType"] = json!("p");
    dv["pathOrInlineDv"] = json!(abs.path());
    assert!(read_values(ctx("", &dv.to_string())).is_err());
}

#[test]
fn inline_dv_needs_no_table_root() {
    let u = logged_descriptor();
    let desc: DeletionVectorDescriptor = serde_json::from_value(u.clone()).unwrap();
    let abs = desc.absolute_path(&root_url()).unwrap().expect("on disk");
    let file = std::fs::read(abs.to_file_path().unwrap()).unwrap();
    let offset = u["offset"].as_u64().unwrap_or(1) as usize;
    let size = u["sizeInBytes"].as_u64().unwrap() as usize;
    // Skip the 4-byte big-endian length that precedes each DV in the file.
    let payload = &file[offset + 4..offset + 4 + size];
    let inline = json!({
        "storageType": "i",
        "pathOrInlineDv": z85_encode(payload),
        "sizeInBytes": size,
        "cardinality": u["cardinality"],
    });
    assert_eq!(read_values(ctx("", &inline.to_string())).unwrap(), LIVE);
}

#[test]
fn cardinality_mismatch_is_an_error() {
    let mut dv = logged_descriptor();
    dv["cardinality"] = json!(3);
    let err = read_values(ctx(root_url().as_str(), &dv.to_string())).unwrap_err();
    assert!(err.contains("descriptor says 3"), "{err}");
}

#[test]
fn malformed_descriptor_is_an_error() {
    assert!(read_values(ctx(root_url().as_str(), "{not json")).is_err());
}

#[test]
fn unsupported_locations_are_rejected() {
    for location in [
        "relative/path.parquet",
        "ftp://host/key.parquet",
        "https://s3.us-west-2.amazonaws.com/bucket/key.parquet",
    ] {
        let mut c = ctx("", "");
        c.file_path = location.into();
        assert!(new_delta_file_reader(c).is_err(), "{location}");
    }
}

#[test]
fn cloud_locations_are_accepted_without_touching_the_network() {
    // With a known size and no DV, building the reader does no I/O; only `read` would.
    for location in [
        "s3://bucket/t/key.parquet",
        "s3a://bucket/t/key.parquet",
        "gs://bucket/t/key.parquet",
        "abfss://container@account.dfs.core.windows.net/t/key.parquet",
    ] {
        let mut c = ctx("", "");
        c.file_path = location.into();
        assert!(new_delta_file_reader(c).is_ok(), "{location}");
    }
}

#[test]
fn mismatched_props_are_an_error() {
    let mut c = ctx("", "");
    c.props_keys = vec!["aws_region".into()];
    assert!(new_delta_file_reader(c).err().unwrap().contains("mismatch"));
}

#[test]
fn physical_schema_is_required() {
    let mut c = ctx("", "");
    c.physical_schema_json = String::new();
    assert!(new_delta_file_reader(c).err().unwrap().contains("required"));
    let mut c = ctx("", "");
    c.physical_schema_json = "{nope".into();
    assert!(new_delta_file_reader(c).is_err());
}

#[test]
fn kernel_widens_integer_to_long() {
    let dv = logged_descriptor().to_string();
    let mut c = ctx(root_url().as_str(), &dv);
    c.physical_schema_json = VALUE_INT.replace("integer", "long");
    let batches = read_batches(c).unwrap();
    let col = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(
        col.values().iter().copied().collect::<Vec<_>>(),
        [1, 2, 3, 4, 5, 6, 7, 8]
    );
}

#[test]
fn column_absent_from_the_file() {
    // What the kernel does with a column the file does not have (e.g. added by schema evolution).
    let dv = logged_descriptor().to_string();
    let mut c = ctx(root_url().as_str(), &dv);
    c.physical_schema_json = r#"{"type":"struct","fields":[
        {"name":"value","type":"integer","nullable":true,"metadata":{}},
        {"name":"added","type":"string","nullable":true,"metadata":{}}]}"#
        .into();
    let batches = read_batches(c).unwrap();
    let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(rows, 8);
    let added = batches[0].column(1);
    assert_eq!(
        added.null_count(),
        added.len(),
        "absent nullable column should read as null"
    );
}

#[test]
fn batch_schema_matches_stream_schema() {
    let dv = logged_descriptor().to_string();
    let batches = read_batches(ctx(root_url().as_str(), &dv)).unwrap();
    assert_eq!(batches[0].schema().field(0).name(), "value");
    assert_eq!(
        batches[0].schema().field(0).data_type(),
        &arrow_schema::DataType::Int32
    );
}

const Z85: &[u8; 85] =
    b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#";

/// Z85 as Delta's Base85Codec does it: input is zero-padded to a multiple of 4 bytes.
fn z85_encode(bytes: &[u8]) -> String {
    let mut padded = bytes.to_vec();
    #[allow(clippy::manual_is_multiple_of)] // `is_multiple_of` needs a newer MSRV than 1.88
    while padded.len() % 4 != 0 {
        padded.push(0);
    }
    let mut out = String::new();
    for chunk in padded.chunks(4) {
        let mut v = u32::from_be_bytes(chunk.try_into().unwrap()) as u64;
        let mut c = [0u8; 5];
        for i in (0..5).rev() {
            c[i] = Z85[(v % 85) as usize];
            v /= 85;
        }
        out.push_str(std::str::from_utf8(&c).unwrap());
    }
    out
}

#[test]
fn pushed_filter_and_dv_work_together_through_the_bridge() {
    use crate::filter::tests::{bytes, call, col, i32_};
    let dv = logged_descriptor().to_string();
    // The table holds 0..=9 and the DV deletes 0 and 9. `value > 5` keeps the one row group, so
    // the reader still returns the DV-filtered rows; Velox applies `value > 5` itself.
    let mut c = ctx(root_url().as_str(), &dv);
    c.substrait_filter_bytes = bytes(&["value"], call("gt", vec![col(0), i32_(5)]));
    let reader = new_delta_file_reader(c).unwrap();
    assert_eq!(reader.pushed_conjuncts(), 1);
    drop(reader);
    let mut c = ctx(root_url().as_str(), &dv);
    c.substrait_filter_bytes = bytes(&["value"], call("gt", vec![col(0), i32_(5)]));
    assert_eq!(read_values(c).unwrap(), LIVE);

    // A filter that proves no row group can match returns nothing (value is never > 100).
    let mut c = ctx(root_url().as_str(), &dv);
    c.substrait_filter_bytes = bytes(&["value"], call("gt", vec![col(0), i32_(100)]));
    assert!(read_values(c).unwrap().is_empty());

    // No filter, and an unsupported one, push nothing.
    assert_eq!(
        new_delta_file_reader(ctx("", ""))
            .unwrap()
            .pushed_conjuncts(),
        0
    );
    let mut c = ctx("", "");
    c.substrait_filter_bytes = vec![1, 2, 3];
    // Bytes that do not decode are a hint that could not be used, not a failed read.
    assert_eq!(new_delta_file_reader(c).unwrap().pushed_conjuncts(), 0);
}

// ---- Projection ------------------------------------------------------------------------------

mod projection {
    use super::*;
    use arrow_array::{ArrayRef, StringArray, StructArray};
    use arrow_schema::{DataType as ADataType, Field};
    use std::sync::Arc;

    /// Six rows: a int, b struct<x int, y string>, c long.
    fn write_file(tag: &str) -> String {
        use parquet::arrow::ArrowWriter;
        let dir = std::env::temp_dir().join(format!("delta-cpp-proj-{}-{tag}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("p.parquet");
        let a: ArrayRef = Arc::new(Int32Array::from(vec![0, 1, 2, 3, 4, 5]));
        let x: ArrayRef = Arc::new(Int32Array::from(vec![10, 11, 12, 13, 14, 15]));
        let y: ArrayRef = Arc::new(StringArray::from(vec!["p", "q", "r", "s", "t", "u"]));
        let b: ArrayRef = Arc::new(StructArray::from(vec![
            (Arc::new(Field::new("x", ADataType::Int32, true)), x),
            (Arc::new(Field::new("y", ADataType::Utf8, true)), y),
        ]));
        let c: ArrayRef = Arc::new(Int64Array::from(vec![100, 101, 102, 103, 104, 105]));
        let batch = RecordBatch::try_from_iter([("a", a), ("b", b), ("c", c)]).unwrap();
        let mut w =
            ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), batch.schema(), None)
                .unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        path.to_string_lossy().into_owned()
    }

    fn ctx_for(path: &str, schema: &str, dv: &str) -> FfiDeltaScanContext {
        FfiDeltaScanContext {
            table_root: String::new(),
            file_path: path.to_string(),
            file_size: 0,
            dv_descriptor_json: dv.to_string(),
            physical_schema_json: schema.to_string(),
            props_keys: vec![],
            props_values: vec![],
            substrait_filter_bytes: vec![],
        }
    }

    fn fields(f: &[&str]) -> String {
        format!(r#"{{"type":"struct","fields":[{}]}}"#, f.join(","))
    }
    const A: &str = r#"{"name":"a","type":"integer","nullable":true,"metadata":{}}"#;
    const C: &str = r#"{"name":"c","type":"long","nullable":true,"metadata":{}}"#;
    fn b(inner: &[&str]) -> String {
        format!(
            r#"{{"name":"b","type":{{"type":"struct","fields":[{}]}},"nullable":true,"metadata":{{}}}}"#,
            inner.join(",")
        )
    }
    const Y: &str = r#"{"name":"y","type":"string","nullable":true,"metadata":{}}"#;

    fn rows(batches: &[RecordBatch]) -> usize {
        batches.iter().map(|b| b.num_rows()).sum()
    }

    #[test]
    fn only_the_requested_columns_come_back_in_the_requested_order() {
        let path = write_file("order");
        let out = read_batches(ctx_for(&path, &fields(&[C, A]), "")).unwrap();
        let names: Vec<_> = out[0]
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        assert_eq!(names, ["c", "a"]);
        assert_eq!(rows(&out), 6);
    }

    #[test]
    fn a_nested_struct_can_be_pruned_to_some_of_its_fields() {
        let path = write_file("nested");
        let out = read_batches(ctx_for(&path, &fields(&[&b(&[Y])]), "")).unwrap();
        let s = out[0]
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert_eq!(s.num_columns(), 1);
        assert_eq!(s.fields()[0].name(), "y");
        let y = s.column(0).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(y.value(5), "u");
    }

    #[test]
    fn no_columns_still_counts_rows() {
        // `select count(*)` asks for no columns at all.
        let path = write_file("empty");
        let out = read_batches(ctx_for(&path, &fields(&[]), "")).unwrap();
        assert_eq!(rows(&out), 6);
        assert!(out.iter().all(|b| b.num_columns() == 0));
    }

    #[test]
    fn no_columns_with_a_dv_counts_only_live_rows() {
        // The DV fixture has 10 rows and deletes 2 of them.
        let dv = logged_descriptor().to_string();
        let mut c = ctx(root_url().as_str(), &dv);
        c.physical_schema_json = fields(&[]);
        let out = read_batches(c).unwrap();
        assert_eq!(rows(&out), 8);
        assert!(out.iter().all(|b| b.num_columns() == 0));
        // And without a DV.
        let mut c = ctx("", "");
        c.physical_schema_json = fields(&[]);
        assert_eq!(rows(&read_batches(c).unwrap()), 10);
    }

    #[test]
    fn no_columns_with_a_pushed_filter_that_skips_everything() {
        use crate::filter::tests::{bytes, call, col, i32_};
        let path = write_file("empty-filter");
        let mut c = ctx_for(&path, &fields(&[]), "");
        // `a` is not projected, so the filter's column is not in the read schema: nothing is pushed
        // and every row is still counted.
        c.substrait_filter_bytes = bytes(&["a"], call("gt", vec![col(0), i32_(100)]));
        assert_eq!(rows(&read_batches(c).unwrap()), 6);
    }
}
