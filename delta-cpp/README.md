# delta-cpp

A cxx bridge that reads one Delta data file, with its deletion vector applied, as an Arrow C
stream. `libdelta` is the Rust half of Quanton's native Delta reader; Velox calls it per split.

A split is a data file, the DV descriptor JSON Spark hands the scan, the table root (for
table-relative DVs), and the physical schema to read as Delta schema JSON.

## Storage

`file_path` and `table_root` are absolute local paths or URLs: `file://`, `s3://`, `s3a://`,
`gs://`, `abfs://`, `abfss://`, `az://`. There is one object store, and one kernel engine, per
bucket (or container) and set of options; all engines share one multi-thread I/O runtime
(`DELTA_CPP_WORKER_THREADS`, default 4 or the core count if smaller).

**Credentials come from the node.** Stores are built with `from_env()`, so with no options the
node's own identity is used: EC2 instance profile, EKS web identity (IRSA) or ECS task role for
S3; application-default credentials or the metadata server for GCS; managed identity or workload
identity for Azure. Nothing needs passing for that.

Two things are not auto-detected: the **S3 region** (`AWS_REGION`, or `aws_region` in the split
options; it defaults to `us-east-1`) and, for a non-AWS endpoint, `aws_endpoint` (+
`aws_allow_http`).

Anything else goes in the split's `props_keys` / `props_values`, in `object_store`'s config-key
syntax (`aws_*`, `google_*`, `azure_*`). Unrecognised keys are ignored. Options may hold secrets
and are never logged. Short-lived credentials vended by a catalog are not handled yet; they need a
refreshable credential provider and are a separate piece of work.

## Tests

`cargo test -p delta-cpp` runs the unit tests against local files and in-memory stores.
`tests/run-cloud-tests.sh` starts S3, GCS and Azure emulators in Docker and reads a DV table,
including DVs packed into one file and a DV in a different bucket, through each of them.

## Filter pushdown

`FfiDeltaScanContext.substrait_filter_bytes` takes a serialized Substrait `ExtendedExpression`
(filter, base schema, function table). The reader lowers what it supports to a kernel `Predicate`,
and the kernel uses it to skip Parquet row groups from footer statistics. It is a hint only: rows
inside a kept row group are not filtered, so the caller must still apply the real filter.
Bytes that do not decode as a Substrait `ExtendedExpression` (for example a newer Substrait than
this build reads) are not an error either: the file is read without pushdown, and the first time
that happens in a process a line is written to stderr.

- Supported: `=`, `!=`, `<`, `<=`, `>`, `>=`, `is null`, `is not null`, `and`, `or`, `not`, `IN`,
  over top-level boolean, integral, string and date columns with literals of the same kind.
- Unsupported (left out, never an error): functions, casts, nested fields, floating point,
  decimals, timestamps, null literals, columns that are not in `physical_schema_json`.
- A top-level `AND` is split and each conjunct is kept or dropped on its own. Under `OR` / `NOT`
  one unsupported part drops the whole `OR` / `NOT`, because dropping it would lose rows.
- Column names must be the physical names in `physical_schema_json`. Gluten rewrites a Delta
  scan's filters to physical names under column mapping.
- Invalid protobuf bytes are an error; `DeltaFileReader::pushed_conjuncts()` reports how many
  conjuncts were used, for diagnostics.

## Projection and partition columns

`physical_schema_json` is the projection: the kernel reads exactly those columns, in that order,
and a struct column may list only some of its fields (nested pruning). The output stream has that
schema. An empty schema (`count(*)`) is allowed and returns zero-column batches that still carry
the row count.

Partition columns are not in the data files, so they must NOT be listed in
`physical_schema_json`: the kernel fills a column it cannot find in the file with nulls (right for
schema evolution, silently wrong for a partition column). The caller supplies partition values
itself, as it does for hudi-rs, and fills in any column that is absent from the output.
