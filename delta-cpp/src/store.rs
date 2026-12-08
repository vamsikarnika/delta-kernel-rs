//! Object stores, and the engines built on them.
//!
//! The kernel's engine reads through one injected `ObjectStore` and looks files up by the path of
//! the URL alone: scheme, bucket and account are ignored. So there is one store, and one engine,
//! per bucket (or container), and a split is read with the engine for its own URL.
//!
//! Credentials: stores are built with each builder's `from_env()`, so the node's own identity
//! works with no options (EC2 instance profile, EKS web identity / IRSA and ECS task roles for S3;
//! application-default credentials or the metadata server for GCS; managed identity or workload
//! identity for Azure). Explicit options, in `object_store`'s config-key syntax (`aws_region`,
//! `aws_endpoint`, ...), are applied on top and take precedence.
//!
//! Two things are NOT auto-detected and usually need setting: the S3 region (`AWS_REGION` in the
//! environment, or `aws_region` as an option; it defaults to `us-east-1`) and, for a custom
//! endpoint, `aws_endpoint` (plus `aws_allow_http` for plain http).
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, OnceLock};

use delta_kernel_default_engine::executor::tokio::TokioMultiThreadExecutor;
use delta_kernel_default_engine::{DefaultEngine, DefaultEngineBuilder};
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey};
use object_store::azure::{AzureConfigKey, MicrosoftAzureBuilder};
use object_store::gcp::{GoogleCloudStorageBuilder, GoogleConfigKey};
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use object_store::{ObjectStore, ObjectStoreScheme};
use url::Url;

pub type SharedEngine = DefaultEngine<TokioMultiThreadExecutor>;

/// Environment variable that sets the number of worker threads shared by every engine.
pub const WORKER_THREADS_ENV: &str = "DELTA_CPP_WORKER_THREADS";

/// Environment variable: how many batches a read decodes ahead of the consumer (default 8, 0 = on
/// demand only).
pub const READ_AHEAD_BATCHES_ENV: &str = "DELTA_CPP_READ_AHEAD_BATCHES";

/// Environment variable: set to `0` or `false` to stop a read fetching the next row group while the
/// current one is consumed (on by default).
pub const READ_AHEAD_ROW_GROUP_ENV: &str = "DELTA_CPP_READ_AHEAD_ROW_GROUP";

/// `0`, `false`, `off` and `no` are off, `1`, `true`, `on` and `yes` are on, in any case.
fn parse_switch(value: &str) -> Option<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "0" | "false" | "off" | "no" => Some(false),
        "1" | "true" | "on" | "yes" => Some(true),
        _ => None,
    }
}

/// Reads a boolean switch from the environment. A value [`parse_switch`] does not know is reported
/// and leaves `default`.
fn env_switch(name: &str, default: bool) -> bool {
    let Ok(value) = std::env::var(name) else {
        return default;
    };
    parse_switch(&value).unwrap_or_else(|| {
        eprintln!(
            "delta-cpp: {name}={:?} is not a switch (0/1, true/false, on/off, yes/no); using {default}",
            value.trim()
        );
        default
    })
}

/// Reads a count from the environment. A value that is not a whole number is reported and leaves
/// `default`.
fn env_count(name: &str, default: usize) -> usize {
    let Ok(value) = std::env::var(name) else {
        return default;
    };
    match value.trim().parse::<usize>() {
        Ok(n) => n,
        Err(_) => {
            eprintln!(
                "delta-cpp: {name}={:?} is not a count; using {default}",
                value.trim()
            );
            default
        }
    }
}

/// How far reads work ahead of their consumer, from the environment. The effective settings are
/// printed once, on first use, so a run shows what was really in force.
pub fn read_ahead() -> delta_kernel_default_engine::parquet::ReadAhead {
    static SETTINGS: OnceLock<delta_kernel_default_engine::parquet::ReadAhead> = OnceLock::new();
    *SETTINGS.get_or_init(|| {
        let settings = delta_kernel_default_engine::parquet::ReadAhead {
            next_row_group: env_switch(READ_AHEAD_ROW_GROUP_ENV, true),
            batches: env_count(READ_AHEAD_BATCHES_ENV, 8),
        };
        eprintln!(
            "delta-cpp: read-ahead next_row_group={} batches={}",
            settings.next_row_group, settings.batches
        );
        settings
    })
}

/// One executor for every engine. Its worker threads do the I/O and the Parquet decode, so the
/// calling (Velox) threads only wait for results. Defaults to 4 workers or the number of cores,
/// whichever is smaller. The thread count is read when the first engine is built; changing the
/// environment variable afterwards has no effect.
///
/// Only a started runtime is kept. A failed start is reported to the caller that hit it and tried
/// again by the next one, so a transient failure (no threads available for a moment) does not
/// disable native reads for the life of the process.
fn executor() -> Result<Arc<TokioMultiThreadExecutor>, String> {
    static EXECUTOR: Mutex<Option<Arc<TokioMultiThreadExecutor>>> = Mutex::new(None);
    let mut slot = EXECUTOR.lock().unwrap_or_else(|p| p.into_inner());
    if let Some(executor) = slot.as_ref() {
        return Ok(executor.clone());
    }
    let workers = std::env::var(WORKER_THREADS_ENV)
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|n| *n > 0)
        .unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(4)
                .min(4)
        });
    let executor = TokioMultiThreadExecutor::new_owned_runtime(Some(workers), None)
        .map(Arc::new)
        .map_err(|e| format!("cannot start the I/O runtime: {e}"))?;
    *slot = Some(executor.clone());
    Ok(executor)
}

/// Identifies one store: its kind, its bucket / container / account, and the options it was built
/// with. Deliberately not `Debug`: the options may hold credentials.
#[derive(Clone, PartialEq, Eq, Hash)]
struct EngineKey {
    kind: &'static str,
    authority: String,
    options: BTreeMap<String, String>,
}

/// Where a URL lives, as far as picking a store goes.
fn classify(url: &Url) -> Result<(ObjectStoreScheme, &'static str, String), String> {
    // Only the schemes Spark hands us. `https://` forms are rejected on purpose: for those the
    // bucket is the first path segment, which the engine's path-only addressing cannot tell apart.
    let kind = match url.scheme() {
        "file" => "file",
        "memory" => "memory",
        "s3" | "s3a" => "s3",
        "gs" => "gcs",
        "abfs" | "abfss" | "az" | "adl" | "azure" => "azure",
        other => {
            return Err(format!(
                "unsupported storage scheme '{other}' in {}: expected file, s3, s3a, gs, abfs, \
                 abfss, az, adl or azure",
                redact(url)
            ))
        }
    };
    let (scheme, _) = ObjectStoreScheme::parse(url)
        .map_err(|e| format!("cannot use {} as a storage location: {e}", redact(url)))?;
    let authority = match kind {
        "file" | "memory" => String::new(),
        _ => {
            let host = url
                .host_str()
                .filter(|h| !h.is_empty())
                .ok_or_else(|| format!("{} has no bucket or account", redact(url)))?;
            // Azure: `abfss://container@account.dfs.core.windows.net/...`
            format!("{}@{host}", url.username())
        }
    };
    Ok((scheme, kind, authority))
}

/// A URL without anything that could be a credential, for error messages: no password, no query (a
/// SAS token or signature) and no fragment. The user name goes too, except in an Azure URL without
/// a password, where it is the container (`abfss://container@account...`), which an error needs to
/// say and which is not a secret.
pub(crate) fn redact(url: &Url) -> String {
    let mut u = url.clone();
    let keep_container =
        u.password().is_none() && matches!(u.scheme(), "abfs" | "abfss" | "az" | "adl" | "azure");
    let _ = u.set_password(None);
    if !keep_container {
        let _ = u.set_username("");
    }
    u.set_query(None);
    u.set_fragment(None);
    u.to_string()
}

/// The same for a string that may not even parse as a URL. An unparsable string is not echoed: it
/// may be a URL with a typo in it, and so still hold a secret. Only its scheme is shown.
pub(crate) fn redact_text(text: &str) -> String {
    if text.starts_with('/') {
        // A local path holds no credentials.
        return text.to_string();
    }
    if let Ok(url) = Url::parse(text) {
        return redact(&url);
    }
    match text.split_once(':') {
        Some((scheme, _))
            if !scheme.is_empty()
                && scheme.len() <= 16
                && scheme
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.')) =>
        {
            format!("{scheme}:<unparsable location>")
        }
        _ => "<unparsable location>".to_string(),
    }
}

/// Checks the options that `object_store` builds requests from, for the store of kind `kind`. A
/// bad endpoint or region does not fail when the store is built; it panics later, inside an I/O
/// worker, when the first request is made. Returns the options to use: values trimmed, and an
/// empty endpoint or region dropped (as if unset). An invalid one is an error.
///
/// Only the options this kind of store reads are checked. One options map serves every store of a
/// session, and a store ignores the keys of the others: a malformed `aws_endpoint` must not fail a
/// read of a `gs://` or local file.
fn checked_options(
    kind: &str,
    options: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>, String> {
    let mut out = BTreeMap::new();
    for (k, v) in options {
        let v = v.trim();
        let checked = match kind {
            "s3" => match k.parse::<AmazonS3ConfigKey>() {
                Ok(AmazonS3ConfigKey::Endpoint) => Some("endpoint"),
                Ok(AmazonS3ConfigKey::Region) => Some("region"),
                _ => None,
            },
            "azure" => matches!(k.parse::<AzureConfigKey>(), Ok(AzureConfigKey::Endpoint))
                .then_some("endpoint"),
            _ => None,
        };
        match checked {
            Some(_) if v.is_empty() => continue,
            Some("endpoint") => {
                let ok = Url::parse(v).is_ok_and(|u| {
                    matches!(u.scheme(), "http" | "https") && u.host_str().is_some()
                });
                if !ok {
                    return Err(format!(
                        "invalid value for object-store option '{k}': an endpoint must be an \
                         http(s) URL with a host"
                    ));
                }
            }
            Some(_) => {
                if !v.chars().all(|c| c.is_ascii_alphanumeric() || c == '-') {
                    return Err(format!(
                        "invalid value for object-store option '{k}': a region has letters, \
                         digits and '-' only"
                    ));
                }
            }
            None => {}
        }
        out.insert(k.clone(), v.to_string());
    }
    Ok(out)
}

/// Option keys that none of the S3, GCS and Azure builders know, so a typo does not go unnoticed.
fn unrecognised_keys(options: &BTreeMap<String, String>) -> Vec<&str> {
    options
        .keys()
        .map(String::as_str)
        .filter(|k| {
            k.parse::<AmazonS3ConfigKey>().is_err()
                && k.parse::<GoogleConfigKey>().is_err()
                && k.parse::<AzureConfigKey>().is_err()
        })
        .collect()
}

fn build_store(
    scheme: &ObjectStoreScheme,
    url: &Url,
    options: &BTreeMap<String, String>,
) -> Result<Arc<dyn ObjectStore>, String> {
    let err = |e: object_store::Error| format!("cannot open {}: {e}", redact(url));
    let unknown = unrecognised_keys(options);
    if !unknown.is_empty()
        && !matches!(scheme, ObjectStoreScheme::Local | ObjectStoreScheme::Memory)
    {
        // Keys only: the values may be credentials. Engines are cached, so this prints once per
        // store and option set.
        eprintln!(
            "delta-cpp: ignoring object-store options no store recognises: {}",
            unknown.join(", ")
        );
    }
    // Options a store does not recognise are ignored, so one options map can serve every store.
    Ok(match scheme {
        ObjectStoreScheme::Local => Arc::new(LocalFileSystem::new()),
        ObjectStoreScheme::Memory => Arc::new(InMemory::new()),
        ObjectStoreScheme::AmazonS3 => {
            let mut b = AmazonS3Builder::from_env().with_url(url.as_str());
            for (k, v) in options {
                if let Ok(key) = k.parse::<AmazonS3ConfigKey>() {
                    b = b.with_config(key, v);
                }
            }
            Arc::new(b.build().map_err(err)?)
        }
        ObjectStoreScheme::GoogleCloudStorage => {
            let mut b = GoogleCloudStorageBuilder::from_env().with_url(url.as_str());
            for (k, v) in options {
                if let Ok(key) = k.parse::<GoogleConfigKey>() {
                    b = b.with_config(key, v);
                }
            }
            Arc::new(b.build().map_err(err)?)
        }
        ObjectStoreScheme::MicrosoftAzure => {
            let mut b = MicrosoftAzureBuilder::from_env().with_url(url.as_str());
            for (k, v) in options {
                if let Ok(key) = k.parse::<AzureConfigKey>() {
                    b = b.with_config(key, v);
                }
            }
            Arc::new(b.build().map_err(err)?)
        }
        other => return Err(format!("unsupported store {other:?} for {}", redact(url))),
    })
}

/// The most engines kept. One engine is one connection pool for one (bucket, options), so a
/// process normally needs a handful. The bound is for options that change over time: credentials
/// passed inline and rotated make a new key each time, and without a bound each would stay.
const MAX_ENGINES: usize = 64;

#[derive(Default)]
struct Cache {
    engines: HashMap<EngineKey, (Arc<SharedEngine>, u64)>,
    /// Bumped on every use; the entry with the smallest value is the least recently used.
    clock: u64,
}

impl Cache {
    fn get(&mut self, key: &EngineKey) -> Option<Arc<SharedEngine>> {
        self.clock += 1;
        let clock = self.clock;
        self.engines.get_mut(key).map(|(engine, used)| {
            *used = clock;
            engine.clone()
        })
    }

    fn insert(&mut self, key: EngineKey, engine: Arc<SharedEngine>, max: usize) {
        while self.engines.len() >= max.max(1) {
            let oldest = self
                .engines
                .iter()
                .min_by_key(|(_, (_, used))| *used)
                .map(|(k, _)| k.clone());
            match oldest {
                // A read that holds the evicted engine keeps it alive until it finishes.
                Some(k) => self.engines.remove(&k),
                None => break,
            };
        }
        self.clock += 1;
        self.engines.insert(key, (engine, self.clock));
    }
}

fn cache() -> &'static Mutex<Cache> {
    static CACHE: OnceLock<Mutex<Cache>> = OnceLock::new();
    CACHE.get_or_init(Default::default)
}

/// The engine for the store that holds `url`, built on first use and then shared. Splits of the
/// same bucket with the same options share one engine, and so one connection pool.
///
/// At most [`MAX_ENGINES`] are kept, the least recently used going first. Credentials that rotate
/// by changing the options still cost one engine per rotation until they age out; the vended-
/// credentials work needs a refreshable credential provider so that they do not.
pub fn engine_for(
    url: &Url,
    options: &BTreeMap<String, String>,
) -> Result<Arc<SharedEngine>, String> {
    let (scheme, kind, authority) = classify(url)?;
    let options = &checked_options(kind, options)?;
    let key = EngineKey {
        kind,
        authority,
        options: options.clone(),
    };
    // Building a store does no I/O, so holding the lock across it is fine.
    let mut engines = cache().lock().unwrap_or_else(|p| p.into_inner());
    if let Some(engine) = engines.get(&key) {
        return Ok(engine);
    }
    let store = build_store(&scheme, url, options)?;
    let engine = Arc::new(
        DefaultEngineBuilder::new(store)
            .with_task_executor(executor()?)
            .build(),
    );
    engines.insert(key, engine.clone(), MAX_ENGINES);
    Ok(engine)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn opts(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    fn engine(url: &str, o: &BTreeMap<String, String>) -> Result<Arc<SharedEngine>, String> {
        engine_for(&Url::parse(url).unwrap(), o)
    }

    #[test]
    fn the_engine_cache_is_bounded_and_evicts_the_least_recently_used() {
        let mut cache = Cache::default();
        let mk = |i: usize| EngineKey {
            kind: "s3",
            authority: format!("b{i}"),
            options: BTreeMap::new(),
        };
        let engine = engine("memory:///cache-bound", &opts(&[])).unwrap();
        for i in 0..3 {
            cache.insert(mk(i), engine.clone(), 3);
        }
        assert!(cache.get(&mk(0)).is_some()); // 0 is now newer than 1
        cache.insert(mk(3), engine.clone(), 3);
        assert_eq!(cache.engines.len(), 3);
        assert!(
            cache.get(&mk(1)).is_none(),
            "the least recently used is evicted"
        );
        assert!(cache.get(&mk(0)).is_some() && cache.get(&mk(3)).is_some());
    }

    #[test]
    fn error_text_never_holds_a_credential() {
        let secret = "s3cr3t";
        for text in [
            format!("s3://user:{secret}@bucket/key"),
            format!("abfss://c@acct.dfs.core.windows.net/p?sig={secret}"),
            format!("https://host/p?X-Amz-Signature={secret}#{secret}"),
            format!("s3://user:{secret}@bucket/ke y%zz"),
            format!("s3://bu cket:{secret}@x"),
            format!("not a url {secret}"),
        ] {
            let shown = redact_text(&text);
            assert!(!shown.contains(secret), "{text} -> {shown}");
        }
        // The container of an Azure URL is not a secret; a user name next to a password is dropped
        // with it, and a user name on any other kind of URL could be a key.
        assert_eq!(
            redact_text("abfss://c1@acct.dfs.core.windows.net/p"),
            "abfss://c1@acct.dfs.core.windows.net/p"
        );
        assert_eq!(
            redact_text("abfss://c1:pw@acct.dfs.core.windows.net/p"),
            "abfss://acct.dfs.core.windows.net/p"
        );
        assert_eq!(redact_text("s3://AKIAKEY@bucket/k"), "s3://bucket/k");
        assert_eq!(redact_text("/tmp/a b/c"), "/tmp/a b/c");
        assert_eq!(redact_text("s3://bucket/a/b"), "s3://bucket/a/b");
    }

    #[test]
    fn same_bucket_and_options_share_one_engine() {
        let o = opts(&[("aws_region", "us-west-2")]);
        let a = engine("s3://shared-a/x/y", &o).unwrap();
        // s3 and s3a are the same store; the path does not matter.
        let b = engine("s3a://shared-a/other/path", &o).unwrap();
        assert!(Arc::ptr_eq(&a, &b));
    }

    #[test]
    fn different_bucket_or_options_get_different_engines() {
        let o = opts(&[]);
        let a = engine("s3://bucket-one/x", &o).unwrap();
        let b = engine("s3://bucket-two/x", &o).unwrap();
        let c = engine("s3://bucket-one/x", &opts(&[("aws_region", "eu-west-1")])).unwrap();
        assert!(!Arc::ptr_eq(&a, &b));
        assert!(!Arc::ptr_eq(&a, &c));
        // Option order does not matter.
        let d = engine("gs://order-test/x", &opts(&[("a", "1"), ("b", "2")])).unwrap();
        let e = engine("gs://order-test/x", &opts(&[("b", "2"), ("a", "1")])).unwrap();
        assert!(Arc::ptr_eq(&d, &e));
    }

    #[test]
    fn every_supported_scheme_builds_a_store_without_network_or_credentials() {
        let o = opts(&[
            ("aws_region", "us-east-1"),
            ("azure_storage_account_name", "account"),
        ]);
        for url in [
            "s3://bkt/k",
            "s3a://bkt/k",
            "gs://bkt/k",
            "abfss://container@account.dfs.core.windows.net/k",
            "abfs://container@account.dfs.core.windows.net/k",
            "az://container/k",
            "file:///tmp/x",
            "memory:///x",
        ] {
            assert!(engine(url, &o).is_ok(), "{url}");
        }
    }

    #[test]
    fn options_for_other_stores_are_ignored() {
        // An S3 option on a GCS URL, and a nonsense key, must not fail the build.
        let o = opts(&[("aws_region", "us-west-2"), ("not_a_real_option", "x")]);
        assert!(engine("gs://ignore-test/k", &o).is_ok());
        assert!(engine("s3://ignore-test/k", &o).is_ok());
    }

    #[test]
    fn unsupported_locations_are_rejected_and_redacted() {
        let o = opts(&[]);
        for url in [
            "ftp://host/file",
            "http://host/file",
            "https://s3.us-west-2.amazonaws.com/bucket/key",
            "hdfs://namenode/x",
        ] {
            let err = engine(url, &o).err().unwrap();
            assert!(err.contains("unsupported storage scheme"), "{url}: {err}");
        }
        let err = engine("s3://", &o).err().unwrap();
        assert!(!err.is_empty());
        let err = engine("ftp://user:hunter2@host/file", &o).err().unwrap();
        assert!(!err.contains("hunter2"), "{err}");
    }

    #[test]
    fn switches_are_read_in_any_case_and_unknown_values_are_not_taken_as_on_or_off() {
        for off in ["0", "false", "FALSE", "False", "off", "OFF", "no", " No "] {
            assert_eq!(parse_switch(off), Some(false), "{off}");
        }
        for on in ["1", "true", "True", "ON", "yes"] {
            assert_eq!(parse_switch(on), Some(true), "{on}");
        }
        for unknown in ["", "-1", "abc", "2", "offf"] {
            assert_eq!(parse_switch(unknown), None, "{unknown}");
        }
    }

    #[test]
    fn a_bad_aws_option_does_not_break_other_stores() {
        let bad = opts(&[("aws_endpoint", "s3.internal"), ("aws_region", "us west")]);
        // The S3 store reads those keys, so for it they are an error ...
        assert!(engine("s3://bad-opts-a/x", &bad).is_err());
        // ... and the stores that do not read them ignore them.
        assert!(engine("gs://bad-opts-b/x", &bad).is_ok());
        assert!(engine("file:///tmp/x", &bad).is_ok());
        assert!(engine("memory:///x", &bad).is_ok());
        // Azure reads its own endpoint key, not the AWS one.
        assert!(engine("abfss://c@acct.dfs.core.windows.net/x", &bad).is_ok());
        let bad_azure = opts(&[("azure_storage_endpoint", "not a url")]);
        assert!(engine("abfss://c@acct.dfs.core.windows.net/x", &bad_azure).is_err());
        assert!(engine("s3://bad-opts-c/x", &bad_azure).is_ok());
    }

    #[test]
    fn a_bad_endpoint_or_region_is_an_error_not_a_panic_later() {
        for endpoint in [
            "%%%not a url",
            "https://%%%not a url",
            "http://",
            "::::",
            "ftp://example.com",
            "example.com",
        ] {
            let o = opts(&[("aws_endpoint", endpoint)]);
            let err = engine("s3://bad-endpoint/k", &o).err().unwrap_or_default();
            assert!(err.contains("aws_endpoint"), "{endpoint:?}: {err}");
        }
        let err = engine("s3://bad-region/k", &opts(&[("aws_region", "us west")]))
            .err()
            .unwrap_or_default();
        assert!(err.contains("aws_region"), "{err}");
    }

    #[test]
    fn an_empty_endpoint_or_region_is_ignored_and_a_padded_one_is_trimmed() {
        let a = engine(
            "s3://pad-test/k",
            &opts(&[("aws_endpoint", "  "), ("aws_region", "")]),
        )
        .unwrap();
        let b = engine("s3://pad-test/k", &opts(&[])).unwrap();
        assert!(Arc::ptr_eq(&a, &b));
        let c = engine(
            "s3://pad-test2/k",
            &opts(&[("aws_endpoint", "https://s3.example.com \n")]),
        )
        .unwrap();
        let d = engine(
            "s3://pad-test2/k",
            &opts(&[("aws_endpoint", "https://s3.example.com")]),
        )
        .unwrap();
        assert!(Arc::ptr_eq(&c, &d));
    }

    #[test]
    fn a_misspelt_option_key_is_reported_and_real_ones_are_not() {
        let options: BTreeMap<String, String> = [
            ("aws_region", "us-east-1"),
            ("azure_storage_account_name", "a"),
            ("google_service_account", "g"),
            ("aws_regoin", "us-east-1"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        assert_eq!(unrecognised_keys(&options), vec!["aws_regoin"]);
    }
}
