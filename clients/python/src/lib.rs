//! Python bindings for the Talon client (#312).
//!
//! Adapts the native Rust client rather than reimplementing URI parsing, stat
//! fallback, range planning, placement, or block reads in the binding.
//!
//! # Threading
//!
//! Every blocking call releases the GIL for its duration, so a threaded data
//! loader is limited by the network rather than serialised on the interpreter.
//! The runtime is a multi-threaded Tokio runtime owned by the client, shared by
//! all calls on it.

// pyo3 0.22's #[pymethods] expansion converts every returned error through
// Into<PyErr>, which is a no-op when the error already is one. clippy flags the
// generated code; there is no source-level change that avoids it, and the lint
// is not about anything under our control.
#![allow(clippy::useless_conversion)]

use std::sync::Arc;

use pyo3::exceptions::{PyIOError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use talon_rust_client::{
    parse_uri, Client as RustClient, ClientBuilder, Error as RustError,
    ObjectStat as RustObjectStat,
};

/// Capture language context while the GIL and caller context are still active.
fn capture_trace(
    py: Python<'_>,
    explicit: Option<std::collections::HashMap<String, String>>,
) -> Option<talon_telemetry::TraceContext> {
    if !talon_telemetry::enabled() {
        return None;
    }
    let carrier = explicit.or_else(|| {
        let module = py.import_bound("opentelemetry.propagate").ok()?;
        let carrier = pyo3::types::PyDict::new_bound(py);
        module.getattr("inject").ok()?.call1((&carrier,)).ok()?;
        carrier.extract().ok()
    })?;
    talon_telemetry::TraceContext::from_w3c(
        carrier.get("traceparent")?,
        carrier.get("tracestate").map(String::as_str),
    )
}

fn credential_broker(
    options: &Option<std::collections::HashMap<String, String>>,
) -> PyResult<Option<&str>> {
    let Some(properties) = options else {
        return Ok(None);
    };
    if properties.keys().any(|key| key != "credential_broker") {
        return Err(PyValueError::new_err("unsupported request property"));
    }
    Ok(properties.get("credential_broker").map(String::as_str))
}

#[cfg(feature = "telemetry")]
static TELEMETRY: std::sync::Mutex<
    Option<(talon_telemetry::export::ExportOwner, tracing::Dispatch)>,
> = std::sync::Mutex::new(None);

/// Explicit initialization; Python host provider/subscriber is never replaced.
#[pyfunction]
fn configure_telemetry() -> PyResult<()> {
    #[cfg(feature = "telemetry")]
    {
        let mut session = TELEMETRY.lock().unwrap();
        if session.is_some() {
            return Err(PyValueError::new_err("telemetry already initialized"));
        }
        *session = Some(
            talon_telemetry::export::init_scoped("talon-python")
                .map_err(|e| PyValueError::new_err(e.to_string()))?,
        );
        Ok(())
    }
    #[cfg(not(feature = "telemetry"))]
    talon_telemetry::Config::from_env()
        .and_then(talon_telemetry::configure)
        .map_err(PyValueError::new_err)
}

/// Drain clients before shutdown. Export waiting happens without the GIL.
#[pyfunction]
fn shutdown_telemetry(py: Python<'_>) {
    #[cfg(feature = "telemetry")]
    {
        let session = TELEMETRY.lock().unwrap().take();
        if let Some((owner, _)) = session {
            py.allow_threads(move || owner.shutdown());
        }
    }
    let _ = py;
}

fn with_telemetry<T>(f: impl FnOnce() -> T) -> T {
    #[cfg(feature = "telemetry")]
    if talon_telemetry::enabled() {
        let dispatch = TELEMETRY.lock().unwrap().as_ref().map(|(_, d)| d.clone());
        if let Some(dispatch) = dispatch {
            return tracing::dispatcher::with_default(&dispatch, f);
        }
    }
    f()
}

/// Runtime construction failures are infrastructure errors.
fn io_err<E: std::fmt::Display>(e: E) -> PyErr {
    PyIOError::new_err(e.to_string())
}

// pyo3 0.22 expands a deprecated optional feature check in this macro.
#[allow(unexpected_cfgs)]
mod exception_types {
    pyo3::create_exception!(talon, UnavailableError, pyo3::exceptions::PyIOError);
    pyo3::create_exception!(talon, BatchLoadError, pyo3::exceptions::PyIOError);
}
use exception_types::{BatchLoadError, UnavailableError};

fn client_err(error: RustError) -> PyErr {
    classified_err(error.kind(), error.to_string())
}

fn classified_err(kind: talon_rust_client::ErrorKind, message: String) -> PyErr {
    use talon_rust_client::ErrorKind;
    match kind {
        ErrorKind::Unavailable => UnavailableError::new_err(message),
        ErrorKind::Timeout => pyo3::exceptions::PyTimeoutError::new_err(message),
        ErrorKind::InvalidArgument => PyValueError::new_err(message),
        _ => PyIOError::new_err(message),
    }
}

fn known_stat_from_pair(
    known_version: Option<String>,
    known_size: Option<u64>,
) -> PyResult<Option<RustObjectStat>> {
    match (known_version, known_size) {
        (Some(version), Some(size)) => Ok(Some(RustObjectStat { size, version })),
        (None, None) => Ok(None),
        _ => Err(PyValueError::new_err(
            "version and size must be supplied together",
        )),
    }
}

/// An object's size and source version.
#[pyclass(module = "talon", frozen)]
#[derive(Clone)]
pub struct ObjectStat {
    /// Total object length in bytes.
    #[pyo3(get)]
    pub size: u64,
    /// Source version (ETag) the object is currently at.
    #[pyo3(get)]
    pub version: String,
}

#[pymethods]
impl ObjectStat {
    fn __repr__(&self) -> String {
        format!("ObjectStat(size={}, version={:?})", self.size, self.version)
    }
}

/// One entry from a listing: a mount-relative path and its size.
#[pyclass(module = "talon", frozen)]
#[derive(Clone)]
pub struct ObjectEntry {
    /// Mount-relative object path.
    #[pyo3(get)]
    pub path: String,
    /// Object size in bytes.
    #[pyo3(get)]
    pub size: u64,
}

#[pymethods]
impl ObjectEntry {
    fn __repr__(&self) -> String {
        format!("ObjectEntry(path={:?}, size={})", self.path, self.size)
    }
}

/// A client for reading objects through a Talon cache cluster.
/// Each operation accepts `namespace`; omitting it selects `default` for that
/// request, independently of other operations on the same client.
#[pyclass(module = "talon")]
pub struct Client {
    runtime: Arc<tokio::runtime::Runtime>,
    client: Arc<RustClient>,
}

/// One failed or unconfirmed input file, identified by its zero-based index.
#[pyclass(module = "talon", frozen)]
pub struct LoadFailure {
    #[pyo3(get)]
    pub index: usize,
    #[pyo3(get)]
    pub uncertain: bool,
    #[pyo3(get)]
    pub error: String,
}

fn load_err(py: Python<'_>, error: talon_rust_client::LoadError) -> PyErr {
    if matches!(error, talon_rust_client::LoadError::Batch { .. }) {
        let exception = BatchLoadError::new_err(error.to_string());
        let failures = error
            .failed_files()
            .iter()
            .map(|f| {
                Py::new(
                    py,
                    LoadFailure {
                        index: f.index,
                        uncertain: f.uncertain,
                        error: f.error.clone(),
                    },
                )
            })
            .collect::<PyResult<Vec<_>>>();
        let result = failures
            .and_then(|failures| exception.value_bound(py).setattr("failed_files", failures));
        if let Err(error) = result {
            return error;
        }
        exception
    } else {
        classified_err(
            talon_rust_client::ErrorKind::from(&error),
            error.to_string(),
        )
    }
}

/// One file to prewarm, with caller-supplied source version and size.
#[pyclass(module = "talon", frozen)]
#[derive(Clone)]
pub struct LoadRequest {
    #[pyo3(get)]
    pub uri: String,
    #[pyo3(get)]
    pub version: String,
    #[pyo3(get)]
    pub size: u64,
}

#[pymethods]
impl LoadRequest {
    #[new]
    fn new(uri: String, version: String, size: u64) -> PyResult<Self> {
        parse_uri(&uri).map_err(client_err)?;
        if version.trim().is_empty() {
            return Err(PyValueError::new_err("load requires a non-empty version"));
        }
        Ok(Self { uri, version, size })
    }
}

/// Successful file prewarm. Cache entries remain subject to eviction.
#[pyclass(module = "talon", frozen)]
pub struct LoadResult {
    #[pyo3(get)]
    pub size: u64,
    #[pyo3(get)]
    pub blocks: u64,
}

impl Client {
    #[allow(clippy::too_many_arguments)]
    fn run_loads(
        &self,
        py: Python<'_>,
        requests: Vec<LoadRequest>,
        batch: bool,
        trace_context: Option<std::collections::HashMap<String, String>>,
        namespace: Option<String>,
        request_options: Option<std::collections::HashMap<String, String>>,
    ) -> PyResult<Vec<LoadResult>> {
        let parent = capture_trace(py, trace_context);
        let broker = credential_broker(&request_options)?;
        let options = talon_rust_client::RequestOptions::default()
            .with_namespace(namespace.as_deref().unwrap_or("default"))
            .with_credential_broker(broker);
        let requests = requests
            .into_iter()
            .map(|r| {
                Ok(talon_rust_client::LoadRequest {
                    object: parse_uri(&r.uri).map_err(client_err)?,
                    version: talon_rust_client::Version::new(r.version),
                    size: r.size,
                })
            })
            .collect::<PyResult<Vec<_>>>()?;
        let client = Arc::clone(&self.client);
        let runtime = Arc::clone(&self.runtime);
        let results = py
            .allow_threads(move || {
                with_telemetry(|| {
                    runtime.block_on(async move {
                        let operation = talon_telemetry::Operation::new(
                            "talon.python.load",
                            "internal",
                            parent
                                .as_ref()
                                .map(talon_telemetry::TraceParent::Explicit)
                                .unwrap_or(talon_telemetry::TraceParent::Root),
                        );
                        let result = operation
                            .scope(async {
                                if batch {
                                    client.batch_load(&requests, &options).await
                                } else {
                                    let r = &requests[0];
                                    client
                                        .load(&r.object, &r.version, r.size, &options)
                                        .await
                                        .map(|r| vec![r])
                                }
                            })
                            .await;
                        operation.outcome(if result.is_ok() { "success" } else { "error" });
                        result
                    })
                })
            })
            .map_err(|error| load_err(py, error))?;
        Ok(results
            .into_iter()
            .map(|r| LoadResult {
                size: r.size,
                blocks: r.blocks,
            })
            .collect())
    }
}

#[pymethods]
impl Client {
    /// Prewarm a file without HEAD. Wait for every assigned block to complete.
    #[pyo3(signature = (uri, *, version, size, trace_context = None, namespace = None, request_options = None))]
    #[allow(clippy::too_many_arguments)]
    fn load(
        &self,
        py: Python<'_>,
        uri: String,
        version: String,
        size: u64,
        trace_context: Option<std::collections::HashMap<String, String>>,
        namespace: Option<String>,
        request_options: Option<std::collections::HashMap<String, String>>,
    ) -> PyResult<LoadResult> {
        let request = LoadRequest::new(uri, version, size)?;
        Ok(self
            .run_loads(
                py,
                vec![request],
                false,
                trace_context,
                namespace,
                request_options,
            )?
            .remove(0))
    }

    /// Prewarm files through protocol batches. Results follow input order.
    /// BatchLoadError.failed_files identifies failed/unconfirmed input indices.
    #[pyo3(signature = (requests, *, trace_context = None, namespace = None, request_options = None))]
    fn batch_load(
        &self,
        py: Python<'_>,
        requests: Vec<LoadRequest>,
        trace_context: Option<std::collections::HashMap<String, String>>,
        namespace: Option<String>,
        request_options: Option<std::collections::HashMap<String, String>>,
    ) -> PyResult<Vec<LoadResult>> {
        self.run_loads(
            py,
            requests,
            true,
            trace_context,
            namespace,
            request_options,
        )
    }

    /// Connect to a coordinator.
    ///
    /// `block_size` must match the workers' configured block size; placement is
    /// computed per block, so a mismatch addresses the wrong blocks. It
    /// defaults to the worker default of 256 MiB.
    /// `max_idle_per_addr` is the positive idle connection limit per peer in
    /// both coordinator and worker pools; it does not limit active connections.
    /// TALON_ZONE and TALON_ZONE_AFFINITY override Coordinator discovery.
    /// Affinity requires a usable local owner for reads and loads.
    #[new]
    #[pyo3(signature = (coordinator, *, block_size = 256 << 20, max_idle_per_addr = 8))]
    fn new(coordinator: &str, block_size: u32, max_idle_per_addr: usize) -> PyResult<Self> {
        let client = ClientBuilder::default()
            .with_coordinator(coordinator)
            .with_block_size(block_size)
            .with_max_idle_per_addr(max_idle_per_addr)
            .build()
            .map_err(|error| PyValueError::new_err(error.to_string()))?;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .map_err(io_err)?;
        Ok(Self {
            runtime: Arc::new(runtime),
            client: Arc::new(client),
        })
    }

    /// Read `length` bytes from `uri` starting at `offset`.
    ///
    /// Returns `bytes`. A read at or past end-of-file returns an empty buffer,
    /// and a read overlapping the end is truncated to what exists — POSIX short
    /// read semantics, so callers must check the returned length rather than
    /// assuming they got what they asked for.
    ///
    /// Ranges spanning block boundaries are split and fetched per block, each
    /// benefiting independently from the placement cache.
    ///
    /// `version` and `size` must be supplied together or both omitted. A supplied
    /// pair skips `stat` and pins the read to that exact source generation.
    /// Supplying only one raises `ValueError`, since metadata from different
    /// generations cannot safely be combined.
    #[pyo3(signature = (uri, *, offset = 0, length = None, version = None, size = None, trace_context = None, namespace = None, request_options = None))]
    #[allow(clippy::too_many_arguments)]
    fn read<'py>(
        &self,
        py: Python<'py>,
        uri: &str,
        offset: u64,
        length: Option<u64>,
        version: Option<&str>,
        size: Option<u64>,
        trace_context: Option<std::collections::HashMap<String, String>>,
        namespace: Option<String>,
        request_options: Option<std::collections::HashMap<String, String>>,
    ) -> PyResult<Bound<'py, PyBytes>> {
        let trace_context = capture_trace(py, trace_context);
        let broker = credential_broker(&request_options)?;
        let options = talon_rust_client::RequestOptions::default()
            .with_namespace(namespace.as_deref().unwrap_or("default"))
            .with_credential_broker(broker);
        let object = parse_uri(uri).map_err(|error| PyValueError::new_err(error.to_string()))?;
        let known_stat = known_stat_from_pair(version.map(str::to_owned), size)?;
        let runtime = Arc::clone(&self.runtime);
        let client = Arc::clone(&self.client);

        // Release the GIL: this is network I/O, and holding it would serialise
        // every reader thread in the process on one request.
        let bytes = py.allow_threads(move || {
            with_telemetry(|| {
                runtime.block_on(async move {
                    let operation = talon_telemetry::Operation::new(
                        "talon.python.read",
                        "internal",
                        trace_context
                            .as_ref()
                            .map(talon_telemetry::TraceParent::Explicit)
                            .unwrap_or(talon_telemetry::TraceParent::Root),
                    );
                    let result = operation
                        .scope(async {
                            client
                                .read(&object, offset, length, known_stat.as_ref(), &options)
                                .await
                        })
                        .await;
                    operation.outcome(if result.is_ok() { "success" } else { "error" });
                    result
                })
            })
        });
        let bytes = bytes.map_err(client_err)?;
        Ok(PyBytes::new_bound(py, &bytes))
    }

    /// Return an object's size and version.
    #[pyo3(signature = (uri, *, trace_context = None, namespace = None, request_options = None))]
    fn stat(
        &self,
        py: Python<'_>,
        uri: &str,
        trace_context: Option<std::collections::HashMap<String, String>>,
        namespace: Option<String>,
        request_options: Option<std::collections::HashMap<String, String>>,
    ) -> PyResult<ObjectStat> {
        let trace_context = capture_trace(py, trace_context);
        let broker = credential_broker(&request_options)?;
        let object = parse_uri(uri).map_err(|error| PyValueError::new_err(error.to_string()))?;
        let runtime = Arc::clone(&self.runtime);
        let client = Arc::clone(&self.client);
        let stat = py.allow_threads(move || {
            with_telemetry(|| {
                runtime.block_on(async move {
                    let options = talon_rust_client::RequestOptions::default()
                        .with_namespace(namespace.as_deref().unwrap_or("default"))
                        .with_credential_broker(broker)
                        .with_parent(
                            trace_context
                                .as_ref()
                                .map(talon_telemetry::TraceParent::Explicit)
                                .unwrap_or(talon_telemetry::TraceParent::Root),
                        );
                    client.stat(&object, &options).await
                })
            })
        });
        let stat = stat.map_err(client_err)?;
        Ok(ObjectStat {
            size: stat.size,
            version: stat.version,
        })
    }

    /// List objects under a mount-relative prefix, e.g. `az/container/dir`.
    ///
    /// The prefix names a backend and bucket (`az/container`), optionally
    /// followed by a key prefix. Returned paths are in the same namespace, so
    /// they can be passed straight to [`read`](Self::read) after converting to
    /// a URI.
    ///
    /// The control protocol carries one bounded response. If a prefix exceeds
    /// the server's object, page, or payload limit, the call fails explicitly
    /// instead of returning an incomplete list; use a narrower prefix.
    #[pyo3(signature = (prefix, *, namespace = None, request_options = None))]
    fn list(
        &self,
        py: Python<'_>,
        prefix: &str,
        namespace: Option<String>,
        request_options: Option<std::collections::HashMap<String, String>>,
    ) -> PyResult<Vec<ObjectEntry>> {
        let runtime = Arc::clone(&self.runtime);
        let client = Arc::clone(&self.client);
        let prefix = prefix.to_string();
        let broker = credential_broker(&request_options)?;
        let entries = py.allow_threads(move || {
            runtime.block_on(async move {
                let options = talon_rust_client::RequestOptions::default()
                    .with_namespace(namespace.as_deref().unwrap_or("default"))
                    .with_credential_broker(broker);
                client.list(&prefix, &options).await
            })
        });
        let entries = entries.map_err(client_err)?;
        Ok(entries
            .into_iter()
            .map(|e| ObjectEntry {
                path: e.path,
                size: e.size,
            })
            .collect())
    }

    /// The coordinator address this client is connected to.
    #[getter]
    fn coordinator(&self) -> &str {
        self.client.coordinator_addr()
    }

    fn __repr__(&self) -> String {
        format!(
            "Client(coordinator={:?}, block_size={})",
            self.client.coordinator_addr(),
            self.client.block_size()
        )
    }

    /// Support `with talon.Client(...) as client:`.
    fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    #[pyo3(signature = (_exc_type = None, _exc_value = None, _traceback = None))]
    fn __exit__(
        &self,
        _exc_type: Option<&Bound<'_, PyAny>>,
        _exc_value: Option<&Bound<'_, PyAny>>,
        _traceback: Option<&Bound<'_, PyAny>>,
    ) -> bool {
        // Connections are pooled and closed when the client drops; nothing to
        // do here, but the context-manager protocol is what Python users expect.
        false
    }
}

#[pymodule]
fn talon(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(configure_telemetry, m)?)?;
    m.add_function(wrap_pyfunction!(shutdown_telemetry, m)?)?;
    m.add(
        "UnavailableError",
        m.py().get_type_bound::<UnavailableError>(),
    )?;
    m.add_class::<Client>()?;
    m.add_class::<ObjectStat>()?;
    m.add_class::<ObjectEntry>()?;
    m.add_class::<LoadRequest>()?;
    m.add_class::<LoadResult>()?;
    m.add_class::<LoadFailure>()?;
    m.add("BatchLoadError", m.py().get_type_bound::<BatchLoadError>())?;
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    m.add("UNCHECKED_VERSION", talon_rust_client::UNCHECKED_VERSION)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn load_python_api_over_real_tcp() {
        pyo3::prepare_freethreaded_python();
        Python::with_gil(|py| {
            let module = PyModule::new_bound(py, "talon").unwrap();
            talon(&module).unwrap();
            py.import_bound("sys")
                .unwrap()
                .getattr("modules")
                .unwrap()
                .set_item("talon", module)
                .unwrap();
            let tests = PyModule::from_code_bound(
                py,
                include_str!("../tests/test_load.py"),
                "test_load.py",
                "test_load",
            )
            .unwrap();
            assert!(tests
                .getattr("run_tests")
                .unwrap()
                .call0()
                .unwrap()
                .extract::<bool>()
                .unwrap());
        });
    }

    #[test]
    fn constructor_accepts_pool_limit_keyword_and_rejects_zero() {
        pyo3::prepare_freethreaded_python();
        Python::with_gil(|py| {
            let client_type = py.get_type_bound::<Client>();
            client_type.call1(("127.0.0.1:7000",)).unwrap();
            let kwargs = pyo3::types::PyDict::new_bound(py);
            for limit in [1, 32] {
                kwargs.set_item("max_idle_per_addr", limit).unwrap();
                client_type
                    .call(("127.0.0.1:7000",), Some(&kwargs))
                    .unwrap();
            }
            kwargs.set_item("max_idle_per_addr", 0).unwrap();
            let error = client_type
                .call(("127.0.0.1:7000",), Some(&kwargs))
                .unwrap_err();
            assert!(error.is_instance_of::<PyValueError>(py));
        });
    }

    #[test]
    fn broker_properties_are_independent_of_trace_options() {
        pyo3::prepare_freethreaded_python();
        Python::with_gil(|py| {
            let client = py.get_type_bound::<Client>().call1(("unused",)).unwrap();
            let properties = pyo3::types::PyDict::new_bound(py);
            properties
                .set_item("credential_broker", "PRIVATE_FIXTURE_MARKER")
                .unwrap();
            let kwargs = pyo3::types::PyDict::new_bound(py);
            kwargs.set_item("request_options", &properties).unwrap();
            kwargs.set_item("namespace", "team-a").unwrap();
            for (method, argument) in [
                ("read", "s3://bucket/key"),
                ("stat", "s3://bucket/key"),
                ("list", "s3/bucket"),
            ] {
                let error = client
                    .call_method(method, (argument,), Some(&kwargs))
                    .unwrap_err();
                assert!(error.is_instance_of::<PyValueError>(py), "{error}");
                assert!(!error.to_string().contains("PRIVATE_FIXTURE_MARKER"));
            }
            let requests = pyo3::types::PyList::empty_bound(py);
            let error = client
                .call_method("batch_load", (requests,), Some(&kwargs))
                .unwrap_err();
            assert!(error.is_instance_of::<PyValueError>(py), "{error}");
            properties
                .set_item(
                    "credential_broker",
                    r#"{"url":"http://localhost/broker","request":{"csp":"aws","region":"us-west-2","bucket":"bucket","roleArn":"fixture"},"origin":{"endpoint":"storage.example","region":"us-west-2"}}"#,
                )
                .unwrap();
            kwargs.set_item("length", 0).unwrap();
            let bytes = client
                .call_method("read", ("s3://bucket/key",), Some(&kwargs))
                .unwrap();
            assert!(bytes.extract::<Vec<u8>>().unwrap().is_empty());
        });
    }

    #[test]
    fn version_and_size_must_describe_one_generation() {
        assert!(known_stat_from_pair(Some("v1".into()), None).is_err());
        assert!(known_stat_from_pair(None, Some(4096)).is_err());

        let complete = known_stat_from_pair(Some("v1".into()), Some(4096))
            .unwrap()
            .unwrap();
        assert_eq!(complete.version, "v1");
        assert_eq!(complete.size, 4096);
        assert!(known_stat_from_pair(None, None).unwrap().is_none());
    }

    #[test]
    fn invalid_read_argument_raises_value_error() {
        pyo3::prepare_freethreaded_python();
        let client = Client::new("unused", 1, 8).unwrap();
        let oversized = (isize::MAX as u64).saturating_add(1);

        Python::with_gil(|py| {
            let error = match client.read(
                py,
                "s3://bucket/key",
                0,
                Some(oversized),
                Some("version"),
                Some(oversized),
                None,
                None,
                None,
            ) {
                Ok(_) => panic!("oversized read must fail"),
                Err(error) => error,
            };

            assert!(error.is_instance_of::<PyValueError>(py));
        });
    }

    #[test]
    fn coordinator_failure_raises_io_error() {
        pyo3::prepare_freethreaded_python();
        let client = Client::new("127.0.0.1:0", 1, 8).unwrap();

        Python::with_gil(|py| {
            let error = match client.stat(py, "s3://bucket/key", None, None, None) {
                Ok(_) => panic!("stat without a coordinator must fail"),
                Err(error) => error,
            };

            assert!(error.is_instance_of::<PyIOError>(py));
        });
    }
    #[test]
    fn unavailable_and_timeout_have_distinct_python_types() {
        pyo3::prepare_freethreaded_python();
        Python::with_gil(|py| {
            let unavailable = client_err(RustError::Coordinator(
                talon_rust_client::CoordinatorError::Io(
                    std::io::ErrorKind::ConnectionRefused.into(),
                ),
            ));
            assert!(unavailable.is_instance_of::<UnavailableError>(py));
            let timeout = client_err(RustError::Coordinator(
                talon_rust_client::CoordinatorError::Io(std::io::ErrorKind::TimedOut.into()),
            ));
            assert!(timeout.is_instance_of::<pyo3::exceptions::PyTimeoutError>(py));
        });
    }
}
