//! Pure-Rust fuzz target entrypoints shared by `cargo-fuzz` and stable corpus replay.

pub mod backend_http_ktls;
pub mod gateway_s3_azure;
pub mod journal_record;
pub mod transport_codec;
pub mod worker_catalog_page_access;

pub use backend_http_ktls::fuzz as fuzz_backend_http_ktls;
pub use gateway_s3_azure::fuzz as fuzz_gateway_s3_azure;
pub use journal_record::fuzz as fuzz_journal_record;
pub use transport_codec::fuzz as fuzz_transport_codec;
pub use worker_catalog_page_access::fuzz as fuzz_worker_catalog_page_access;

/// Signature of a single pure-Rust fuzz target entrypoint.
pub type FuzzFn = fn(&[u8]);

/// Registry of all L1 fuzz targets for deterministic corpus and regression replay.
pub const TARGETS: &[(&str, FuzzFn)] = &[
    ("transport_codec", fuzz_transport_codec),
    ("journal_record", fuzz_journal_record),
    (
        "worker_catalog_page_access",
        fuzz_worker_catalog_page_access,
    ),
    ("gateway_s3_azure", fuzz_gateway_s3_azure),
    ("backend_http_ktls", fuzz_backend_http_ktls),
];
