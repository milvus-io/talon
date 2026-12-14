//! Pure-Rust fuzz target entrypoints shared by `cargo-fuzz` and stable corpus replay.

pub mod backend_http_ktls;
pub mod gateway_s3_azure;
pub mod index_access_meta_packed;
pub mod journal_record;
pub mod paged_store_lifecycle;
pub mod small_store_stateful;
pub mod transport_codec;
pub mod worker_catalog_page_access;

pub use backend_http_ktls::fuzz as fuzz_backend_http_ktls;
pub use gateway_s3_azure::fuzz as fuzz_gateway_s3_azure;
pub use index_access_meta_packed::fuzz as fuzz_index_access_meta_packed;
pub use journal_record::fuzz as fuzz_journal_record;
pub use paged_store_lifecycle::fuzz as fuzz_paged_store_lifecycle;
pub use small_store_stateful::fuzz as fuzz_small_store_stateful;
pub use transport_codec::fuzz as fuzz_transport_codec;
pub use worker_catalog_page_access::fuzz as fuzz_worker_catalog_page_access;

/// Signature of a single pure-Rust fuzz target entrypoint.
pub type FuzzFn = fn(&[u8]);

/// Registry of all L1 and L2 fuzz targets for deterministic corpus and regression replay.
pub const TARGETS: &[(&str, FuzzFn)] = &[
    ("transport_codec", fuzz_transport_codec),
    ("journal_record", fuzz_journal_record),
    (
        "worker_catalog_page_access",
        fuzz_worker_catalog_page_access,
    ),
    ("gateway_s3_azure", fuzz_gateway_s3_azure),
    ("backend_http_ktls", fuzz_backend_http_ktls),
    ("paged_store_lifecycle", fuzz_paged_store_lifecycle),
    ("small_store_stateful", fuzz_small_store_stateful),
    ("index_access_meta_packed", fuzz_index_access_meta_packed),
];

/// Decode up to `limit` arbitrary operations from `u`, stopping on exhaustion or decode error.
pub(crate) fn decode_bounded_ops<'a, T: arbitrary::Arbitrary<'a>>(
    u: &mut arbitrary::Unstructured<'a>,
    limit: usize,
) -> Vec<T> {
    let mut ops = Vec::with_capacity(limit);
    while !u.is_empty() && ops.len() < limit {
        match T::arbitrary(u) {
            Ok(op) => ops.push(op),
            Err(_) => break,
        }
    }
    ops
}
