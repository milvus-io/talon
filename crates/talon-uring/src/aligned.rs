//! Stable download allocations with separate logical and direct-write views.
use crate::direct::DirectIoAlignment;
use bytes::Bytes;
use monoio::buf::{IoBuf, IoBufMut};
use std::{
    io,
    num::NonZeroUsize,
    ops::Range,
    sync::{Arc, Mutex},
};
use xxhash_rust::xxh3::Xxh3;

/// An immutable payload. Only `bytes` contributes to logical length; `backing`
/// retains the original initialized allocation, including its zero-filled tail.
#[derive(Clone)]
pub struct Payload {
    bytes: Bytes,
    backing: Option<(Bytes, usize)>,
    checksums: Option<Arc<PageDigests>>,
}
impl From<Bytes> for Payload {
    fn from(bytes: Bytes) -> Self {
        Self {
            bytes,
            backing: None,
            checksums: None,
        }
    }
}
impl std::ops::Deref for Payload {
    type Target = Bytes;
    fn deref(&self) -> &Bytes {
        &self.bytes
    }
}
impl Payload {
    /// Return the logical view, retaining its allocation without copying.
    pub fn into_bytes(self) -> Bytes {
        self.bytes
    }

    /// Slice logical bytes while retaining the original padded owner.
    pub fn slice(&self, range: Range<usize>) -> Self {
        Self {
            bytes: Bytes::slice(&self.bytes, range),
            backing: self.backing.clone(),
            checksums: self.checksums.clone(),
        }
    }

    /// Get the streaming checksum only for this exact page view and object offset.
    pub fn page_checksum(&self, object_offset: u64) -> Option<u64> {
        let checksums = self.checksums.as_ref()?;
        let (backing, _) = self.backing.as_ref()?;
        let offset = usize::try_from(object_offset.checked_sub(checksums.object_offset)?).ok()?;
        let page_size = checksums.page_size.get();
        let page = offset / page_size;
        let checksum = *checksums.digests.get(page)?;
        let len = if page + 1 == checksums.digests.len() {
            checksums.last_len
        } else {
            page_size
        };
        let start = (self.bytes.as_ptr() as usize).checked_sub(backing.as_ptr() as usize)?;
        (offset % page_size == 0
            && start.checked_sub(checksums.body_start) == Some(offset)
            && self.len() == len)
            .then_some(checksum)
    }

    /// Return a safe direct-write view, without moving or modifying payload.
    /// Interior slices cannot use other payload bytes as padding. External
    /// admissions and unaligned page starts retain the buffered path.
    pub(crate) fn direct_bytes(&self, alignment: DirectIoAlignment) -> Option<Bytes> {
        if self.bytes.is_empty() || self.bytes.as_ptr() as usize % alignment.memory() != 0 {
            return None;
        }
        let size = alignment.round_len(self.bytes.len()).ok()?;
        if size == self.bytes.len() {
            return Some(self.bytes.clone());
        }
        let (backing, body_len) = self.backing.as_ref()?;
        let start = (self.bytes.as_ptr() as usize).checked_sub(backing.as_ptr() as usize)?;
        // Only the final logical tail has initialized padding after it.
        if start.checked_add(self.bytes.len())? != *body_len {
            return None;
        }
        let end = start.checked_add(size)?;
        (end <= backing.len()).then(|| backing.slice(start..end))
    }
}

struct PageDigests {
    object_offset: u64,
    body_start: usize,
    page_size: NonZeroUsize,
    digests: Vec<u64>,
    last_len: usize,
}

/// Hashes the requested page run as its payload arrives in wire order.
/// Owned by one HTTP body attempt. A failed attempt drops all partial state.
pub struct PageChecksums {
    pages: PageDigests,
    skip: usize,
    remaining: usize,
    in_page: usize,
    hash: Xxh3,
}

impl PageChecksums {
    /// Consume only completed payload bytes, before the next I/O submission.
    pub fn update(&mut self, bytes: &[u8]) {
        let skip = self.skip.min(bytes.len());
        self.skip -= skip;
        let bytes = &bytes[skip..];
        let mut bytes = &bytes[..self.remaining.min(bytes.len())];
        let page_size = self.pages.page_size.get();
        while !bytes.is_empty() {
            let take = (page_size - self.in_page).min(bytes.len());
            self.hash.update(&bytes[..take]);
            self.in_page += take;
            self.remaining -= take;
            bytes = &bytes[take..];
            if self.in_page == page_size || self.remaining == 0 {
                self.pages.digests.push(self.hash.digest());
                self.pages.last_len = self.in_page;
                self.hash.reset();
                self.in_page = 0;
            }
        }
    }

    fn finish(self) -> Option<Arc<PageDigests>> {
        (self.remaining == 0).then(|| Arc::new(self.pages))
    }
}

#[derive(Clone, Copy)]
struct PagedRange {
    offset: u64,
    len: usize,
    page_size: NonZeroUsize,
}

/// Pass the cache's startup-probed geometry through existing Bytes-based
/// backend APIs. Each fetch has its own capture, including across retries.
/// The HTTP client explicitly carries this context across its ring task hop.
/// No process-wide pointer registry or payload copy is involved.
#[derive(Clone)]
pub struct Download {
    alignment: DirectIoAlignment,
    paged: Option<PagedRange>,
    received: Arc<Mutex<Option<Payload>>>,
}
tokio::task_local! { static DOWNLOAD: Download; }
impl Download {
    /// Snapshot the fetch context before moving work to another ring task.
    pub fn current() -> Option<Self> {
        DOWNLOAD.try_with(Clone::clone).ok()
    }
    /// Geometry selected by the destination cache store.
    pub fn alignment(&self) -> DirectIoAlignment {
        self.alignment
    }

    /// Release the previous response before receiving a retry's allocation.
    pub fn reset(&self) {
        self.received.lock().unwrap().take();
    }

    /// Retain the completed receive allocation and return its logical bytes.
    pub fn finish(&self, buffer: AlignedBuf, len: usize) -> Bytes {
        self.finish_body(buffer, len, None)
    }

    /// Publish the receive allocation and any completed page checksums together.
    pub fn finish_body(
        &self,
        buffer: AlignedBuf,
        len: usize,
        checksums: Option<Box<PageChecksums>>,
    ) -> Bytes {
        let mut payload = buffer.freeze(len);
        payload.checksums = checksums.and_then(|checksums| checksums.finish());
        let bytes = payload.bytes.clone();
        *self.received.lock().unwrap() = Some(payload);
        bytes
    }

    /// Start checksum production for the matching origin range. A 200 response
    /// starts at object offset zero and may include bytes before the page run.
    pub fn page_checksums(
        &self,
        request_offset: u64,
        request_len: usize,
        body_offset: u64,
    ) -> Option<Box<PageChecksums>> {
        let paged = self.paged?;
        if (request_offset, request_len) != (paged.offset, paged.len) || paged.len == 0 {
            return None;
        }
        let start = usize::try_from(paged.offset.checked_sub(body_offset)?).ok()?;
        start.checked_add(paged.len)?;
        // Keep the hasher out of the HTTP future when no checksum was requested.
        Some(Box::new(PageChecksums {
            pages: PageDigests {
                object_offset: paged.offset,
                body_start: start,
                page_size: paged.page_size,
                digests: Vec::new(),
                last_len: 0,
            },
            skip: start,
            remaining: paged.len,
            in_page: 0,
            hash: Xxh3::new(),
        }))
    }

    /// Run a backend fetch and retain padding only for bytes from its response.
    pub async fn capture<E>(
        alignment: Option<DirectIoAlignment>,
        fetch: impl std::future::Future<Output = Result<Bytes, E>>,
    ) -> Result<Payload, E> {
        let Some(alignment) = alignment else {
            return fetch.await.map(Payload::from);
        };
        Self::capture_inner(alignment, None, fetch).await
    }

    /// Capture a Catalog page run and allow the kTLS reader to hash its pages.
    pub async fn capture_paged<E>(
        alignment: Option<DirectIoAlignment>,
        offset: u64,
        len: usize,
        page_size: NonZeroUsize,
        fetch: impl std::future::Future<Output = Result<Bytes, E>>,
    ) -> Result<Payload, E> {
        let alignment = alignment.unwrap_or_else(|| DirectIoAlignment::new(1, 1).unwrap());
        let paged = Some(PagedRange {
            offset,
            len,
            page_size,
        });
        Self::capture_inner(alignment, paged, fetch).await
    }

    async fn capture_inner<E>(
        alignment: DirectIoAlignment,
        paged: Option<PagedRange>,
        fetch: impl std::future::Future<Output = Result<Bytes, E>>,
    ) -> Result<Payload, E> {
        let capture = Self {
            alignment,
            paged,
            received: Arc::default(),
        };
        let bytes = DOWNLOAD.scope(capture.clone(), fetch).await?;
        let received = capture.received.lock().unwrap().take();
        // Backends may slice a 200 response, or return a different allocation.
        // Retain padding only when the returned bytes belong to this body.
        if let Some(mut payload) = received {
            let start = (bytes.as_ptr() as usize).checked_sub(payload.bytes.as_ptr() as usize);
            if start
                .and_then(|s| s.checked_add(bytes.len()))
                .is_some_and(|end| end <= payload.bytes.len())
            {
                payload.bytes = bytes;
                return Ok(payload);
            }
        }
        Ok(bytes.into())
    }
}

/// One allocation, sized before receive. I/O sees only the logical window;
/// padding is initialized once and never receives HTTP framing or payload.
pub struct AlignedBuf {
    allocation: Vec<u8>,
    start: usize,
    len: usize,
    alignment: DirectIoAlignment,
}
impl AlignedBuf {
    /// Allocate an aligned logical receive window and initialized tail padding.
    pub fn new(len: usize, alignment: DirectIoAlignment) -> io::Result<Self> {
        let (allocation, start) = alignment.allocate_zeroed(len)?;
        Ok(Self {
            allocation,
            start,
            len,
            alignment,
        })
    }

    /// Freeze a completed receive without copying or exposing padding as data.
    ///
    /// Panics if `len` exceeds the receive window.
    pub fn freeze(mut self, len: usize) -> Payload {
        assert!(len <= self.len);
        self.len = self
            .alignment
            .round_len(len)
            .expect("length fits allocation");
        let backing = Bytes::from_owner(self);
        Payload {
            bytes: Bytes::slice(&backing, ..len),
            backing: Some((backing, len)),
            checksums: None,
        }
    }
}
impl AsRef<[u8]> for AlignedBuf {
    fn as_ref(&self) -> &[u8] {
        &self.allocation[self.start..self.start + self.len]
    }
}
// SAFETY: the allocation never moves after submission. All exposed bytes are
// initialized and its owner remains alive through I/O completion.
unsafe impl IoBuf for AlignedBuf {
    fn read_ptr(&self) -> *const u8 {
        self.as_ref().as_ptr()
    }
    fn bytes_init(&self) -> usize {
        self.len
    }
}
unsafe impl IoBufMut for AlignedBuf {
    fn write_ptr(&mut self) -> *mut u8 {
        self.allocation[self.start..].as_mut_ptr()
    }
    fn bytes_total(&mut self) -> usize {
        self.len
    }
    unsafe fn set_init(&mut self, _len: usize) {}
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn padding_and_page_slices_keep_the_receive_pointer() {
        for (memory, offset) in [(512, 512), (4096, 512), (4096, 4096)] {
            let alignment = DirectIoAlignment::new(memory, offset).unwrap();
            for len in [0, 1, 511, 512, 6000, 8192, 12289] {
                let buffer = AlignedBuf::new(len, alignment).unwrap();
                let ptr = buffer.as_ref().as_ptr();
                assert_eq!(ptr as usize % memory, 0);
                let payload = buffer.freeze(len);
                assert_eq!(payload.len(), len);
                if len == 0 {
                    assert!(payload.direct_bytes(alignment).is_none());
                    continue;
                }
                let direct = payload.direct_bytes(alignment).unwrap();
                assert_eq!(direct.as_ptr(), ptr);
                assert_eq!(direct.len(), alignment.round_len(len).unwrap());
                assert!(direct[len..].iter().all(|&b| b == 0));
                if len > 8192 {
                    let page = payload.slice(8192..len);
                    drop(payload);
                    let direct = page.direct_bytes(alignment).unwrap();
                    assert_eq!(direct.as_ptr() as usize, ptr as usize + 8192);
                    assert_eq!(page.len(), len - 8192);
                }
            }
        }
    }
    #[test]
    fn never_extends_external_or_interior_slices() {
        let alignment = DirectIoAlignment::new(512, 512).unwrap();
        let payload = AlignedBuf::new(6000, alignment).unwrap().freeze(6000);
        assert!(Payload::from(payload.bytes.clone())
            .direct_bytes(alignment)
            .is_none());
        assert!(payload.slice(0..5999).direct_bytes(alignment).is_none());
        assert!(payload.slice(1..6000).direct_bytes(alignment).is_none());
        assert_eq!(
            payload
                .slice(512..6000)
                .direct_bytes(alignment)
                .unwrap()
                .len(),
            5632
        );
        assert_eq!(
            payload.slice(0..512).direct_bytes(alignment).unwrap().len(),
            512
        );
        assert!(AlignedBuf::new(usize::MAX, alignment).is_err());
    }
    #[tokio::test]
    async fn capture_is_scoped_and_preserves_backend_slices() {
        let alignment = DirectIoAlignment::new(512, 512).unwrap();
        let fetch = || {
            Download::capture(Some(alignment), async {
                let capture = Download::current().unwrap();
                tokio::task::yield_now().await;
                // A retry replaces the previous attempt's retained allocation.
                capture.finish(AlignedBuf::new(100, alignment).unwrap(), 100);
                let bytes = capture.finish(AlignedBuf::new(6000, alignment).unwrap(), 6000);
                tokio::task::yield_now().await;
                Ok::<_, ()>(Bytes::slice(&bytes, 512..))
            })
        };
        let (a, b) = tokio::join!(fetch(), fetch());
        let (a, b) = (a.unwrap(), b.unwrap());
        assert_eq!(a.direct_bytes(alignment).unwrap().as_ptr(), a.as_ptr());
        assert_ne!(a.as_ptr(), b.as_ptr());
        assert!(Download::current().is_none());
        let foreign = Download::capture(Some(alignment), async {
            Download::current()
                .unwrap()
                .finish(AlignedBuf::new(6000, alignment).unwrap(), 6000);
            Ok::<_, ()>(Bytes::from_static(b"other"))
        })
        .await
        .unwrap();
        assert!(foreign.backing.is_none());
    }

    #[tokio::test]
    async fn page_checksums_follow_exact_views_of_the_current_response() {
        use xxhash_rust::xxh3::xxh3_64;

        let body = b"pre0123abcdxyend";
        let capture = |returned: fn(&Download, Bytes) -> Bytes, received_len| {
            Download::capture_paged(None, 3, 10, NonZeroUsize::new(4).unwrap(), async move {
                let download = Download::current().unwrap();
                assert!(download.page_checksums(4, 10, 0).is_none());
                assert!(download.page_checksums(3, 11, 0).is_none());
                assert!(download.page_checksums(3, 10, 4).is_none());
                let mut checksums = download.page_checksums(3, 10, 0).unwrap();
                let mut buffer = AlignedBuf::new(received_len, download.alignment()).unwrap();
                buffer.allocation[..received_len].copy_from_slice(&body[..received_len]);
                for fragment in buffer.as_ref().chunks(2) {
                    checksums.update(fragment);
                }
                let bytes = download.finish_body(buffer, received_len, Some(checksums));
                Ok::<_, ()>(returned(&download, bytes))
            })
        };
        let pages = capture(|_, bytes| Bytes::slice(&bytes, 3..13), body.len())
            .await
            .unwrap();
        assert_eq!(&pages[..], b"0123abcdxy");
        for (range, offset, data) in [
            (0..4, 3, b"0123".as_slice()),
            (4..8, 7, b"abcd".as_slice()),
            (8..10, 11, b"xy".as_slice()),
        ] {
            let page = pages.slice(range);
            assert_eq!(page.page_checksum(offset), Some(xxh3_64(data)));
            assert_eq!(page.page_checksum(offset + 4), None);
        }
        assert_eq!(pages.slice(4..7).page_checksum(7), None);
        assert_eq!(pages.slice(1..5).page_checksum(3), None);
        assert_eq!(pages.slice(4..8).page_checksum(8), None);

        let foreign = capture(|_, bytes| Bytes::copy_from_slice(&bytes[3..7]), body.len())
            .await
            .unwrap();
        assert_eq!(&foreign[..], b"0123");
        assert_eq!(foreign.page_checksum(3), None);
        let reset = capture(
            |download, bytes| {
                download.reset();
                Bytes::slice(&bytes, 3..7)
            },
            body.len(),
        )
        .await
        .unwrap();
        assert_eq!(reset.page_checksum(3), None);
        let truncated = capture(|_, bytes| Bytes::slice(&bytes, 3..7), 12)
            .await
            .unwrap();
        assert_eq!(truncated.page_checksum(3), None);
    }
}
