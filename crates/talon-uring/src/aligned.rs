//! Stable download allocations with separate logical and direct-write views.
use crate::direct::DirectIoAlignment;
use bytes::Bytes;
use monoio::buf::{IoBuf, IoBufMut};
use monoio::io::{AsyncReadRent, AsyncReadRentExt};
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
    pub fn page_checksum(&self, object_offset: u64, logical_len: u64) -> Option<u64> {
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
            && start == offset
            && self.len() == len
            && self.len() as u64 == logical_len)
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
    page_size: NonZeroUsize,
    digests: Vec<u64>,
    last_len: usize,
}

/// Hashes the requested page run as its payload arrives in wire order.
/// Owned by one HTTP body attempt. A failed attempt drops all partial state.
struct PageChecksums {
    pages: PageDigests,
    remaining: usize,
    in_page: usize,
    hash: Xxh3,
}

impl PageChecksums {
    fn update(&mut self, mut bytes: &[u8]) {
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
    /// Release the previous response before receiving a retry's allocation.
    pub fn reset(&self) {
        self.received.lock().unwrap().take();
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

/// Owns one bounded HTTP body receive, including its optional checksum state.
/// The buffer is writable only during reads, and a failed read consumes the attempt.
pub struct DownloadBody<'a> {
    download: Option<&'a Download>,
    buffer: AlignedBuf,
    written: usize,
    checksums: Option<Box<PageChecksums>>,
}

impl<'a> DownloadBody<'a> {
    /// `range` is set by a checksum-capable transport for an eligible response.
    pub fn new(
        download: Option<&'a Download>,
        capacity: usize,
        range: Option<(u64, usize)>,
    ) -> io::Result<Self> {
        let alignment = download
            .map(|download| download.alignment)
            .unwrap_or_else(|| DirectIoAlignment::new(1, 1).unwrap());
        let buffer = AlignedBuf::new(capacity, alignment)?;
        let checksums = download
            .and_then(|download| download.paged)
            .filter(|paged| {
                range == Some((paged.offset, paged.len)) && capacity <= paged.len && capacity != 0
            })
            .map(|paged| {
                // Keep the hasher out of the HTTP future for checksum-free reads.
                Box::new(PageChecksums {
                    pages: PageDigests {
                        object_offset: paged.offset,
                        page_size: paged.page_size,
                        digests: Vec::new(),
                        last_len: 0,
                    },
                    remaining: paged.len,
                    in_page: 0,
                    hash: Xxh3::new(),
                })
            });
        Ok(Self {
            download,
            buffer,
            written: 0,
            checksums,
        })
    }

    /// Read the next fixed body or chunk payload up to its HTTP boundary.
    pub async fn read(mut self, io: &mut impl AsyncReadRent, len: usize) -> io::Result<Self> {
        const RECEIVE_WINDOW: usize = 128 * 1024;
        let end = self
            .written
            .checked_add(len)
            .filter(|end| *end <= self.buffer.len)
            .ok_or(io::ErrorKind::InvalidInput)?;
        if let Some(checksums) = &mut self.checksums {
            while self.written < end {
                // The window can hold whole TLS records when the HTTP span
                // permits, without consuming chunk framing or the next response.
                let capacity = (end - self.written).min(RECEIVE_WINDOW);
                let (result, slice) = io
                    .read(self.buffer.slice_mut(self.written..self.written + capacity))
                    .await;
                self.buffer = slice.into_inner();
                let n = result?;
                if n == 0 || n > capacity {
                    return Err(io::ErrorKind::UnexpectedEof.into());
                }
                let next = self.written + n;
                checksums.update(&self.buffer.as_ref()[self.written..next]);
                self.written = next;
            }
        } else if len != 0 {
            let (result, slice) = io
                .read_exact(self.buffer.slice_mut(self.written..end))
                .await;
            result?;
            self.buffer = slice.into_inner();
            self.written = end;
        }
        Ok(self)
    }

    /// Publish the immutable body and any completed checksums after HTTP validation.
    pub fn finish(self) -> Bytes {
        let mut payload = self.buffer.freeze(self.written);
        if let Some(download) = self.download {
            payload.checksums = self.checksums.and_then(|checksums| checksums.finish());
            let bytes = payload.bytes.clone();
            *download.received.lock().unwrap() = Some(payload);
            bytes
        } else {
            payload.into_bytes()
        }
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
                let receive = |len| {
                    let capture = &capture;
                    async move {
                        DownloadBody::new(Some(capture), len, None)
                            .unwrap()
                            .read(&mut &[0; 6000][..len], len)
                            .await
                            .unwrap()
                            .finish()
                    }
                };
                receive(100).await;
                let bytes = receive(6000).await;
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
            let download = Download::current().unwrap();
            DownloadBody::new(Some(&download), 4, None)
                .unwrap()
                .read(&mut b"data".as_slice(), 4)
                .await
                .unwrap()
                .finish();
            Ok::<_, ()>(Bytes::from_static(b"other"))
        })
        .await
        .unwrap();
        assert!(foreign.backing.is_none());
    }

    #[tokio::test]
    async fn page_checksums_follow_exact_views_of_the_current_response() {
        use xxhash_rust::xxh3::xxh3_64;

        let capture = |returned: fn(&Download, Bytes) -> Bytes, received_len, range| {
            Download::capture_paged(None, 3, 10, NonZeroUsize::new(4).unwrap(), async move {
                let download = Download::current().unwrap();
                let mut input = &b"0123abcdxy"[..received_len];
                let mut body = DownloadBody::new(Some(&download), 10, range).unwrap();
                while !input.is_empty() {
                    let len = input.len().min(2);
                    body = body.read(&mut input, len).await.unwrap();
                }
                Ok::<_, ()>(returned(&download, body.finish()))
            })
        };
        let range = Some((3, 10));
        let pages = capture(|_, bytes| bytes, 10, range).await.unwrap();
        assert_eq!(&pages[..], b"0123abcdxy");
        for (view, offset, data) in [
            (0..4, 3, b"0123".as_slice()),
            (4..8, 7, b"abcd".as_slice()),
            (8..10, 11, b"xy".as_slice()),
        ] {
            let page = pages.slice(view);
            let len = data.len() as u64;
            assert_eq!(page.page_checksum(offset, len), Some(xxh3_64(data)));
            assert_eq!(page.page_checksum(offset + 4, len), None);
            assert_eq!(page.page_checksum(offset, len + 1), None);
            assert_eq!(
                Payload::from(page.into_bytes()).page_checksum(offset, len),
                None
            );
        }
        assert_eq!(pages.slice(4..7).page_checksum(7, 3), None);
        assert_eq!(pages.slice(1..5).page_checksum(3, 4), None);
        assert_eq!(pages.slice(4..8).page_checksum(8, 4), None);

        let foreign = capture(|_, bytes| Bytes::copy_from_slice(&bytes[..4]), 10, range)
            .await
            .unwrap();
        assert_eq!(&foreign[..], b"0123");
        assert_eq!(foreign.page_checksum(3, 4), None);
        let reset = capture(
            |download, bytes| {
                download.reset();
                Bytes::slice(&bytes, ..4)
            },
            10,
            range,
        )
        .await
        .unwrap();
        assert_eq!(reset.page_checksum(3, 4), None);
        for (received_len, range) in [
            (9, range),
            (10, Some((4, 10))),
            (10, Some((3, 9))),
            (10, None),
        ] {
            let ineligible = capture(|_, bytes| Bytes::slice(&bytes, ..4), received_len, range)
                .await
                .unwrap();
            assert_eq!(ineligible.page_checksum(3, 4), None);
        }
    }
}
