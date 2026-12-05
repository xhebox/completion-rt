use std::fs;
use std::future::Future;
use std::io;
use std::path::Path;
use std::sync::Arc;

use completion_backend::{AsDescriptor, BorrowedDescriptor, Error, IoVec, IoVecs, Op, Response};

use crate::memory::{AsIoVec, AsIoVecs};
use crate::{Result, submit};

/// Collects non-empty segments starting at byte offset `skip` across `items`,
/// bounded to [`IoVecs::MAX_SEGMENTS`] segments and [`IoVecs::MAX_BYTES`] bytes
/// so a multi-round transfer never scans or allocates past one call's limit.
pub(crate) fn slices_from<M: AsIoVec>(items: &[M], mut skip: usize) -> IoVecs {
	let mut out = IoVecs::new();
	let mut remaining = IoVecs::MAX_BYTES;
	for item in items {
		if out.len() == IoVecs::MAX_SEGMENTS || remaining == 0 {
			break;
		}
		let iov = item.as_iovec();
		if iov.len == 0 {
			continue;
		}
		if skip >= iov.len {
			skip -= iov.len;
			continue;
		}
		let len = (iov.len - skip).min(remaining);
		// SAFETY: `skip < iov.len`, so the remaining range stays within `iov`.
		out.push(IoVec {
			ptr: unsafe { iov.ptr.add(skip) },
			len,
		});
		skip = 0;
		remaining -= len;
	}
	out
}

/// Collects all non-empty segments for a message-oriented (datagram) call,
/// rejecting segment counts above [`IoVecs::MAX_SEGMENTS`] or byte sums above
/// [`IoVecs::MAX_BYTES`] rather than truncating the message.
pub(crate) fn datagram_slices<M: AsIoVec>(items: &[M]) -> Result<IoVecs> {
	let mut out = IoVecs::new();
	let mut total = 0usize;
	for item in items {
		let iov = item.as_iovec();
		if iov.len == 0 {
			continue;
		}
		if out.len() == IoVecs::MAX_SEGMENTS {
			return Err(Error::from(io::Error::new(
				io::ErrorKind::InvalidInput,
				"vectored datagram transfer exceeds UIO_MAXIOV segments",
			)));
		}
		total = total.saturating_add(iov.len);
		if total > IoVecs::MAX_BYTES {
			return Err(Error::from(io::Error::new(
				io::ErrorKind::InvalidInput,
				"vectored datagram transfer exceeds maximum byte count",
			)));
		}
		out.push(iov);
	}
	Ok(out)
}

/// Submits a single transfer `op` builds over `bufs`. When `datagram` is set,
/// segment counts and byte totals above one call's limit fail instead of
/// truncating.
pub(crate) async fn transfer<D: AsDescriptor + 'static, B: AsIoVecs>(
	fd: D,
	bufs: B,
	datagram: bool,
	op: impl FnOnce(IoVecs) -> Op + Send,
) -> Result<usize> {
	let slices = if datagram {
		datagram_slices(bufs.as_iovecs())?
	} else {
		slices_from(bufs.as_iovecs(), 0)
	};
	let (response, _fd, _memory) = submit(fd, op(slices), bufs)?.await;
	match response? {
		Response::Count(bytes) => Ok(bytes),
		other => unreachable!("a transfer reports a count, not {other:?}"),
	}
}

async fn repeat<D: AsDescriptor + 'static, B: AsIoVecs>(
	fd: D,
	bufs: B,
	short: fn() -> io::Error,
	mut make_op: impl FnMut(usize, IoVecs) -> Op + Send,
) -> Result<usize> {
	// The loop owns the descriptor and buffer container: each round moves them
	// into the round's entry, and the completion hands them back for the next.
	// A round dropped in flight keeps them in its entry until the kernel finishes.
	let mut fd = fd;
	let mut bufs = bufs;
	let total: usize = bufs
		.as_iovecs()
		.iter()
		.fold(0usize, |acc, item| acc.saturating_add(item.as_iovec().len));
	let mut done = 0;
	while done < total {
		let remaining = slices_from(bufs.as_iovecs(), done);
		let slot = submit(fd, make_op(done, remaining), bufs).map_err(|e| e.with_done(done))?;
		let (response, returned_fd, returned_bufs) = slot.await;
		match response.map_err(|e| e.with_done(done))? {
			Response::Count(0) => return Err(Error::from(short()).with_done(done)),
			Response::Count(bytes) => {
				fd = returned_fd;
				bufs = returned_bufs;
				done += bytes;
			}
			other => unreachable!("a transfer reports a count, not {other:?}"),
		}
	}
	Ok(done)
}

pub(crate) async fn fill<D: AsDescriptor + 'static, B: AsIoVecs>(
	fd: D,
	bufs: B,
	op: impl FnMut(usize, IoVecs) -> Op + Send,
) -> Result<usize> {
	repeat(
		fd,
		bufs,
		|| {
			io::Error::new(
				io::ErrorKind::UnexpectedEof,
				"the source ended before the memory was full",
			)
		},
		op,
	)
	.await
}

pub(crate) async fn drain<D: AsDescriptor + 'static, B: AsIoVecs>(
	fd: D,
	bufs: B,
	op: impl FnMut(usize, IoVecs) -> Op + Send,
) -> Result<usize> {
	repeat(
		fd,
		bufs,
		|| io::Error::new(io::ErrorKind::WriteZero, "a call moved nothing"),
		op,
	)
	.await
}

/// Builder for opening files with optional direct I/O (`O_DIRECT` / `F_NOCACHE` /
/// `FILE_FLAG_NO_BUFFERING`).
///
/// On Windows, [`OpenOptions::open`] always sets `FILE_FLAG_OVERLAPPED`, which
/// IOCP requires before a [`std::fs::File`] can be handed to [`File`]; the
/// portable backend takes either mode.
pub struct OpenOptions {
	inner: fs::OpenOptions,
	direct: bool,
}

impl Default for OpenOptions {
	fn default() -> OpenOptions {
		OpenOptions::new()
	}
}

impl OpenOptions {
	/// Creates a blank set of options.
	pub fn new() -> OpenOptions {
		OpenOptions {
			inner: fs::OpenOptions::new(),
			direct: false,
		}
	}

	/// Sets the option for read access.
	pub fn read(mut self, read: bool) -> OpenOptions {
		self.inner.read(read);
		self
	}

	/// Sets the option for write access.
	pub fn write(mut self, write: bool) -> OpenOptions {
		self.inner.write(write);
		self
	}

	/// Sets the option for append mode.
	pub fn append(mut self, append: bool) -> OpenOptions {
		self.inner.append(append);
		self
	}

	/// Sets the option for truncating a previous file.
	pub fn truncate(mut self, truncate: bool) -> OpenOptions {
		self.inner.truncate(truncate);
		self
	}

	/// Sets the option to create a new file if it does not exist.
	pub fn create(mut self, create: bool) -> OpenOptions {
		self.inner.create(create);
		self
	}

	/// Sets the option to create a new file, failing if it already exists.
	pub fn create_new(mut self, create_new: bool) -> OpenOptions {
		self.inner.create_new(create_new);
		self
	}

	/// Enables direct I/O, bypassing the OS page cache (`O_DIRECT` on Linux/Android,
	/// `F_NOCACHE` on Apple platforms, `FILE_FLAG_NO_BUFFERING` on Windows).
	pub fn direct(mut self) -> OpenOptions {
		self.direct = true;
		self
	}

	/// Opens a file at `path` with the configured options.
	pub fn open(self, path: &Path) -> io::Result<fs::File> {
		let OpenOptions { inner, direct } = self;
		#[cfg(not(any(
			target_os = "linux",
			target_os = "android",
			windows,
			target_vendor = "apple"
		)))]
		if direct {
			return Err(io::Error::new(
				io::ErrorKind::Unsupported,
				"direct I/O is not implemented on this platform",
			));
		}
		#[cfg(any(target_os = "linux", target_os = "android"))]
		let inner = {
			use std::os::unix::fs::OpenOptionsExt;
			let mut inner = inner;
			if direct {
				inner.custom_flags(rustix::fs::OFlags::DIRECT.bits() as _);
			}
			inner
		};
		#[cfg(windows)]
		let inner = {
			use std::os::windows::fs::OpenOptionsExt;
			use windows_sys::Win32::Storage::FileSystem::{
				FILE_FLAG_NO_BUFFERING, FILE_FLAG_OVERLAPPED,
			};
			let mut inner = inner;
			let mut flags = FILE_FLAG_OVERLAPPED;
			if direct {
				flags |= FILE_FLAG_NO_BUFFERING;
			}
			inner.custom_flags(flags);
			inner
		};
		let file = inner.open(path)?;
		#[cfg(target_vendor = "apple")]
		if direct {
			rustix::fs::fcntl_nocache(&file, true)?;
		}
		Ok(file)
	}
}

/// Handle for positional file I/O.
///
/// Every transfer takes an explicit byte offset and leaves the OS file cursor
/// unchanged, so cloned handles can run concurrent transfers on the same file.
#[derive(Clone)]
pub struct File(Arc<fs::File>);

impl File {
	/// Wraps `file`.
	///
	/// On Windows with the IOCP backend, `file` must be opened with
	/// `FILE_FLAG_OVERLAPPED` (see [`OpenOptions`]).
	#[fastrace::trace]
	pub fn new(file: impl Into<fs::File>) -> File {
		File(Arc::new(file.into()))
	}

	/// Unwraps the underlying [`std::fs::File`] if no clones of this handle and
	/// no in-flight operations remain.
	pub fn try_take(self) -> Option<fs::File> {
		Arc::into_inner(self.0)
	}

	/// Performs a single read into `buf` at byte offset `offset`.
	pub fn read_at<M: AsIoVec>(
		&self,
		buf: M,
		offset: u64,
	) -> impl Future<Output = Result<usize>> + 'static {
		self.read_vectored_at([buf], offset)
	}

	/// Reads into `buf` starting at `offset` until the buffer is completely filled.
	pub fn read_exact_at<M: AsIoVec>(
		&self,
		buf: M,
		offset: u64,
	) -> impl Future<Output = Result<usize>> + 'static {
		self.read_exact_vectored_at([buf], offset)
	}

	/// Performs a single write from `buf` at byte offset `offset`.
	pub fn write_at<M: AsIoVec>(
		&self,
		buf: M,
		offset: u64,
	) -> impl Future<Output = Result<usize>> + 'static {
		self.write_vectored_at([buf], offset)
	}

	/// Writes all bytes in `buf` starting at `offset`.
	pub fn write_all_at<M: AsIoVec>(
		&self,
		buf: M,
		offset: u64,
	) -> impl Future<Output = Result<usize>> + 'static {
		self.write_all_vectored_at([buf], offset)
	}

	/// Performs a single vectored read into `bufs` starting at byte offset `offset`.
	///
	/// Like [`File::read_at`], a single call may return a short byte count (for
	/// example on Windows, where Win32 file handles transfer one segment per
	/// call); use [`File::read_exact_vectored_at`] to fill every buffer.
	pub fn read_vectored_at<B: AsIoVecs>(
		&self,
		bufs: B,
		offset: u64,
	) -> impl Future<Output = Result<usize>> + 'static {
		transfer(self.clone(), bufs, false, move |bufs| Op::Read {
			offset: Some(offset),
			bufs,
		})
	}

	/// Reads into `bufs` starting at `offset` until every buffer is completely filled.
	pub fn read_exact_vectored_at<B: AsIoVecs>(
		&self,
		bufs: B,
		offset: u64,
	) -> impl Future<Output = Result<usize>> + 'static {
		fill(self.clone(), bufs, move |done, bufs| Op::Read {
			offset: Some(offset + done as u64),
			bufs,
		})
	}

	/// Performs a single vectored write from `bufs` starting at byte offset `offset`.
	///
	/// Like [`File::write_at`], a single call may return a short byte count (for
	/// example on Windows, where Win32 file handles transfer one segment per
	/// call); use [`File::write_all_vectored_at`] to write every buffer.
	pub fn write_vectored_at<B: AsIoVecs>(
		&self,
		bufs: B,
		offset: u64,
	) -> impl Future<Output = Result<usize>> + 'static {
		transfer(self.clone(), bufs, false, move |bufs| Op::Write {
			offset: Some(offset),
			bufs,
		})
	}

	/// Writes all bytes across `bufs` starting at `offset`.
	pub fn write_all_vectored_at<B: AsIoVecs>(
		&self,
		bufs: B,
		offset: u64,
	) -> impl Future<Output = Result<usize>> + 'static {
		drain(self.clone(), bufs, move |done, bufs| Op::Write {
			offset: Some(offset + done as u64),
			bufs,
		})
	}

	/// Flushes all modified file data and metadata to disk (`fsync` /
	/// `FlushFileBuffers`).
	pub fn sync(&self) -> impl Future<Output = Result<()>> + use<> {
		let file = self.clone();
		async move { submit(file, Op::Fsync, ())?.await.0.map(|_response| ()) }
	}

	/// Checks for deferred write-back errors (such as `ENOSPC` or `EIO`) without
	/// forcing data to disk.
	pub fn flush(&self) -> impl Future<Output = Result<()>> + use<> {
		let file = self.clone();
		async move { submit(file, Op::Flush, ())?.await.0.map(|_response| ()) }
	}

	/// Preallocates disk space for `len` bytes starting at `offset`.
	pub fn allocate(&self, offset: u64, len: u64) -> impl Future<Output = Result<()>> + use<> {
		let file = self.clone();
		async move {
			submit(file, Op::Allocate { offset, len }, ())?
				.await
				.0
				.map(|_response| ())
		}
	}

	/// Deallocates storage for `len` bytes at `offset` and zeroes the range while
	/// keeping the file's length unchanged (hole punching).
	pub fn punch(&self, offset: u64, len: u64) -> impl Future<Output = Result<()>> + use<> {
		let file = self.clone();
		async move {
			submit(file, Op::Punch { offset, len }, ())?
				.await
				.0
				.map(|_response| ())
		}
	}
}

impl AsDescriptor for File {
	fn as_descriptor(&self) -> BorrowedDescriptor<'_> {
		self.0.as_descriptor()
	}
}

#[cfg(test)]
mod tests {
	use assert2::assert;

	use super::OpenOptions;

	#[test]
	fn open_options_builder_records_direct_io_flag() {
		assert!(!OpenOptions::default().direct);
		assert!(
			OpenOptions::new()
				.read(true)
				.write(true)
				.append(false)
				.truncate(false)
				.create(true)
				.create_new(false)
				.direct()
				.direct
		);
	}
}
