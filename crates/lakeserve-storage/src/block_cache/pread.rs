//! Reads of pieces of blocks into one buffer, which the reads initialise: of what memory and the
//! page cache hold, without waiting for reads from the disk, and of the rest, waiting.

use std::fs::File;
use std::io::{self, ErrorKind};
use std::mem::{self, MaybeUninit};
use std::ops::Range;

use bytes::Bytes;

use super::Unit;
use super::files::{Block, Piece};

/// Pieces of blocks read into one buffer, each in its place, as far as they are read.
pub(super) struct PiecesRead {
    pieces: Vec<PieceRead>,
    /// Room for the pieces' bytes one after another; none counts as written until every piece is.
    out: Vec<u8>,
}

/// A piece of a unit, and how far it is read.
struct PieceRead {
    block: Block,
    range: Range<usize>,
    unit: Unit,
    n: u64,
    /// Where the piece's bytes start in the buffer.
    start: usize,
    /// The bytes of the piece read so far, from its start.
    done: usize,
}

impl PiecesRead {
    pub(super) fn new(pieces: Vec<Piece>) -> Self {
        let mut len = 0;
        let pieces = pieces
            .into_iter()
            .map(
                |Piece {
                     block,
                     range,
                     unit,
                     n,
                 }| {
                    let start = len;
                    len += range.len();
                    PieceRead {
                        block,
                        range,
                        unit,
                        n,
                        start,
                        done: 0,
                    }
                },
            )
            .collect::<Vec<_>>();
        Self {
            pieces,
            out: Vec::with_capacity(len),
        }
    }

    pub(super) fn len(&self) -> usize {
        self.pieces.len()
    }

    /// The block of piece `at`.
    pub(super) fn block(&self, at: usize) -> &Block {
        &self.pieces[at].block
    }

    /// The unit that piece `at` is of, and its index in the object.
    pub(super) fn unit(&self, at: usize) -> (Unit, u64) {
        (self.pieces[at].unit, self.pieces[at].n)
    }

    /// Reads piece `at` again from its start, from `block`.
    pub(super) fn replace(&mut self, at: usize, block: Block) {
        let piece = &mut self.pieces[at];
        piece.block = block;
        piece.done = 0;
    }

    /// Whether piece `at` is read whole.
    pub(super) fn is_read(&self, at: usize) -> bool {
        let piece = &self.pieces[at];
        piece.done == piece.range.len()
    }

    /// Copies the pieces of fetched blocks that are not read yet; `false` if a block, fetched or
    /// in its file, is shorter than its piece.
    pub(super) fn copy_fetched(&mut self) -> bool {
        for at in 0..self.pieces.len() {
            if self.is_read(at) {
                continue;
            }
            let piece = &self.pieces[at];
            let bytes = match &piece.block {
                Block::Fetched(bytes, _) => bytes,
                // The file's checksums follow the block's bytes, which a piece does not reach past.
                Block::File(file) if piece.range.end > file.size as usize => return false,
                Block::File(_) => continue,
            };
            if piece.range.end > bytes.len() {
                return false;
            }
            let bytes = bytes.slice(piece.range.clone());
            self.rest(at).0.write_copy_of_slice(&bytes);
            self.pieces[at].done = bytes.len();
        }
        true
    }

    /// Reads into piece `at`, from where it stopped, what the page cache holds of it in `file`;
    /// then the bytes read, and whether the file system can read without waiting.
    #[cfg(target_os = "linux")]
    pub(super) fn read_held(&mut self, at: usize, file: &File) -> (usize, bool) {
        let mut read = 0;
        while !self.is_read(at) {
            let (dest, offset) = self.rest(at);
            match read_held(file, dest, offset) {
                Held::Read(n) => {
                    self.pieces[at].done += n;
                    read += n;
                }
                Held::Nothing => break,
                Held::Unsupported => return (read, false),
            }
        }
        (read, true)
    }

    /// Reads the rest of piece `at` from `file`, waiting for the disk; then the bytes read.
    pub(super) fn read_waiting(&mut self, at: usize, file: &File) -> io::Result<usize> {
        let (dest, offset) = self.rest(at);
        let read = dest.len();
        read_waiting(file, dest, offset)?;
        self.pieces[at].done += read;
        Ok(read)
    }

    /// The range of its block that the rest of piece `at` reads.
    pub(super) fn rest_of(&self, at: usize) -> Range<u64> {
        let piece = &self.pieces[at];
        (piece.range.start + piece.done) as u64..piece.range.end as u64
    }

    /// Reads the rest of piece `at` from `file` in place with `fill`, together with the bytes of
    /// `around`, a range of the file that holds it, before and after it, in one request; then has
    /// `check` check the bytes of `around`: those before the rest, the rest's and those after it.
    /// The rest counts as read if they pass.
    pub(super) fn read_around(
        &mut self,
        at: usize,
        file: &File,
        around: Range<u64>,
        fill: Fill,
        check: impl FnOnce(&[u8], &[u8], &[u8]) -> io::Result<()>,
    ) -> io::Result<()> {
        let (dest, offset) = self.rest(at);
        let len = dest.len();
        let lens = (
            (offset - around.start) as usize,
            (around.end - offset) as usize - len,
        );
        let (mut before, mut after) = (Vec::with_capacity(lens.0), Vec::with_capacity(lens.1));
        fill(
            file,
            &mut [
                &mut before.spare_capacity_mut()[..lens.0],
                &mut *dest,
                &mut after.spare_capacity_mut()[..lens.1],
            ],
            around.start,
        )?;
        // SAFETY: the read initialised every byte of the three buffers.
        let piece = unsafe {
            before.set_len(lens.0);
            after.set_len(lens.1);
            dest.assume_init_ref()
        };
        check(&before, piece, &after)?;
        self.pieces[at].done += len;
        Ok(())
    }

    /// The pieces' bytes, if every piece is read whole.
    pub(super) fn finish(mut self) -> Result<Bytes, Self> {
        if !(0..self.pieces.len()).all(|at| self.is_read(at)) {
            return Err(self);
        }
        let len = self
            .pieces
            .last()
            .map_or(0, |piece| piece.start + piece.range.len());
        // SAFETY: the pieces fill the first `len` bytes of `out`, and each piece is written whole.
        unsafe { self.out.set_len(len) };
        Ok(Bytes::from(self.out))
    }

    /// The unwritten rest of piece `at`'s room, and the offset in its block that it starts at.
    fn rest(&mut self, at: usize) -> (&mut [MaybeUninit<u8>], u64) {
        let piece = &self.pieces[at];
        let room = piece.start + piece.done..piece.start + piece.range.len();
        let offset = (piece.range.start + piece.done) as u64;
        (&mut self.out.spare_capacity_mut()[room], offset)
    }
}

/// What a read without waiting got.
#[cfg(target_os = "linux")]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Held {
    /// The page cache held these bytes, from the start of the read.
    Read(usize),
    /// Nothing: the page cache does not hold the start of the range, the file ends there, or the
    /// read failed, which a read that waits then finds out.
    Nothing,
    /// The file system cannot read without waiting, or the process may not.
    Unsupported,
}

/// Reads into `dest`, from `offset` of `file`, what the page cache holds there. A read of what it
/// does not hold returns at once, but may first start reading it from the disk and take memory
/// for it in the page cache.
#[cfg(target_os = "linux")]
pub(super) fn read_held(file: &File, dest: &mut [MaybeUninit<u8>], offset: u64) -> Held {
    use std::os::fd::AsRawFd;
    let iov = libc::iovec {
        iov_base: dest.as_mut_ptr().cast(),
        iov_len: dest.len(),
    };
    // SAFETY: `iov` spans `dest`, of which the kernel writes at most `iov_len` bytes; the bytes
    // need not be initialised to be written. Offsets in blocks fit in `off_t`.
    let read = unsafe {
        libc::preadv2(
            file.as_raw_fd(),
            &iov,
            1,
            offset as libc::off_t,
            libc::RWF_NOWAIT,
        )
    };
    held(read, io::Error::last_os_error)
}

/// Whether the page cache holds `range` of `file`, as far as its first and last bytes tell:
/// `Read` if it holds both, `Nothing` if not. A byte it does not hold may start a read of it.
#[cfg(target_os = "linux")]
pub(super) fn holds(file: &File, range: &Range<usize>) -> Held {
    let mut byte = [MaybeUninit::uninit()];
    for offset in [range.start, range.end.saturating_sub(1).max(range.start)] {
        match read_held(file, &mut byte, offset as u64) {
            Held::Read(_) => {}
            other => return other,
        }
    }
    Held::Read(range.len())
}

/// What a read without waiting that returned `read` got; `error` is why it failed.
#[cfg(target_os = "linux")]
fn held(read: isize, error: impl FnOnce() -> io::Error) -> Held {
    match usize::try_from(read) {
        Ok(0) => Held::Nothing,
        Ok(read) => Held::Read(read),
        Err(_) => match error().raw_os_error() {
            // A seccomp filter may refuse the call with `EPERM`.
            Some(libc::EOPNOTSUPP | libc::ENOSYS | libc::EPERM) => Held::Unsupported,
            _ => Held::Nothing,
        },
    }
}

/// How a read fills buffers laid end to end from an offset of a file: [`read_waiting_vectored`],
/// or [`read_held_vectored`].
pub(super) type Fill = fn(&File, &mut [&mut [MaybeUninit<u8>]], u64) -> io::Result<()>;

/// Reads into `bufs`, laid end to end from `offset` of `file`, what the page cache holds of them:
/// `WouldBlock` unless it holds them all, and `Unsupported` if the file system cannot read without
/// waiting, or the process may not.
#[cfg(target_os = "linux")]
pub(super) fn read_held_vectored(
    file: &File,
    bufs: &mut [&mut [MaybeUninit<u8>]],
    offset: u64,
) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    let len = bufs.iter().map(|buf| buf.len()).sum::<usize>();
    let iovs = (bufs.iter_mut())
        .map(|buf| libc::iovec {
            iov_base: buf.as_mut_ptr().cast(),
            iov_len: buf.len(),
        })
        .collect::<Vec<_>>();
    // SAFETY: each of `iovs` spans a buffer of `bufs`, of which the kernel writes at most its
    // length. Offsets in blocks fit in `off_t`.
    let read = unsafe {
        libc::preadv2(
            file.as_raw_fd(),
            iovs.as_ptr(),
            iovs.len() as libc::c_int,
            offset as libc::off_t,
            libc::RWF_NOWAIT,
        )
    };
    match held(read, io::Error::last_os_error) {
        Held::Read(read) if read == len => Ok(()),
        Held::Unsupported => Err(ErrorKind::Unsupported.into()),
        Held::Read(_) | Held::Nothing => Err(ErrorKind::WouldBlock.into()),
    }
}

/// Reads into `bufs`, laid end to end from `offset` of `file`, waiting for the disk.
pub(super) fn read_waiting_vectored(
    file: &File,
    bufs: &mut [&mut [MaybeUninit<u8>]],
    mut offset: u64,
) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    let mut iovs = (bufs.iter_mut())
        .filter(|buf| !buf.is_empty())
        .map(|buf| libc::iovec {
            iov_base: buf.as_mut_ptr().cast(),
            iov_len: buf.len(),
        })
        .collect::<Vec<_>>();
    let mut next = 0;
    while next < iovs.len() {
        let rest = &iovs[next..];
        // SAFETY: each of `rest` spans the unread part of a buffer of `bufs`, of which the kernel
        // writes at most its length. Offsets in blocks fit in `off_t`.
        let read = unsafe {
            libc::preadv(
                file.as_raw_fd(),
                rest.as_ptr(),
                rest.len() as libc::c_int,
                offset as libc::off_t,
            )
        };
        let mut read = match read {
            0 => return Err(ErrorKind::UnexpectedEof.into()),
            read if read > 0 => read as usize,
            _ => match io::Error::last_os_error() {
                e if e.kind() == ErrorKind::Interrupted => continue,
                e => return Err(e),
            },
        };
        offset += read as u64;
        while next < iovs.len() && read >= iovs[next].iov_len {
            read -= iovs[next].iov_len;
            next += 1;
        }
        if read > 0 {
            let iov = &mut iovs[next];
            // SAFETY: `read` is less than the length of the buffer that `iov` spans.
            iov.iov_base = unsafe { iov.iov_base.cast::<u8>().add(read) }.cast();
            iov.iov_len -= read;
        }
    }
    Ok(())
}

/// Reads all of `dest` from `offset` of `file`, waiting for the disk; `UnexpectedEof` if the file
/// ends first.
fn read_waiting(file: &File, mut dest: &mut [MaybeUninit<u8>], mut offset: u64) -> io::Result<()> {
    while !dest.is_empty() {
        let read = match rustix::io::pread(file, &mut *dest, offset) {
            Ok((read, _)) => read.len(),
            Err(rustix::io::Errno::INTR) => continue,
            Err(e) => return Err(e.into()),
        };
        if read == 0 {
            return Err(ErrorKind::UnexpectedEof.into());
        }
        dest = &mut mem::take(&mut dest)[read..];
        offset += read as u64;
    }
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use std::io;

    use super::{Held, held};

    #[test]
    fn a_read_without_waiting_tells_bytes_from_nothing_and_from_no_support() {
        let errno = |code| move || io::Error::from_raw_os_error(code);
        assert_eq!(held(5, errno(0)), Held::Read(5));
        assert_eq!(held(0, errno(0)), Held::Nothing);
        assert_eq!(held(-1, errno(libc::EAGAIN)), Held::Nothing);
        assert_eq!(held(-1, errno(libc::EIO)), Held::Nothing);
        assert_eq!(held(-1, errno(libc::EOPNOTSUPP)), Held::Unsupported);
        assert_eq!(held(-1, errno(libc::ENOSYS)), Held::Unsupported);
        assert_eq!(held(-1, errno(libc::EPERM)), Held::Unsupported);
    }
}
