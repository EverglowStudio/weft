use super::{Context, Counter, current};
use std::io::{self, Read, Write};

#[derive(Clone, Copy)]
pub enum IoKind {
    Content,
    Manifest,
}

/// Count successful underlying IO, including partial progress before a later
/// read_exact/write_all error. Standard Read/Write helpers retain their normal
/// Interrupted, WriteZero and UnexpectedEof behavior. No buffers are retained.
pub struct Io<'a, T: ?Sized> {
    inner: &'a mut T,
    context: Context,
    kind: IoKind,
}

impl<'a, T: ?Sized> Io<'a, T> {
    pub fn new(inner: &'a mut T, kind: IoKind) -> Self {
        Self {
            inner,
            context: current(),
            kind,
        }
    }
}

impl<T: Read + ?Sized> Read for Io<'_, T> {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        let count = self.inner.read(bytes)?;
        self.context.record(
            match self.kind {
                IoKind::Content => Counter::ReadBytes,
                IoKind::Manifest => Counter::ManifestReadBytes,
            },
            count as u64,
        );
        Ok(count)
    }
}

impl<T: Write + ?Sized> Write for Io<'_, T> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let count = self.inner.write(bytes)?;
        self.context.record(
            match self.kind {
                IoKind::Content => Counter::WriteBytes,
                IoKind::Manifest => Counter::ManifestWriteBytes,
            },
            count as u64,
        );
        Ok(count)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}
