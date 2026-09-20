use super::Result;
use std::{
    io,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    time::Instant,
};

pub const MAX_REQUESTS: usize = 20;
pub const MAX_BYTES: usize = 2 * 1024 * 1024;
pub const MAX_SECONDS: u64 = 300;

#[derive(Default)]
struct Counts {
    requests: usize,
    bytes: usize,
}
pub struct Budget {
    counts: Mutex<Counts>,
    pub started: Instant,
}
impl Budget {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            counts: Mutex::new(Counts::default()),
            started: Instant::now(),
        })
    }
    pub fn admit(&self) -> Result<()> {
        let mut counts = self.counts.lock().map_err(|_| "budget_lock")?;
        if self.started.elapsed() >= Duration::from_secs(MAX_SECONDS - 30)
            || counts.requests == MAX_REQUESTS
        {
            return Err("request_or_time_budget");
        }
        counts.requests += 1;
        Ok(())
    }
    pub fn deadline(&self) -> Instant {
        self.started + Duration::from_secs(MAX_SECONDS - 30)
    }
    pub fn cleanup_deadline(&self) -> Instant {
        self.started + Duration::from_secs(MAX_SECONDS)
    }
    pub fn snapshot(&self) -> (usize, usize) {
        let counts = self.counts.lock().expect("budget mutex");
        (counts.requests, counts.bytes)
    }
}

/// Counts both directions below target TLS. Loopback SOCKS/control and the
/// engine's outer Trojan framing are separate from this target-stream budget.
pub struct Metered<T> {
    inner: T,
    budget: Arc<Budget>,
}
impl<T> Metered<T> {
    pub fn new(inner: T, budget: Arc<Budget>) -> Self {
        Self { inner, budget }
    }
}
impl<T: AsyncRead + Unpin> AsyncRead for Metered<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        output: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if output.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        let budget = self.budget.clone();
        let mut counts = budget.counts.lock().expect("budget mutex");
        let remaining = MAX_BYTES.saturating_sub(counts.bytes);
        if remaining == 0 || Instant::now() >= budget.deadline() {
            return Poll::Ready(Err(io::Error::other("route matrix byte/time budget")));
        }
        let size = output.remaining().min(remaining);
        let mut limited = ReadBuf::new(output.initialize_unfilled_to(size));
        match Pin::new(&mut self.inner).poll_read(cx, &mut limited) {
            Poll::Ready(Ok(())) => {
                let read = limited.filled().len();
                output.advance(read);
                counts.bytes += read;
                Poll::Ready(Ok(()))
            }
            other => other,
        }
    }
}
impl<T: AsyncWrite + Unpin> AsyncWrite for Metered<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        input: &[u8],
    ) -> Poll<io::Result<usize>> {
        let budget = self.budget.clone();
        let mut counts = budget.counts.lock().expect("budget mutex");
        let remaining = MAX_BYTES.saturating_sub(counts.bytes);
        if remaining == 0 || Instant::now() >= budget.deadline() {
            return Poll::Ready(Err(io::Error::other("route matrix byte/time budget")));
        }
        match Pin::new(&mut self.inner).poll_write(cx, &input[..input.len().min(remaining)]) {
            Poll::Ready(Ok(written)) => {
                counts.bytes += written;
                Poll::Ready(Ok(written))
            }
            other => other,
        }
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}
