//! The connections of a listener others can reach. They are bounded, and one
//! that says nothing is closed, so that strangers holding connections open
//! take neither the listener for good nor the files the node itself needs.
use axum::serve::Listener;
use std::{
    io,
    net::SocketAddr,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, ready},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpStream},
    sync::{OwnedSemaphorePermit, Semaphore},
    time::{Instant, Sleep, sleep},
};

/// Longer than any answer takes; an event stream says something sooner.
const SILENCE: Duration = Duration::from_secs(75);

pub struct Bounded {
    listener: TcpListener,
    slots: Arc<Semaphore>,
    silence: Duration,
}
impl Bounded {
    pub fn new(listener: TcpListener, connections: usize) -> Self {
        Self {
            listener,
            slots: Arc::new(Semaphore::new(connections)),
            silence: SILENCE,
        }
    }
}
impl Listener for Bounded {
    type Io = Connection;
    type Addr = SocketAddr;
    async fn accept(&mut self) -> (Connection, SocketAddr) {
        // Those past the bound wait with the system.
        let slot = self.slots.clone().acquire_owned().await;
        let (stream, address) = Listener::accept(&mut self.listener).await;
        let connection = Connection {
            stream,
            silence: self.silence,
            closes: Box::pin(sleep(self.silence)),
            _slot: slot.expect("never closed"),
        };
        (connection, address)
    }
    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }
}
pub struct Connection {
    stream: TcpStream,
    silence: Duration,
    closes: Pin<Box<Sleep>>,
    _slot: OwnedSemaphorePermit,
}
impl Connection {
    /// What the stream answered, or an error once it has been silent too long.
    fn heard<T>(
        &mut self,
        context: &mut Context<'_>,
        answer: Poll<io::Result<T>>,
    ) -> Poll<io::Result<T>> {
        if answer.is_ready() {
            let closes = Instant::now() + self.silence;
            self.closes.as_mut().reset(closes);
            return answer;
        }
        ready!(self.closes.as_mut().poll(context));
        Poll::Ready(Err(io::ErrorKind::TimedOut.into()))
    }
}
impl AsyncRead for Connection {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let answer = Pin::new(&mut self.stream).poll_read(context, buffer);
        self.heard(context, answer)
    }
}
impl AsyncWrite for Connection {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let answer = Pin::new(&mut self.stream).poll_write(context, bytes);
        self.heard(context, answer)
    }
    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        slices: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let answer = Pin::new(&mut self.stream).poll_write_vectored(context, slices);
        self.heard(context, answer)
    }
    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }
    fn poll_flush(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(context)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(context)
    }
}

/// Allows the process as many open files as the system lets it have, up to
/// what a node with many chains and connections uses, and says how many that
/// is. macOS gives 256 unasked.
pub fn raise_open_files() -> usize {
    const WANTED: u32 = 10_240;
    #[cfg(unix)]
    {
        let wanted = libc::rlim_t::from(WANTED);
        let mut limit = libc::rlimit {
            rlim_cur: wanted,
            rlim_max: 0,
        };
        // SAFETY: each call only reads or writes the struct it is given.
        unsafe {
            if libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) == 0 && limit.rlim_cur < wanted {
                let held = limit.rlim_cur;
                limit.rlim_cur = limit.rlim_max.min(wanted);
                if libc::setrlimit(libc::RLIMIT_NOFILE, &limit) != 0 {
                    limit.rlim_cur = held;
                }
            }
        }
        limit.rlim_cur.min(wanted) as usize
    }
    #[cfg(not(unix))]
    {
        WANTED as usize
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    #[tokio::test]
    async fn silent_connections_do_not_keep_others_out() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut listener = Bounded::new(listener, 2);
        listener.silence = Duration::from_millis(600);
        let address = listener.local_addr().unwrap();
        let app = axum::Router::new().fallback(|| async { "here" });
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let connect = || TcpStream::connect(address);
        let ask = |mut stream: TcpStream| async move {
            let request = b"GET / HTTP/1.1\r\nHost: l\r\nConnection: close\r\n\r\n";
            stream.write_all(request).await.unwrap();
            let mut answer = String::new();
            stream.read_to_string(&mut answer).await.unwrap();
            answer
        };
        let silent = [connect().await.unwrap(), connect().await.unwrap()];
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut waiting = tokio::spawn(ask(connect().await.unwrap()));
        let early = tokio::time::timeout(Duration::from_millis(200), &mut waiting).await;
        assert!(early.is_err(), "no more than two at a time");
        let answer = tokio::time::timeout(Duration::from_secs(5), waiting).await;
        assert!(answer.unwrap().unwrap().ends_with("here"));
        drop(silent);
    }
}
