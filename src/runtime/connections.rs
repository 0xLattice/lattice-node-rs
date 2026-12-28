//! The connections of a listener others can reach. They are bounded, and each
//! has a while to ask in, so that strangers holding connections open take
//! neither the listener for good nor the files the node itself needs. While
//! there is no room for more, each is closed once it has an answer. How
//! long an answer takes is not bounded here, only how long none of it is taken.
use axum::{
    Router,
    http::{HeaderValue, header::CONNECTION},
    middleware::map_response,
    response::Response,
};
use hyper::server::conn::http1;
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    server::graceful::GracefulShutdown,
    service::TowerToHyperService,
};
use std::{
    future::Future,
    io,
    pin::{Pin, pin},
    sync::Arc,
    task::{Context, Poll, ready},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
    time::{Sleep, sleep},
};

/// For a request's head to come whole, from the connection's start or the
/// answer before it.
const ASKING: Duration = Duration::from_secs(15);
/// For a client to take any more of its answer.
const TAKING: Duration = Duration::from_secs(75);

/// Serves `app` until `stopped`, and then the requests under way.
pub async fn serve(
    listener: TcpListener,
    app: Router,
    connections: usize,
    stopped: impl Future<Output = ()>,
) -> io::Result<()> {
    serve_within(listener, app, connections, stopped, ASKING).await
}
async fn serve_within(
    listener: TcpListener,
    app: Router,
    connections: usize,
    stopped: impl Future<Output = ()>,
    asking: Duration,
) -> io::Result<()> {
    let slots = Arc::new(Semaphore::new(connections));
    let room = slots.clone();
    let app = app.layer(map_response(move |mut answer: Response| {
        if room.available_permits() == 0 {
            let headers = answer.headers_mut();
            headers.insert(CONNECTION, HeaderValue::from_static("close"));
        }
        std::future::ready(answer)
    }));
    let under_way = GracefulShutdown::new();
    let mut stopped = pin!(stopped);
    loop {
        let accepted = async {
            // Those past the bound wait with the system.
            let slot = slots.clone().acquire_owned().await;
            (listener.accept().await, slot)
        };
        let (accepted, slot) = tokio::select! {
            accepted = accepted => accepted,
            () = &mut stopped => break,
        };
        let stream = match accepted {
            Ok((stream, _)) => stream,
            Err(_) => {
                // One that went away, or no file left for it: not for long.
                sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        let connection = http1::Builder::new()
            .timer(TokioTimer::new())
            .header_read_timeout(asking)
            .serve_connection(
                TokioIo::new(Connection {
                    stream,
                    stalled: None,
                }),
                TowerToHyperService::new(app.clone()),
            );
        let connection = under_way.watch(connection);
        tokio::spawn(async move {
            let _slot = slot;
            let _ = connection.await;
        });
    }
    drop(listener);
    under_way.shutdown().await;
    Ok(())
}

/// Ends once its client has taken nothing for too long.
struct Connection {
    stream: TcpStream,
    stalled: Option<Pin<Box<Sleep>>>,
}
impl Connection {
    fn taken(
        &mut self,
        context: &mut Context<'_>,
        answer: Poll<io::Result<usize>>,
    ) -> Poll<io::Result<usize>> {
        if answer.is_ready() {
            self.stalled = None;
            return answer;
        }
        let stalled = self.stalled.get_or_insert_with(|| Box::pin(sleep(TAKING)));
        ready!(stalled.as_mut().poll(context));
        Poll::Ready(Err(io::ErrorKind::TimedOut.into()))
    }
}
impl AsyncRead for Connection {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(context, buffer)
    }
}
impl AsyncWrite for Connection {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let answer = Pin::new(&mut self.stream).poll_write(context, bytes);
        self.taken(context, answer)
    }
    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        slices: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let answer = Pin::new(&mut self.stream).poll_write_vectored(context, slices);
        self.taken(context, answer)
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
    const SHORT: Duration = Duration::from_millis(500);
    async fn listening(connections: usize) -> std::net::SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let app = Router::new().fallback(|request: axum::extract::Request| async move {
            if request.uri().path() == "/slow" {
                sleep(SHORT * 3).await;
            }
            "here"
        });
        let never = std::future::pending();
        tokio::spawn(serve_within(listener, app, connections, never, SHORT));
        address
    }
    async fn ask(stream: &mut TcpStream, path: &str) -> String {
        let request = format!("GET {path} HTTP/1.1\r\nHost: l\r\n\r\n");
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut answer = vec![0; 1024];
        let length = stream.read(&mut answer).await.unwrap();
        String::from_utf8_lossy(&answer[..length]).into_owned()
    }
    #[tokio::test]
    async fn connections_that_ask_nothing_do_not_keep_others_out() {
        let address = listening(2).await;
        for _ in 0..2 {
            let mut dripping = TcpStream::connect(address).await.unwrap();
            tokio::spawn(async move {
                while dripping.write_all(b"G").await.is_ok() {
                    sleep(SHORT / 5).await;
                }
            });
        }
        sleep(SHORT / 5).await;
        let mut third = TcpStream::connect(address).await.unwrap();
        let mut waiting = Box::pin(ask(&mut third, "/"));
        let early = tokio::time::timeout(SHORT / 5, &mut waiting).await;
        assert!(early.is_err(), "no more than two at a time");
        let answer = tokio::time::timeout(SHORT * 10, waiting).await;
        assert!(answer.unwrap().ends_with("here"));
    }
    #[tokio::test]
    async fn one_that_keeps_asking_makes_room_for_others() {
        let address = listening(1).await;
        let mut asking = TcpStream::connect(address).await.unwrap();
        assert!(ask(&mut asking, "/").await.ends_with("here"));
        let mut other = TcpStream::connect(address).await.unwrap();
        let waiting = tokio::spawn(async move { ask(&mut other, "/").await });
        for _ in 0..20 {
            let request = b"GET / HTTP/1.1\r\nHost: l\r\n\r\n";
            let _ = asking.write_all(request).await;
            sleep(SHORT / 5).await;
        }
        assert!(waiting.is_finished(), "while the first still asks");
        assert!(waiting.await.unwrap().ends_with("here"));
    }
    #[tokio::test]
    async fn an_answer_may_take_longer_than_asking_may() {
        let address = listening(1).await;
        let mut stream = TcpStream::connect(address).await.unwrap();
        assert!(ask(&mut stream, "/slow").await.ends_with("here"));
    }
}
