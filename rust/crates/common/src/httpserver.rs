use std::error::Error as _;
use std::io::{Error, ErrorKind};
use std::mem::MaybeUninit;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use anyhow::Result;
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::ConnectInfo;
use bytes::Bytes;
use http::{Method, Request};
use http_body_util::LengthLimitError;
use hyper::body::Incoming;
use hyper::rt::{Read, ReadBufCursor, Write};
use hyper::server::conn::http1::Builder;
use hyper::service::{Service, service_fn};
use hyper_util::rt::TokioIo;
use hyper_util::server::graceful::GracefulShutdown;
use hyper_util::service::TowerToHyperService;
use percent_encoding::percent_decode_str;
use tokio::io::{AsyncRead, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{Sleep, sleep};
use tokio_util::sync::CancellationToken;

const ACCEPT_RETRY: Duration = Duration::from_millis(50);
const LINGER: Duration = Duration::from_millis(500);

const HEADER: u8 = 0;
const HANDLING: u8 = 1;
const IDLE: u8 = 2;

#[derive(Clone, Copy)]
pub struct Limits {
    pub header: Duration,
    pub idle: Duration,
}

pub enum BodyError {
    TooLarge,
    Interrupted,
}

pub async fn read_body(
    body: Body,
    limit: usize,
    timeout: Duration,
) -> std::result::Result<Bytes, BodyError> {
    match tokio::time::timeout(timeout, to_bytes(body, limit)).await {
        Ok(Ok(data)) => Ok(data),
        Ok(Err(error))
            if error
                .source()
                .is_some_and(|source| source.is::<LengthLimitError>()) =>
        {
            Err(BodyError::TooLarge)
        }
        _ => Err(BodyError::Interrupted),
    }
}

pub fn decode_path(raw: &str) -> Option<Vec<u8>> {
    let bytes = raw.as_bytes();
    let valid = |index: usize| {
        let digits = bytes.get(index + 1..index + 3);
        digits.is_some_and(|digits| digits.iter().all(u8::is_ascii_hexdigit))
    };
    let escapes = bytes.iter().enumerate().filter(|(_, byte)| **byte == b'%');
    escapes
        .map(|(index, _)| index)
        .all(valid)
        .then(|| percent_decode_str(raw).collect())
}

pub fn method_label(method: &Method) -> &str {
    match method.as_str() {
        known @ ("GET" | "HEAD" | "POST" | "PUT" | "PATCH" | "DELETE" | "OPTIONS" | "CONNECT"
        | "TRACE") => known,
        _ => "_OTHER",
    }
}

struct Timed {
    stream: TokioIo<TcpStream>,
    limits: Limits,
    phase: Arc<AtomicU8>,
    deadline: Option<(u8, Pin<Box<Sleep>>)>,
    linger: Option<Pin<Box<Sleep>>>,
}

impl Timed {
    fn poll_deadline(&mut self, context: &mut Context<'_>) -> Poll<()> {
        let phase = self.phase.load(Ordering::Acquire);
        let limit = match phase {
            HEADER => self.limits.header,
            IDLE => self.limits.idle,
            _ => {
                self.deadline = None;
                return Poll::Pending;
            }
        };
        let deadline = match &mut self.deadline {
            Some((armed, deadline)) if *armed == phase => deadline,
            slot => &mut slot.insert((phase, Box::pin(sleep(limit)))).1,
        };
        deadline.as_mut().poll(context)
    }

    fn progress<T>(
        &mut self,
        context: &mut Context<'_>,
        written: Poll<std::io::Result<T>>,
    ) -> Poll<std::io::Result<T>> {
        if written.is_ready() {
            self.deadline = None;
            context.waker().wake_by_ref();
            return written;
        }
        ready!(self.poll_deadline(context));
        Poll::Ready(Err(Error::new(
            ErrorKind::TimedOut,
            "response write deadline exceeded",
        )))
    }

    fn poll_discard(&mut self, context: &mut Context<'_>) -> Poll<()> {
        let mut scratch = [MaybeUninit::uninit(); 16 * 1024];
        loop {
            let mut buffer = ReadBuf::uninit(&mut scratch);
            let stream = Pin::new(self.stream.inner_mut());
            let result = ready!(AsyncRead::poll_read(stream, context, &mut buffer));
            if result.is_err() || buffer.filled().is_empty() {
                return Poll::Ready(());
            }
        }
    }
}

impl Read for Timed {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: ReadBufCursor<'_>,
    ) -> Poll<std::io::Result<()>> {
        if let Poll::Ready(result) = Pin::new(&mut self.stream).poll_read(context, buffer) {
            let _ = self
                .phase
                .compare_exchange(IDLE, HEADER, Ordering::AcqRel, Ordering::Acquire);
            if self.poll_deadline(context).is_pending() {
                return Poll::Ready(result);
            }
        }
        ready!(self.poll_deadline(context));
        Poll::Ready(Err(Error::new(
            ErrorKind::TimedOut,
            "request header deadline exceeded",
        )))
    }
}

impl Write for Timed {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let written = Pin::new(&mut self.stream).poll_write(context, data);
        self.progress(context, written)
    }

    fn poll_flush(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(context)
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        if self.linger.is_none() {
            ready!(Pin::new(&mut self.stream).poll_shutdown(context))?;
            self.linger = Some(Box::pin(sleep(LINGER)));
        }
        if self.poll_discard(context).is_ready() {
            return Poll::Ready(Ok(()));
        }
        let linger = self.linger.as_mut().expect("linger is armed");
        linger.as_mut().poll(context).map(Ok)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        data: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        let written = Pin::new(&mut self.stream).poll_write_vectored(context, data);
        self.progress(context, written)
    }
}

pub async fn serve(
    listener: TcpListener,
    router: Router,
    limits: Limits,
    stop: CancellationToken,
    drain: Duration,
) -> Result<()> {
    let mut builder = Builder::new();
    builder.header_read_timeout(None);
    let connections = GracefulShutdown::new();
    loop {
        let (stream, peer) = tokio::select! {
            () = stop.cancelled() => break,
            accepted = listener.accept() => match accepted {
                Ok(accepted) => accepted,
                Err(error) => {
                    tracing::warn!(target: "jammy", error = %error, "accept failed");
                    tokio::time::sleep(ACCEPT_RETRY).await;
                    continue;
                }
            },
        };
        let _ = stream.set_nodelay(true);
        let phase = Arc::new(AtomicU8::new(HEADER));
        let timed = Timed {
            stream: TokioIo::new(stream),
            limits,
            phase: phase.clone(),
            deadline: None,
            linger: None,
        };
        let service = TowerToHyperService::new(router.clone());
        let service = service_fn(move |mut request: Request<Incoming>| {
            request.extensions_mut().insert(ConnectInfo(peer));
            phase.store(HANDLING, Ordering::Release);
            let (phase, response) = (phase.clone(), service.call(request));
            async move {
                let response = response.await;
                phase.store(IDLE, Ordering::Release);
                response
            }
        });
        let connection = connections.watch(builder.serve_connection(timed, service));
        tokio::spawn(async move {
            if let Err(error) = connection.await {
                tracing::debug!(target: "jammy", error = %error, "connection closed");
            }
        });
    }
    drop(listener);
    tokio::time::timeout(drain, connections.shutdown())
        .await
        .map_err(|_| anyhow::anyhow!("HTTP drain deadline exceeded"))
}

#[cfg(test)]
mod tests {
    use axum::routing::get;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::time::Instant;

    use super::*;

    const LIMITS: Limits = Limits {
        header: Duration::from_millis(200),
        idle: Duration::from_millis(800),
    };

    async fn start() -> (
        TcpStream,
        CancellationToken,
        tokio::task::JoinHandle<Result<()>>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let slow = get(|| async {
            sleep(Duration::from_millis(1200)).await;
            "slow"
        });
        let early = || async {
            (
                http::StatusCode::PAYLOAD_TOO_LARGE,
                [(http::header::CONNECTION, "close")],
            )
        };
        let router = Router::new()
            .route("/", get(|| async { "ok" }))
            .route("/early", axum::routing::post(early))
            .route("/slow", slow);
        let stop = CancellationToken::new();
        let drain = Duration::from_secs(5);
        let served = tokio::spawn(serve(listener, router, LIMITS, stop.clone(), drain));
        (TcpStream::connect(address).await.unwrap(), stop, served)
    }

    async fn request(stream: &mut TcpStream, path: &str) -> String {
        let head = format!("GET {path} HTTP/1.1\r\nhost: test\r\n\r\n");
        stream.write_all(head.as_bytes()).await.unwrap();
        let mut buffer = [0; 1024];
        let count = stream.read(&mut buffer).await.unwrap();
        String::from_utf8_lossy(&buffer[..count]).into_owned()
    }

    async fn closed_after(stream: &mut TcpStream) -> Duration {
        let started = Instant::now();
        let _ = stream.read_to_end(&mut Vec::new()).await;
        started.elapsed()
    }

    fn near(elapsed: Duration, limit: Duration) -> bool {
        elapsed + Duration::from_millis(50) >= limit && elapsed < limit + Duration::from_millis(300)
    }

    #[tokio::test]
    async fn closes_partial_headers_and_idle_connections() {
        let (mut partial, _stop, _served) = start().await;
        partial.write_all(b"GET / HTTP/1.1\r\nho").await.unwrap();
        let elapsed = closed_after(&mut partial).await;
        assert!(near(elapsed, LIMITS.header), "{elapsed:?}");

        let (mut idle, _stop, _served) = start().await;
        for _ in 0..2 {
            assert!(request(&mut idle, "/").await.ends_with("ok"));
            sleep(Duration::from_millis(400)).await;
        }
        let elapsed = closed_after(&mut idle).await + Duration::from_millis(400);
        assert!(near(elapsed, LIMITS.idle), "{elapsed:?}");

        let (mut late, _stop, _served) = start().await;
        assert!(request(&mut late, "/").await.ends_with("ok"));
        late.write_all(b"GET / HT").await.unwrap();
        let elapsed = closed_after(&mut late).await;
        assert!(near(elapsed, LIMITS.header), "{elapsed:?}");
    }

    #[tokio::test]
    async fn early_response_survives_an_unread_body() {
        for _ in 0..20 {
            let (mut stream, _stop, _served) = start().await;
            let (mut reader, mut writer) = stream.split();
            let upload = async {
                let head = b"POST /early HTTP/1.1\r\nhost: test\r\ncontent-length: 8388608\r\n\r\n";
                writer.write_all(head).await?;
                writer.write_all(&vec![0; 8 << 20]).await
            };
            let mut response = String::new();
            let (sent, received) = tokio::join!(upload, reader.read_to_string(&mut response));
            sent.unwrap();
            received.unwrap();
            assert!(response.starts_with("HTTP/1.1 413"), "{response}");
        }
    }

    #[tokio::test]
    async fn finishes_a_slow_request_while_draining() {
        let (mut stream, stop, served) = start().await;
        let canceled = async {
            sleep(Duration::from_millis(100)).await;
            stop.cancel();
        };
        let (response, ()) = tokio::join!(request(&mut stream, "/slow"), canceled);
        assert!(response.ends_with("slow"), "{response}");
        served.await.unwrap().unwrap();
    }
}
