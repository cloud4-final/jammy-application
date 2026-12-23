use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use aws_sdk_s3::primitives::{ByteStream, SdkBody};
use bytes::{Bytes, BytesMut};
use futures::stream;
use http_body::{Body, Frame, SizeHint};
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::time::Instant;

pub const RESPONSE_TIMEOUT: Duration = Duration::from_secs(60);
const CHUNK: usize = 128 << 10;

#[derive(Clone, Debug)]
pub enum Source {
    Bytes(Bytes),
    File(PathBuf),
}

#[derive(Clone)]
pub struct Progress(Arc<Mutex<Instant>>);

impl Progress {
    pub fn new() -> Self {
        Self(Arc::new(Mutex::new(Instant::now())))
    }

    fn touch(&self) {
        *self.0.lock().expect("progress lock") = Instant::now();
    }

    pub async fn stalled(&self) {
        loop {
            let deadline = *self.0.lock().expect("progress lock") + RESPONSE_TIMEOUT;
            if Instant::now() >= deadline {
                return;
            }
            tokio::time::sleep_until(deadline).await;
        }
    }
}

impl Default for Progress {
    fn default() -> Self {
        Self::new()
    }
}

struct Sized<S> {
    chunks: S,
    left: u64,
}

impl<S> Body for Sized<S>
where
    S: futures::Stream<Item = std::io::Result<Bytes>> + Unpin,
{
    type Data = Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<std::io::Result<Frame<Bytes>>>> {
        let next = futures::ready!(stream::StreamExt::poll_next_unpin(
            &mut self.chunks,
            context
        ));
        if let Some(Ok(chunk)) = &next {
            self.left = self.left.saturating_sub(chunk.len() as u64);
        }
        std::task::Poll::Ready(next.map(|chunk| chunk.map(Frame::data)))
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.left)
    }

    fn is_end_stream(&self) -> bool {
        self.left == 0
    }
}

enum Reader {
    Bytes(Bytes),
    File(File),
}

struct State {
    reader: Reader,
    left: u64,
    sent: u64,
    started: Option<Instant>,
}

async fn next(state: &mut State) -> std::io::Result<Bytes> {
    let length = state.left.min(CHUNK as u64) as usize;
    let chunk = match &mut state.reader {
        Reader::Bytes(bytes) => bytes.split_to(length),
        Reader::File(file) => {
            let mut chunk = BytesMut::with_capacity(length);
            while chunk.len() < length {
                let missing = (length - chunk.len()) as u64;
                if (&mut *file).take(missing).read_buf(&mut chunk).await? == 0 {
                    return Err(std::io::ErrorKind::UnexpectedEof.into());
                }
            }
            chunk.freeze()
        }
    };
    state.left -= length as u64;
    state.sent += length as u64;
    Ok(chunk)
}

pub async fn body(
    source: &Source,
    offset: u64,
    length: u64,
    limit: u64,
    progress: Progress,
) -> std::io::Result<ByteStream> {
    let reader = match source {
        Source::Bytes(bytes) => {
            Reader::Bytes(bytes.slice(offset as usize..(offset + length) as usize))
        }
        Source::File(path) => {
            let mut file = File::open(path).await?;
            file.seek(std::io::SeekFrom::Start(offset)).await?;
            Reader::File(file)
        }
    };
    let state = State {
        reader,
        left: length,
        sent: 0,
        started: None,
    };
    let chunks = stream::try_unfold((state, progress), move |(mut state, progress)| async move {
        progress.touch();
        if state.left == 0 {
            return Ok(None);
        }
        let started = *state.started.get_or_insert_with(Instant::now);
        let chunk = next(&mut state).await?;
        if limit > 0 {
            let due = Duration::from_secs_f64(state.sent as f64 / limit as f64);
            tokio::time::sleep_until(started + due).await;
            progress.touch();
        }
        Ok(Some((chunk, (state, progress))))
    });
    let body = Sized {
        chunks: Box::pin(chunks),
        left: length,
    };
    Ok(ByteStream::new(SdkBody::from_body_1_x(SyncBody(
        Mutex::new(body),
    ))))
}

struct SyncBody<B>(Mutex<B>);

impl<B: Body + Unpin> Body for SyncBody<B> {
    type Data = B::Data;
    type Error = B::Error;

    fn poll_frame(
        self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<Frame<B::Data>, B::Error>>> {
        let body = self.get_mut().0.get_mut().expect("body lock");
        std::pin::Pin::new(body).poll_frame(context)
    }

    fn size_hint(&self) -> SizeHint {
        self.0.lock().expect("body lock").size_hint()
    }

    fn is_end_stream(&self) -> bool {
        self.0.lock().expect("body lock").is_end_stream()
    }
}
