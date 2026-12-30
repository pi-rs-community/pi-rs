//! One ordered writer for synchronous extension notifications and awaited RPC output.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use serde_json::Value;
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot, watch};

use crate::queue::{BoundedCoalescingQueue, DEFAULT_RPC_QUEUE_MAX_BYTES};
use crate::raw_frame::RpcRequestId;
use crate::schema::RpcEventFrame;
use crate::v1_compat::RpcProtocolMode;

type Completion = oneshot::Sender<Result<(), String>>;
type StdoutFrame = (Vec<u8>, Option<Completion>);

struct Output {
    queue: Arc<BoundedCoalescingQueue>,
    protocol_mode: RpcProtocolMode,
    worker: tokio::task::JoinHandle<()>,
    closed: watch::Receiver<bool>,
}

impl Drop for Output {
    fn drop(&mut self) {
        self.queue.close();
        self.worker.abort();
    }
}

#[derive(Clone)]
pub(crate) struct RpcOutput(Arc<Output>);

pub(crate) struct PreparedRpcWrite(Vec<u8>);

enum Destination {
    Stdout {
        tx: std::sync::mpsc::Sender<StdoutFrame>,
        cancelled: Arc<AtomicBool>,
    },
    Writer(Box<dyn AsyncWrite + Unpin + Send>),
    Channel(mpsc::UnboundedSender<Vec<u8>>),
}

impl Drop for Destination {
    fn drop(&mut self) {
        match self {
            Self::Stdout { cancelled, .. } => {
                cancelled.store(true, Ordering::Relaxed);
            }
            Self::Writer(_) | Self::Channel(_) => {}
        }
    }
}

impl Destination {
    fn stdout() -> Self {
        let (tx, rx) = std::sync::mpsc::channel::<StdoutFrame>();
        let cancelled = Arc::new(AtomicBool::new(false));
        let thread_cancelled = Arc::clone(&cancelled);
        let _ = std::thread::Builder::new()
            .name("pi-rpc-stdout".into())
            .spawn(move || {
                while let Ok((mut bytes, first_ack)) = rx.recv() {
                    let mut acks = Vec::new();
                    if let Some(ack) = first_ack {
                        acks.push(ack);
                    }
                    // Coalesce any immediately queued frames into one stdout write syscall.
                    while let Ok((more, ack)) = rx.try_recv() {
                        bytes.extend_from_slice(&more);
                        if let Some(ack) = ack {
                            acks.push(ack);
                        }
                    }
                    let result = if bytes.is_empty() {
                        Ok(())
                    } else {
                        write_stdout(&bytes, &thread_cancelled).map_err(|error| error.to_string())
                    };
                    let failed = result.is_err();
                    for ack in acks {
                        let _ = ack.send(result.clone());
                    }
                    if failed {
                        break;
                    }
                }
            });
        Self::Stdout { tx, cancelled }
    }

    async fn write(&mut self, bytes: Vec<u8>, wait_ack: bool) -> Result<(), String> {
        match self {
            Self::Stdout { tx, .. } => {
                if wait_ack {
                    let (ack_tx, ack_rx) = oneshot::channel();
                    tx.send((bytes, Some(ack_tx)))
                        .map_err(|_| "RPC output closed".to_string())?;
                    ack_rx.await.map_err(|_| "RPC output closed".to_string())?
                } else {
                    tx.send((bytes, None))
                        .map_err(|_| "RPC output closed".to_string())
                }
            }
            Self::Writer(writer) => async {
                if !bytes.is_empty() {
                    writer.write_all(&bytes).await?;
                }
                writer.flush().await
            }
            .await
            .map_err(|error: std::io::Error| error.to_string()),
            Self::Channel(tx) => {
                if bytes.is_empty() {
                    if tx.is_closed() {
                        Err("RPC output closed".to_string())
                    } else {
                        Ok(())
                    }
                } else {
                    let frame = bytes.strip_suffix(b"\n").unwrap_or(&bytes).to_vec();
                    tx.send(frame).map_err(|_| "RPC output closed".to_string())
                }
            }
        }
    }
}

#[cfg(unix)]
fn write_stdout(bytes: &[u8], cancelled: &AtomicBool) -> std::io::Result<()> {
    write_fd(&std::io::stdout(), bytes, cancelled)
}

#[cfg(not(unix))]
fn write_stdout(bytes: &[u8], _cancelled: &AtomicBool) -> std::io::Result<()> {
    use std::io::Write;
    let mut stdout = std::io::stdout().lock();
    stdout.write_all(bytes)?;
    stdout.flush()
}

#[cfg(unix)]
fn write_fd(
    fd: &impl std::os::fd::AsFd,
    mut bytes: &[u8],
    cancelled: &AtomicBool,
) -> std::io::Result<()> {
    use rustix::event::{PollFd, PollFlags, Timespec, poll};
    use rustix::io::Errno;

    // Node may make stdout nonblocking. Tokio's blocking stdout adapter uses
    // write_all internally, which loses the partial-write offset on EAGAIN.
    // Write directly and retain that offset while waiting for pipe capacity.
    // This runs on the blocking pool and leaves the host's descriptor flags alone.
    while !bytes.is_empty() {
        if cancelled.load(Ordering::Relaxed) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Interrupted,
                "RPC output cancelled",
            ));
        }
        match rustix::io::write(fd, bytes) {
            Ok(0) => return Err(std::io::ErrorKind::WriteZero.into()),
            Ok(written) => bytes = &bytes[written..],
            Err(Errno::INTR) => continue,
            Err(Errno::AGAIN) => {
                let mut ready = [PollFd::new(fd, PollFlags::OUT)];
                // A started blocking task cannot be aborted by Tokio. Recheck
                // cancellation even when the client keeps a full pipe open.
                let timeout = Timespec {
                    tv_sec: 0,
                    tv_nsec: 100_000_000,
                };
                match poll(&mut ready, Some(&timeout)) {
                    Ok(_) | Err(Errno::INTR) => {}
                    Err(error) => return Err(error.into()),
                }
            }
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

/// Async writer over a Unix `OwnedFd` that preserves partial writes across `EAGAIN`
/// when a host runtime (such as Node.js) sets `O_NONBLOCK` on `stdout`, without
/// mutating the descriptor's flags.
#[cfg(unix)]
pub struct NonblockingSafeFdWriter {
    #[allow(clippy::type_complexity)]
    tx: Option<
        std::sync::mpsc::SyncSender<(Vec<u8>, Option<oneshot::Sender<std::io::Result<()>>>)>,
    >,
    pending: Vec<u8>,
    flush_rx: Option<oneshot::Receiver<std::io::Result<()>>>,
    cancelled: Arc<AtomicBool>,
}

#[cfg(unix)]
impl NonblockingSafeFdWriter {
    pub fn new(fd: std::os::fd::OwnedFd) -> Self {
        let (tx, rx) = std::sync::mpsc::sync_channel::<(
            Vec<u8>,
            Option<oneshot::Sender<std::io::Result<()>>>,
        )>(64);
        let cancelled = Arc::new(AtomicBool::new(false));
        let thread_cancelled = Arc::clone(&cancelled);
        let _ = std::thread::Builder::new()
            .name("pi-mux-stdout".into())
            .spawn(move || {
                while let Ok((mut bytes, first_ack)) = rx.recv() {
                    let mut acks = Vec::new();
                    if let Some(ack) = first_ack {
                        acks.push(ack);
                    }
                    while let Ok((more, ack)) = rx.try_recv() {
                        bytes.extend_from_slice(&more);
                        if let Some(ack) = ack {
                            acks.push(ack);
                        }
                    }
                    let result = if bytes.is_empty() {
                        Ok(())
                    } else {
                        write_fd(&fd, &bytes, &thread_cancelled)
                    };
                    let failed = result.is_err();
                    match result {
                        Ok(()) => {
                            for ack in acks {
                                let _ = ack.send(Ok(()));
                            }
                        }
                        Err(err) => {
                            let kind = err.kind();
                            let msg = err.to_string();
                            for ack in acks {
                                let _ = ack.send(Err(std::io::Error::new(kind, msg.clone())));
                            }
                        }
                    }
                    if failed {
                        break;
                    }
                }
            });
        Self {
            tx: Some(tx),
            pending: Vec::new(),
            flush_rx: None,
            cancelled,
        }
    }
}

#[cfg(unix)]
impl Drop for NonblockingSafeFdWriter {
    fn drop(&mut self) {
        self.cancelled.store(true, Ordering::Relaxed);
        self.tx = None;
    }
}

#[cfg(unix)]
impl AsyncWrite for NonblockingSafeFdWriter {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        if self.tx.is_none() {
            return std::task::Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "protocol stdout writer closed",
            )));
        }
        self.pending.extend_from_slice(buf);
        std::task::Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        use std::future::Future;
        use std::pin::Pin;
        use std::task::Poll;

        let this = self.get_mut();
        if this.flush_rx.is_none() {
            let Some(tx) = this.tx.as_ref() else {
                return Poll::Ready(Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "protocol stdout writer closed",
                )));
            };
            let bytes = std::mem::take(&mut this.pending);
            let (ack_tx, ack_rx) = oneshot::channel();
            if tx.send((bytes, Some(ack_tx))).is_err() {
                this.tx = None;
                return Poll::Ready(Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "protocol stdout writer closed",
                )));
            }
            this.flush_rx = Some(ack_rx);
        }

        if let Some(rx) = this.flush_rx.as_mut() {
            match Pin::new(rx).poll(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(Ok(res)) => {
                    this.flush_rx = None;
                    if res.is_err() {
                        this.tx = None;
                    }
                    Poll::Ready(res)
                }
                Poll::Ready(Err(_)) => {
                    this.flush_rx = None;
                    this.tx = None;
                    Poll::Ready(Err(std::io::Error::new(
                        std::io::ErrorKind::BrokenPipe,
                        "protocol stdout writer closed",
                    )))
                }
            }
        } else {
            Poll::Ready(Ok(()))
        }
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::ready!(self.as_mut().poll_flush(cx))?;
        self.tx = None;
        std::task::Poll::Ready(Ok(()))
    }
}

impl RpcOutput {
    pub(crate) fn new_with_mode(protocol_mode: RpcProtocolMode) -> Self {
        Self::with_destination(
            Destination::stdout(),
            DEFAULT_RPC_QUEUE_MAX_BYTES,
            protocol_mode,
        )
    }

    pub(crate) fn with_writer(writer: impl AsyncWrite + Unpin + Send + 'static) -> Self {
        Self::with_writer_and_budget(
            writer,
            DEFAULT_RPC_QUEUE_MAX_BYTES,
            RpcProtocolMode::V1Compat,
        )
    }

    pub(crate) fn with_writer_and_budget(
        writer: impl AsyncWrite + Unpin + Send + 'static,
        max_bytes: usize,
        protocol_mode: RpcProtocolMode,
    ) -> Self {
        Self::with_destination(
            Destination::Writer(Box::new(writer)),
            max_bytes,
            protocol_mode,
        )
    }

    pub(crate) fn with_channel(tx: mpsc::UnboundedSender<Vec<u8>>) -> Self {
        Self::with_destination(
            Destination::Channel(tx),
            DEFAULT_RPC_QUEUE_MAX_BYTES,
            RpcProtocolMode::V1Compat,
        )
    }

    pub(crate) fn protocol_mode(&self) -> RpcProtocolMode {
        self.0.protocol_mode
    }

    fn with_destination(
        mut destination: Destination,
        max_bytes: usize,
        protocol_mode: RpcProtocolMode,
    ) -> Self {
        let queue = Arc::new(BoundedCoalescingQueue::new(max_bytes));
        let worker_queue = Arc::clone(&queue);
        let (closing, closed) = watch::channel(false);
        let coalesce = !matches!(destination, Destination::Channel(_));
        let worker = tokio::spawn(async move {
            while let Some(items) = worker_queue.recv_batch(128).await {
                if !coalesce {
                    let mut failed = false;
                    for item in items {
                        let (bytes, completion) =
                            match item.into_wire_bytes_with_mode(protocol_mode) {
                                Ok(pair) => pair,
                                Err(err) => {
                                    worker_queue.close();
                                    let _ = closing.send(true);
                                    let _ = err;
                                    return;
                                }
                            };
                        let result = destination.write(bytes, completion.is_some()).await;
                        failed = result.is_err();
                        if let Some(completion) = completion {
                            let _ = completion.send(result);
                        }
                        if failed {
                            break;
                        }
                    }
                    if failed {
                        worker_queue.close();
                        break;
                    }
                    continue;
                }
                let mut batch = Vec::new();
                let mut completions = Vec::new();
                for item in items {
                    match item.into_wire_bytes_with_mode(protocol_mode) {
                        Ok((bytes, completion)) => {
                            batch.extend_from_slice(&bytes);
                            if let Some(completion) = completion {
                                completions.push(completion);
                            }
                        }
                        Err(err) => {
                            for completion in completions {
                                let _ = completion.send(Err(err.clone()));
                            }
                            worker_queue.close();
                            let _ = closing.send(true);
                            return;
                        }
                    }
                }
                let wait_ack = !completions.is_empty();
                let result = destination.write(batch, wait_ack).await;
                let failed = result.is_err();
                for completion in completions {
                    let _ = completion.send(result.clone());
                }
                if failed {
                    worker_queue.close();
                    break;
                }
            }
            worker_queue.close();
            let _ = closing.send(true);
        });
        Self(Arc::new(Output {
            queue,
            protocol_mode,
            worker,
            closed,
        }))
    }

    pub(crate) fn prepare(&self, value: Value) -> Result<PreparedRpcWrite, String> {
        let mut encoded = serde_json::to_vec(&value).map_err(|error| error.to_string())?;
        encoded.push(b'\n');
        Ok(PreparedRpcWrite(encoded))
    }

    pub(crate) fn prepare_response(
        &self,
        value: Value,
        id: Option<&RpcRequestId>,
    ) -> Result<PreparedRpcWrite, String> {
        let Some(object) = value.as_object() else {
            return self.prepare(value);
        };
        let Some(command) = object.get("command").and_then(Value::as_str) else {
            return self.prepare(value);
        };
        let Some(success) = object.get("success").and_then(Value::as_bool) else {
            return self.prepare(value);
        };
        let data = object.get("data");
        let error = object.get("error").and_then(Value::as_str);
        // Serialize response JSON directly into one contiguous buffer, skipping redundant
        // RawValue re-parsing and extra byte copies.
        let mut out = Vec::with_capacity(128);
        out.push(b'{');
        if let Some(id) = id {
            out.extend_from_slice(br#""id":"#);
            out.extend_from_slice(id.as_bytes());
            out.push(b',');
        }
        out.extend_from_slice(br#""type":"response","command":"#);
        serde_json::to_writer(&mut out, command).map_err(|e| e.to_string())?;
        out.extend_from_slice(if success {
            br#","success":true"#
        } else {
            br#","success":false"#
        });
        if let Some(data) = data {
            out.extend_from_slice(br#","data":"#);
            serde_json::to_writer(&mut out, data).map_err(|e| e.to_string())?;
        }
        if let Some(error) = error {
            out.extend_from_slice(br#","error":"#);
            serde_json::to_writer(&mut out, error).map_err(|e| e.to_string())?;
        }
        out.extend_from_slice(b"}\n");
        Ok(PreparedRpcWrite(out))
    }

    fn send_prepared(
        &self,
        prepared: PreparedRpcWrite,
        completion: Option<Completion>,
    ) -> Result<(), String> {
        self.0.queue.enqueue_raw_nowait(prepared.0, completion)
    }

    pub(crate) async fn enqueue_v2_event(&self, frame: RpcEventFrame) -> Result<(), String> {
        self.0.queue.enqueue_event(frame).await
    }

    pub(crate) fn enqueue_v2_event_nowait(&self, frame: RpcEventFrame) -> Result<(), String> {
        self.0.queue.enqueue_event_nowait(frame)
    }

    pub(crate) async fn enqueue_raw_bounded(&self, bytes: Vec<u8>) -> Result<(), String> {
        self.0.queue.enqueue_raw(bytes, None).await
    }

    pub(crate) fn enqueue_raw_nowait(&self, bytes: Vec<u8>) -> Result<(), String> {
        self.0.queue.enqueue_raw_nowait(bytes, None)
    }

    pub(crate) async fn emit_raw(&self, bytes: Vec<u8>) -> Result<(), String> {
        let (completion, result) = oneshot::channel();
        self.0.queue.enqueue_raw(bytes, Some(completion)).await?;
        result.await.map_err(|_| "RPC output closed".to_string())?
    }

    fn send(&self, value: Value, completion: Option<Completion>) -> Result<(), String> {
        let prepared = self.prepare(value)?;
        self.send_prepared(prepared, completion)
    }

    pub(crate) async fn closed(&self) {
        let mut closed = self.0.closed.clone();
        while !*closed.borrow_and_update() {
            if closed.changed().await.is_err() {
                break;
            }
        }
    }

    /// Enqueues at the call site, before a following dialog or command response.
    pub(crate) fn enqueue(&self, value: Value) -> Result<(), String> {
        self.send(value, None)
    }

    pub(crate) fn enqueue_response(
        &self,
        value: Value,
        id: Option<&RpcRequestId>,
    ) -> Result<(), String> {
        let prepared = self.prepare_response(value, id)?;
        self.send_prepared(prepared, None)
    }

    pub(crate) async fn emit(&self, value: Value) -> Result<(), String> {
        let prepared = self.prepare(value)?;
        self.emit_prepared(prepared).await
    }

    pub(crate) async fn emit_prepared(&self, prepared: PreparedRpcWrite) -> Result<(), String> {
        let (completion, result) = oneshot::channel();
        self.0
            .queue
            .enqueue_raw(prepared.0, Some(completion))
            .await?;
        result.await.map_err(|_| "RPC output closed".to_string())?
    }

    /// A barrier that drains earlier notifications as well as awaited writes.
    pub(crate) async fn flush(&self) -> Result<(), String> {
        let (completion, result) = oneshot::channel();
        self.0
            .queue
            .enqueue_raw(Vec::new(), Some(completion))
            .await?;
        result.await.map_err(|_| "RPC output closed".to_string())?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use serde_json::json;
    use tokio::io::{AsyncBufReadExt, BufReader};

    #[cfg(unix)]
    #[test]
    fn nonblocking_output_preserves_bytes_after_pipe_backpressure() {
        use std::io::{Read, Write};
        use std::os::unix::net::UnixStream;

        let (mut writer, mut reader) = UnixStream::pair().unwrap();
        writer.set_nonblocking(true).unwrap();
        let padding = [b' '; 8192];
        let mut padding_len = 0;
        loop {
            match writer.write(&padding) {
                Ok(count) => padding_len += count,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(error) => panic!("filling output buffer: {error}"),
            }
        }
        let expected = serde_json::to_vec(&json!({"catalog":"skill".repeat(512 * 1024)})).unwrap();
        let bytes = expected.clone();
        let writing =
            std::thread::spawn(move || write_fd(&writer, &bytes, &AtomicBool::new(false)));
        let mut received = Vec::new();
        reader.read_to_end(&mut received).unwrap();
        writing.join().unwrap().unwrap();
        assert_eq!(&received[..padding_len], vec![b' '; padding_len]);
        assert_eq!(&received[padding_len..], expected);
    }

    #[cfg(unix)]
    #[test]
    fn disconnected_descriptor_returns_an_error() {
        let (writer, reader) = std::os::unix::net::UnixStream::pair().unwrap();
        writer.set_nonblocking(true).unwrap();
        drop(reader);
        assert_eq!(
            write_fd(&writer, b"closed", &AtomicBool::new(false))
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::BrokenPipe,
        );
    }

    #[cfg(unix)]
    #[test]
    fn cancelling_backpressured_output_releases_the_blocking_task() {
        use std::io::Write;
        use std::os::unix::net::UnixStream;
        use std::time::Duration;

        let (mut writer, _reader) = UnixStream::pair().unwrap();
        writer.set_nonblocking(true).unwrap();
        while writer.write(&[b' '; 8192]).is_ok() {}
        let cancelled = Arc::new(AtomicBool::new(false));
        let worker_cancelled = Arc::clone(&cancelled);
        let (finished, result) = std::sync::mpsc::channel();
        let writing = std::thread::spawn(move || {
            finished
                .send(write_fd(&writer, b"pending", &worker_cancelled))
                .unwrap();
        });
        assert!(result.recv_timeout(Duration::from_millis(20)).is_err());
        cancelled.store(true, Ordering::Relaxed);
        assert_eq!(
            result
                .recv_timeout(Duration::from_secs(1))
                .unwrap()
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::Interrupted,
        );
        writing.join().unwrap();
    }

    #[tokio::test]
    async fn notifications_precede_responses_and_flush_drains_the_tail() {
        let (writer, reader) = tokio::io::duplex(4096);
        let output = RpcOutput::with_writer(writer);
        output.enqueue(json!({"message":"startup"})).unwrap();
        output.emit(json!({"message":"question"})).await.unwrap();
        output.enqueue(json!({"message":"shutdown"})).unwrap();
        output.flush().await.unwrap();
        drop(output);
        let mut lines = BufReader::new(reader).lines();
        for expected in ["startup", "question", "shutdown"] {
            let record: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(record["message"], expected);
        }
        assert!(lines.next_line().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn disconnected_output_releases_waiting_writes() {
        let (writer, reader) = tokio::io::duplex(16);
        drop(reader);
        let output = RpcOutput::with_writer(writer);
        assert!(output.emit(json!({"message":"closed"})).await.is_err());
        assert!(output.flush().await.is_err());
        assert!(output.enqueue(json!({"message":"closed"})).is_err());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn nonblocking_safe_fd_writer_streams_large_payload_over_nonblocking_fd() {
        use std::io::Read;
        use std::os::fd::OwnedFd;
        use std::os::unix::net::UnixStream;

        let (writer, mut reader) = UnixStream::pair().unwrap();
        writer.set_nonblocking(true).unwrap();
        let fd: OwnedFd = writer.into();
        let mut async_writer = NonblockingSafeFdWriter::new(fd);

        let expected = format!("{{\"payload\":\"{}\"}}\n", "a".repeat(512 * 1024)).into_bytes();
        let read_handle = std::thread::spawn(move || {
            let mut buf = Vec::new();
            reader.read_to_end(&mut buf).unwrap();
            buf
        });

        async_writer.write_all(&expected).await.unwrap();
        async_writer.flush().await.unwrap();
        async_writer.shutdown().await.unwrap();
        drop(async_writer);

        let received = read_handle.join().unwrap();
        assert_eq!(received.len(), expected.len());
        assert_eq!(received, expected);
    }
}
