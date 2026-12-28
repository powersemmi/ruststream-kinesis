//! A forwarder in front of the stand that a test can cut, or tell to refuse an operation.

use std::collections::BTreeMap;
use std::io;
use std::sync::{Arc, Mutex, MutexGuard};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::{JoinHandle, JoinSet};

/// What the proxy does to the calls of one operation.
#[derive(Clone, Copy)]
enum Fault {
    /// Refuses every call with this error, until the fault is lifted.
    Refuse(&'static str),
    /// Fails one call inside the service.
    Once,
}

#[derive(Default)]
struct Faults {
    ops: Mutex<BTreeMap<&'static str, Fault>>,
    /// The connections are cut, and new ones are dropped.
    down: watch::Sender<bool>,
    /// The connections dropped while cut: a client that came back and found nobody.
    turned_away: watch::Sender<usize>,
}

impl Faults {
    fn ops(&self) -> MutexGuard<'_, BTreeMap<&'static str, Fault>> {
        self.ops.lock().expect("the faults are not poisoned")
    }

    /// The answer to make up for a call of `op`, if it is to fail.
    fn answer(&self, op: &str) -> Option<String> {
        let mut ops = self.ops();
        let (&key, &fault) = ops.iter().find(|(key, _)| **key == op)?;
        let (status, error) = match fault {
            Fault::Refuse(error) => ("400 Bad Request", error),
            Fault::Once => {
                ops.remove(key);
                ("500 Internal Server Error", "InternalFailureException")
            }
        };
        drop(ops);
        let body = format!(r#"{{"__type":"{error}","message":"refused by the test"}}"#);
        Some(format!(
            "HTTP/1.1 {status}\r\ncontent-type: application/x-amz-json-1.1\r\n\
             content-length: {}\r\n\r\n{body}",
            body.len()
        ))
    }
}

/// The proxy, which stops with the test that holds it.
pub(crate) struct Proxy {
    pub(crate) endpoint: String,
    faults: Arc<Faults>,
    accepting: JoinHandle<()>,
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.accepting.abort();
    }
}

impl Proxy {
    /// Listens on a port of its own and forwards to `upstream`, an `http://host:port` URL.
    pub(crate) async fn start(upstream: &str) -> Self {
        let upstream: Arc<str> = upstream
            .trim_start_matches("http://")
            .trim_end_matches('/')
            .into();
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("a free port");
        let endpoint = format!("http://{}", listener.local_addr().expect("an address"));
        let faults = Arc::new(Faults::default());
        let shared = Arc::clone(&faults);
        let accepting = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            while let Ok((client, _)) = listener.accept().await {
                if *shared.down.borrow() {
                    shared.turned_away.send_modify(|count| *count += 1);
                    continue;
                }
                let faults = Arc::clone(&shared);
                let upstream = Arc::clone(&upstream);
                connections.spawn(async move {
                    let mut down = faults.down.subscribe();
                    tokio::select! {
                        _ = down.wait_for(|down| *down) => {}
                        _ = forward(client, &upstream, &faults) => {}
                    }
                });
            }
        });
        Self {
            endpoint,
            faults,
            accepting,
        }
    }

    /// Cuts every connection, and drops the new ones.
    pub(crate) fn cut(&self) {
        self.faults.down.send_replace(true);
    }

    pub(crate) fn restore(&self) {
        self.faults.down.send_replace(false);
    }

    /// Waits for a client to try again while the connections are cut.
    pub(crate) async fn turned_away(&self) {
        let mut count = self.faults.turned_away.subscribe();
        let _ = count.wait_for(|count| *count > 0).await;
    }

    /// Refuses every call of `op` with `error`, until [`lift`](Self::lift).
    pub(crate) fn refuse(&self, op: &'static str, error: &'static str) {
        self.faults.ops().insert(op, Fault::Refuse(error));
    }

    /// Fails the next call of `op`.
    pub(crate) fn fail_once(&self, op: &'static str) {
        self.faults.ops().insert(op, Fault::Once);
    }

    /// Whether a fault set on `op` is still to happen.
    pub(crate) fn pending(&self, op: &str) -> bool {
        self.faults.ops().contains_key(op)
    }

    pub(crate) fn lift(&self) {
        self.faults.ops().clear();
    }
}

/// One client connection: requests are read one at a time, so each can be refused, and the
/// stand's answers are copied back as they come, an event stream included.
async fn forward(client: TcpStream, upstream: &str, faults: &Faults) -> io::Result<()> {
    let (mut requests, client) = client.into_split();
    let client = Arc::new(tokio::sync::Mutex::new(client));
    let mut service: Option<OwnedWriteHalf> = None;
    let mut answers = JoinSet::new();
    let mut buffer = Vec::new();
    loop {
        let (op, length) = loop {
            if let Some(request) = framed(&buffer) {
                break request;
            }
            if requests.read_buf(&mut buffer).await? == 0 {
                return Ok(());
            }
        };
        let request: Vec<u8> = buffer.drain(..length).collect();
        if let Some(refusal) = faults.answer(&op) {
            client.lock().await.write_all(refusal.as_bytes()).await?;
            continue;
        }
        let service = if let Some(service) = &mut service {
            service
        } else {
            let (read, write) = TcpStream::connect(upstream).await?.into_split();
            answers.spawn(copy(read, Arc::clone(&client)));
            service.insert(write)
        };
        service.write_all(&request).await?;
    }
}

async fn copy(
    mut from: OwnedReadHalf,
    to: Arc<tokio::sync::Mutex<OwnedWriteHalf>>,
) -> io::Result<()> {
    let mut chunk = vec![0; 64 * 1024];
    loop {
        let read = from.read(&mut chunk).await?;
        if read == 0 {
            return to.lock().await.shutdown().await;
        }
        to.lock().await.write_all(&chunk[..read]).await?;
    }
}

/// The operation and the length of the first request in `buffer`, once it is all there.
fn framed(buffer: &[u8]) -> Option<(String, usize)> {
    let head = buffer.windows(4).position(|window| window == b"\r\n\r\n")? + 4;
    let text = String::from_utf8_lossy(&buffer[..head]);
    let header = |name: &str| {
        text.lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(header, _)| header.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.trim().to_owned())
    };
    let body: usize = header("content-length").map_or(0, |length| length.parse().unwrap_or(0));
    let target = header("x-amz-target").unwrap_or_default();
    let op = target.rsplit('.').next().unwrap_or_default().to_owned();
    (buffer.len() >= head + body).then(|| (op, head + body))
}
