use anyhow::{Context as _, Result, ensure};
use std::collections::{BTreeMap, VecDeque};
use std::future::poll_fn;
use std::io::Write as _;
use std::task::{Context, Poll};
use tokio::net::{TcpListener, TcpStream};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut server = HttpServer::default();

    let listener = TcpListener::bind("127.0.0.1:6767").await?;
    let mut io = Io::new(listener);

    for i in 0..100 {
        eprintln!("Loop {i}");
        let mut anything_changed = false;

        // Pump all write buffers
        // Iterate over IO peers so that if a lot of them are blocked, we skip them quickly.
        for (id, peer) in &mut io.peers {
            if peer.writer_blocked {
                continue;
            }
            let http_peer = server.peers.get_mut(id).context("server.peers.get")?;
            peer.handle_write(&mut http_peer.write_buf)?;
        }

        // Pump all read buffers
        // Iterate over HTTP sans-IO peers so that if a lot of them are blocked, we skip them quickly.
        for (id, http_peer) in &mut server.peers {
            if http_peer.read_buf.len() >= 1_024 {
                continue;
            }
            let peer = io.peers.get_mut(id).context("io.peers.get")?;
            if !peer.read_ready {
                continue;
            }
            let mut buf = vec![0u8; 1_024];
            let bytes_read = match peer.stream.try_read(&mut buf) {
                Ok(x) => x,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    peer.read_ready = false;
                    continue;
                }
                Err(e) => Err(e).context("peer.stream.try_read")?,
            };
            if bytes_read == 0 && !buf.is_empty() {
                http_peer.close();
                peer.close();
                continue;
            }
            let buf = &buf[0..bytes_read];
            let bytes_copied = http_peer.read_buf.write(buf)?;
            ensure!(bytes_copied == buf.len());

            if !http_peer.got_req {
                http_peer.got_req = true;
                assert_eq!(http_peer.enqueue_write(b":V\n"), 3);
                anything_changed = true;
            }
        }

        // Garbage-collect closed peers
        server.peers.retain(|_, peer| !peer.closed);
        io.peers.retain(|_, peer| !peer.closed);

        if anything_changed {
            eprintln!("anything_changed wake-up");
            continue;
        }

        let can_accept_peer = server.can_accept_peer();

        tokio::select!(
            ev = poll_fn(|cx| io.poll_everything(cx, can_accept_peer)) => {
                match ev? {
                    Event::AcceptedPeer(client_num) => server.handle_new_peer(client_num)?,
                    Event::Wake => {}
                }
            }
            _ = tokio::signal::ctrl_c() => break,
        )
    }

    eprintln!("Exiting gracefully :)");

    Ok(())
}

enum Event {
    AcceptedPeer(u64),
    Wake,
}

struct IoPeer {
    closed: bool,
    read_ready: bool,
    writer_blocked: bool,
    stream: TcpStream,
}

impl IoPeer {
    fn new(stream: TcpStream) -> Self {
        Self {
            closed: false,
            read_ready: false,
            writer_blocked: false,
            stream,
        }
    }

    fn close(&mut self) {
        self.closed = true;
    }

    fn try_write(&mut self, buf: &[u8]) -> Result<usize> {
        match self.stream.try_write(buf) {
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                self.writer_blocked = true;
                Ok(0)
            }
            Err(e) => Err(e).context("self.stream.try_write")?,
            Ok(x) => {
                if x == buf.len() {
                    self.writer_blocked = false;
                }
                Ok(x)
            }
        }
    }

    fn handle_write(&mut self, buf: &mut VecDeque<u8>) -> Result<()> {
        let (slice_1, slice_2) = buf.as_slices();
        let bytes_written = self.try_write(slice_1)? + self.try_write(slice_2)?;
        ensure!(bytes_written <= buf.len());
        for _ in 0..bytes_written {
            buf.pop_front();
        }
        Ok(())
    }
}

struct Io {
    listener: TcpListener,
    client_num: u64,
    peers: BTreeMap<u64, IoPeer>,
}

impl Io {
    fn new(listener: TcpListener) -> Self {
        Self {
            listener,
            client_num: 0,
            peers: Default::default(),
        }
    }

    fn poll_everything(
        &mut self,
        cx: &mut Context<'_>,
        can_accept_peer: bool,
    ) -> Poll<Result<Event>> {
        for peer in self.peers.values_mut() {
            if !peer.writer_blocked {
                continue;
            }
            match peer.stream.poll_write_ready(cx) {
                Poll::Pending => {}
                Poll::Ready(Err(e)) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    peer.writer_blocked = true;
                }
                Poll::Ready(Err(e)) => return Err(e).context("peer.stream.poll_write_ready")?,
                Poll::Ready(Ok(())) => {
                    peer.writer_blocked = false;
                    eprintln!("poll_write_ready wake-up");
                    return Poll::Ready(Ok(Event::Wake));
                }
            }
        }

        for peer in self.peers.values_mut() {
            match peer.stream.poll_read_ready(cx) {
                Poll::Pending => {
                    peer.read_ready = false;
                }
                Poll::Ready(Err(e)) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    peer.read_ready = false;
                }
                Poll::Ready(Err(e)) => return Err(e).context("peer.stream.poll_read_ready")?,
                Poll::Ready(Ok(())) => {
                    peer.read_ready = true;
                    eprintln!("poll_read_ready wake-up");
                    return Poll::Ready(Ok(Event::Wake));
                }
            }
        }

        if can_accept_peer {
            match self.listener.poll_accept(cx)? {
                Poll::Pending => {}
                Poll::Ready((stream, _)) => {
                    self.client_num += 1;
                    let peer = IoPeer::new(stream);
                    self.peers.insert(self.client_num, peer);
                    eprintln!("poll_accept wake-up");
                    return Poll::Ready(Ok(Event::AcceptedPeer(self.client_num)));
                }
            }
        }

        Poll::Pending
    }
}

#[derive(Default)]
struct HttpPeer {
    closed: bool,
    // FIXME: Real HTTP state machine goes here
    got_req: bool,
    read_buf: VecDeque<u8>,
    write_buf: VecDeque<u8>,
}

impl HttpPeer {
    fn close(&mut self) {
        self.closed = true;
    }

    fn enqueue_write(&mut self, buf: &[u8]) -> usize {
        let bytes_available = 1_024 - self.write_buf.len();
        // FIXME
        if buf.len() > bytes_available {
            return 0;
        }
        let bytes_written = self
            .write_buf
            .write(buf)
            .expect("write_buf should never fail a write");
        assert_eq!(bytes_written, buf.len());
        buf.len()
    }
}

#[derive(Default)]
struct HttpServer {
    peers: BTreeMap<u64, HttpPeer>,
}

impl HttpServer {
    fn handle_new_peer(&mut self, id: u64) -> Result<()> {
        eprintln!("New peer {id}");
        self.peers.insert(id, HttpPeer::default());
        Ok(())
    }

    fn can_accept_peer(&self) -> bool {
        self.peers.len() < 8
    }
}
