use anyhow::Context as _;
use anyhow::Result;
use anyhow::ensure;
use std::collections::BTreeMap;
use std::future::poll_fn;
use std::task::{Context, Poll};
use tokio::net::{TcpListener, TcpStream};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut server = HttpServer::default();

    let listener = TcpListener::bind("127.0.0.1:6767").await?;
    let mut io = Io::new(listener);

    for i in 0..1000 {
        eprintln!("Loop {i}");

        if let Some((id, buf)) = server.poll_write() {
            let bytes_written = io.handle_write(id, buf)?;
            server.handle_bytes_written(id, bytes_written)?;
        }

        let can_accept_peer = server.can_accept_peer();

        tokio::select!(
            ev = poll_fn(|cx| io.poll_everything(cx, can_accept_peer)) => {
                match ev? {
                    Event::AcceptedPeer(client_num) => server.handle_new_peer(client_num)?,
                    Event::Writable => {}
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
    Writable,
}

struct IoPeer {
    need_to_write: bool,
    stream: TcpStream,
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

    fn handle_write(&mut self, id: u64, buf: &[u8]) -> Result<usize> {
        let peer = self.peers.get_mut(&id).context("peers.get")?;
        let bytes_written = match peer.stream.try_write(buf) {
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                peer.need_to_write = true;
                return Ok(0);
            }
            Err(e) => return Err(e.into()),
            Ok(x) => x,
        };
        Ok(bytes_written)
    }

    fn poll_everything(&mut self, cx: &mut Context<'_>, can_accept_peer: bool) -> Poll<Result<Event>> {
        if can_accept_peer {
            match self.listener.poll_accept(cx)? {
                Poll::Pending => {}
                Poll::Ready((stream, _)) => {
                    self.client_num += 1;
                    let peer = IoPeer {
                        need_to_write: false,
                        stream,
                    };
                    self.peers.insert(self.client_num, peer);
                    return Poll::Ready(Ok(Event::AcceptedPeer(self.client_num)));
                }
            }
        }

        for (_id, peer) in &mut self.peers {
            if peer.need_to_write {
                match peer.stream.poll_write_ready(cx) {
                    Poll::Pending => {}
                    Poll::Ready(Err(e)) => return Err(e)?, Poll::Ready(Ok(())) => return Poll::Ready(Ok(Event::Writable)),
                }
            }
        }

        Poll::Pending
    }
}

#[derive(Default)]
struct HttpPeer {
    write_buf: Vec<u8>,
}

impl HttpPeer {
    fn enqueue_write(&mut self, buf: &[u8]) -> usize {
        let bytes_available = 1_024 - self.write_buf.len();
        // FIXME
        if buf.len() > bytes_available {
            return 0;
        }
        for b in buf {
            self.write_buf.push(*b);
        }
        buf.len()
    }
}

#[derive(Default)]
struct HttpServer {
    peers: BTreeMap<u64, HttpPeer>,
}

impl HttpServer {
    fn handle_bytes_written(&mut self, id: u64, bytes_written: usize) -> Result<()> {
        let peer = self.peers.get_mut(&id).context("peers.get_mut")?;
        ensure!(bytes_written >= peer.write_buf.len());
        peer.write_buf = (&peer.write_buf[bytes_written..]).to_vec();
        Ok(())
    }

    fn handle_new_peer(&mut self, id: u64) -> Result<()> {
        eprintln!("New peer {id}");
        let mut peer = HttpPeer::default();
        assert_eq!(peer.enqueue_write(b":V\n"), 3);
        self.peers.insert(id, peer);
        Ok(())
    }

    fn can_accept_peer(&self) -> bool {
        self.peers.len() < 8
    }

    fn poll_write(&self) -> Option<(u64, &[u8])> {
        for (id, peer) in &self.peers {
            if !peer.write_buf.is_empty() {
                return Some((*id, &peer.write_buf));
            }
        }
        None
    }
}
