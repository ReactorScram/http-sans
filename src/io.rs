//! IO layer for driving the sans-IO HTTP

use anyhow::{Context as _, Result, ensure};
use std::collections::{BTreeMap, VecDeque};
use std::task::{Context, Poll};
use tokio::net::{TcpListener, TcpStream};

pub(crate) enum Event {
    AcceptedPeer(u64),
    Wake,
}

pub(crate) struct IoPeer {
    closed: bool,
    pub(crate) read_ready: bool,
    pub(crate) writer_blocked: bool,
    pub(crate) stream: TcpStream,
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

    pub(crate) fn close(&mut self) {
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

    pub(crate) fn handle_write(&mut self, buf: &mut VecDeque<u8>) -> Result<()> {
        let (slice_1, slice_2) = buf.as_slices();
        let bytes_written = self.try_write(slice_1)? + self.try_write(slice_2)?;
        ensure!(bytes_written <= buf.len());
        for _ in 0..bytes_written {
            buf.pop_front();
        }
        Ok(())
    }
}

pub(crate) struct Io {
    listener: TcpListener,
    client_num: u64,
    pub(crate) peers: BTreeMap<u64, IoPeer>,
}

impl Io {
    pub(crate) fn new(listener: TcpListener) -> Self {
        Self {
            listener,
            client_num: 0,
            peers: Default::default(),
        }
    }

    pub(crate) fn cleanup_peers(&mut self) {
        self.peers.retain(|_, peer| !peer.closed);
    }

    pub(crate) fn poll_everything(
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
