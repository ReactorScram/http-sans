//! IO layer for driving the sans-IO HTTP

use crate::buffer::Buffer;
use anyhow::{Context as _, Result};
use std::collections::BTreeMap;
use std::task::{Context, Poll};
use tokio::io::AsyncWrite as _;
use tokio::net::{TcpListener, TcpStream};

pub(crate) enum Event {
    AcceptedPeer(u64),
    Wake,
}

pub(crate) struct Peer {
    closed: bool,
    pub(crate) read_ready: bool,
    pub(crate) writer_blocked: bool,
    pub(crate) stream: TcpStream,
    pub(crate) write_shutdown: bool,
}

impl Peer {
    fn new(stream: TcpStream) -> Self {
        Self {
            closed: false,
            read_ready: false,
            writer_blocked: false,
            stream,
            write_shutdown: false,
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

    pub(crate) fn handle_write(&mut self, buf: &mut Buffer) -> Result<()> {
        let slice = buf.as_slice();
        let bytes_written = self.try_write(slice)?;
        buf.advance(bytes_written);
        Ok(())
    }
}

pub(crate) struct Io {
    listener: TcpListener,
    client_num: u64,
    pub(crate) peers: BTreeMap<u64, Peer>,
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
            if peer.write_shutdown {
                let stream = &mut peer.stream;
                tokio::pin!(stream);
                eprintln!("stream.poll_shutdown");
                match stream.poll_shutdown(cx) {
                    Poll::Pending => {
                        eprintln!("poll_shutdown pending");
                    }
                    Poll::Ready(Err(e)) => Err(e)?,
                    Poll::Ready(Ok(())) => peer.closed = true,
                }
            }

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
                    return Poll::Ready(Ok(Event::Wake));
                }
            }
        }

        if can_accept_peer {
            match self.listener.poll_accept(cx)? {
                Poll::Pending => {}
                Poll::Ready((stream, _)) => {
                    self.client_num += 1;
                    let peer = Peer::new(stream);
                    self.peers.insert(self.client_num, peer);
                    return Poll::Ready(Ok(Event::AcceptedPeer(self.client_num)));
                }
            }
        }

        Poll::Pending
    }
}
