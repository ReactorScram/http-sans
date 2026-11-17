//! Sans-I/O HTTP server

use anyhow::{Context as _, Result, ensure};
use std::collections::BTreeMap;

use crate::buffer::Buffer;

#[derive(Default)]
pub struct Peer {
    /// Peer closed connection
    closed: bool,
    // FIXME: Real HTTP state machine goes here
    got_req: bool,
    just_got_req: bool,
    /// Bytes from the network
    read_buf: Buffer,
    /// Bytes to the network
    write_buf: Buffer,
    /// We are closing connection once we drain our write buffer
    write_shutdown: bool,
}

// FIXME
const READ_BUF_CAPACITY: usize = 1_024;
const WRITE_BUF_CAPACITY: usize = 1_024;

// https://stackoverflow.com/a/35907071
fn find_subsequence(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

impl Peer {
    // FIXME
    pub(crate) fn can_read(&self) -> usize {
        READ_BUF_CAPACITY - self.read_buf.len()
    }

    pub(crate) fn close(&mut self) {
        self.closed = true;
    }

    #[must_use]
    fn enqueue_write(&mut self, buf: &[u8]) -> usize {
        let bytes_available = WRITE_BUF_CAPACITY - self.write_buf.len();
        let bytes_to_write = std::cmp::min(buf.len(), bytes_available);
        let bytes_written = self.write_buf.write(&buf[0..bytes_to_write]);
        assert_eq!(bytes_written, bytes_to_write);
        bytes_to_write
    }

    pub(crate) fn handle_read(&mut self, buf: &[u8]) -> Result<()> {
        let bytes_copied = self.read_buf.write(buf);
        if bytes_copied > 0
            && !self.got_req
            && find_subsequence(self.read_buf.as_slice(), b"\r\n\r\n").is_some()
        {
            self.just_got_req = true;
        }
        ensure!(bytes_copied == buf.len());
        Ok(())
    }

    pub(crate) fn write_buf(&mut self) -> &mut Buffer {
        &mut self.write_buf
    }

    pub(crate) fn write_shutdown(&self) -> bool {
        self.write_buf.is_empty() && self.write_shutdown
    }
}

#[derive(Default)]
pub struct HttpServer {
    anything_changed: bool,
    peers: BTreeMap<u64, Peer>,
}

impl HttpServer {
    pub(crate) fn handle_new_peer(&mut self, id: u64) -> Result<()> {
        eprintln!("New peer {id}");
        self.peers.insert(id, Peer::default());
        Ok(())
    }

    pub(crate) fn can_accept_peer(&self) -> bool {
        self.peers.len() < 8
    }

    pub(crate) fn peer_mut(&mut self, id: u64) -> Result<&mut Peer> {
        self.peers.get_mut(&id).context("self.peers.get_mut")
    }

    pub(crate) fn peers(&self) -> impl Iterator<Item = (&u64, &Peer)> {
        self.peers.iter()
    }

    pub(crate) fn peers_mut(&mut self) -> impl Iterator<Item = (&u64, &mut Peer)> {
        self.peers.iter_mut()
    }

    pub(crate) fn poll_anything_changed(&mut self) -> bool {
        std::mem::take(&mut self.anything_changed)
    }

    pub(crate) fn pump_peers(&mut self) -> Result<()> {
        self.peers.retain(|_, peer| !peer.closed);

        for peer in self.peers.values_mut() {
            if !peer.just_got_req {
                continue;
            }
            peer.just_got_req = false;
            peer.got_req = true;
            self.anything_changed = true;

            let resp = b"http/1.0 200 OK\r\nconnection: close\r\n\r\n# http_sans\n\nhttp_sans is a sans-I/O HTTP server in Rust.\n\nmeow :3\n";

            let bytes_copied = peer.enqueue_write(resp);
            ensure!(bytes_copied == resp.len());
            peer.write_shutdown = true;
        }
        Ok(())
    }
}
