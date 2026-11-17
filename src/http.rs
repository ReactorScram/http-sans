//! Sans-I/O HTTP server

use anyhow::{Result, ensure};
use std::collections::{BTreeMap, VecDeque};
use std::io::Write as _;

#[derive(Default)]
pub struct HttpPeer {
    closed: bool,
    // FIXME: Real HTTP state machine goes here
    got_req: bool,
    just_got_req: bool,
    read_buf: VecDeque<u8>,
    pub(crate) write_buf: VecDeque<u8>,
}

impl HttpPeer {
    pub(crate) fn can_read(&self) -> bool {
        self.read_buf.len() < 1_024
    }

    pub(crate) fn close(&mut self) {
        self.closed = true;
    }

    #[must_use]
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

    pub(crate) fn handle_read(&mut self, buf: &[u8]) -> Result<()> {
        let bytes_copied = self.read_buf.write(buf)?;
        if bytes_copied > 0 && !self.got_req {
            self.just_got_req = true;
        }
        ensure!(bytes_copied == buf.len());
        Ok(())
    }
}

#[derive(Default)]
pub struct HttpServer {
    anything_changed: bool,
    pub(crate) peers: BTreeMap<u64, HttpPeer>,
}

impl HttpServer {
    pub(crate) fn handle_new_peer(&mut self, id: u64) -> Result<()> {
        eprintln!("New peer {id}");
        self.peers.insert(id, HttpPeer::default());
        Ok(())
    }

    pub(crate) fn can_accept_peer(&self) -> bool {
        self.peers.len() < 8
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
            let bytes_copied = peer.enqueue_write(b":v\n");
            ensure!(bytes_copied == 3);
        }
        Ok(())
    }
}
