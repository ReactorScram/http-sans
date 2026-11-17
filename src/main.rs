use anyhow::{Context as _, Result};
use std::future::poll_fn;
use tokio::net::TcpListener;

mod buffer;
mod http;
mod io;

use http::HttpServer;
use io::{Event, Io};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut server = HttpServer::default();

    let listener = TcpListener::bind("127.0.0.1:6767").await?;
    let mut io = Io::new(listener);

    for i in 0..1_000 {
        eprintln!("Loop {i}");

        // Pump all write buffers
        // Iterate over IO peers so that if a lot of them are blocked, we skip them quickly.
        for (id, io_peer) in &mut io.peers {
            if io_peer.writer_blocked {
                continue;
            }
            let http_peer = server.peer_mut(*id)?;
            if http_peer.write_shutdown() {
                io_peer.write_shutdown = true;
                continue;
            }

            io_peer.handle_write(http_peer.write_buf())?;
        }

        // Pump all read buffers
        // Iterate over HTTP sans-IO peers so that if a lot of them are blocked, we skip them quickly.
        for (id, http_peer) in server.peers_mut() {
            let bytes_to_read = http_peer.can_read();
            if bytes_to_read == 0 {
                continue;
            }
            let io_peer = io.peers.get_mut(id).context("io.peers.get_mut")?;
            if !io_peer.read_ready {
                continue;
            }
            let mut buf = vec![0u8; bytes_to_read];
            let bytes_read = match io_peer.stream.try_read(&mut buf) {
                Ok(x) => x,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    io_peer.read_ready = false;
                    continue;
                }
                Err(e) => Err(e).context("io_peer.stream.try_read")?,
            };
            if bytes_read == 0 && !buf.is_empty() {
                http_peer.close();
                io_peer.close();
                eprintln!("Closing {id}");
                continue;
            }
            http_peer.handle_read(&buf[0..bytes_read])?;
        }

        server.pump_peers()?;
        for (id, http_peer) in server.peers() {
            if http_peer.write_shutdown() {
                eprintln!("http_peer.write_shutdown()");
                let io_peer = io.peers.get_mut(id).context("io.peers.get_mut")?;
                io_peer.write_shutdown = true;
            }
        }

        io.cleanup_peers();

        if server.poll_anything_changed() {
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
