use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Instant;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::time::{Duration, sleep};
use tokio_util::sync::CancellationToken;

use tracing::{debug, info, info_span};

use crate::error::PulseError;
use crate::framing::Frame;

/// Metadata tracked for each active connection.
pub struct ConnectionInfo {
    pub connect_time: Instant,
    pub message_count: u64,
}

/// Shared registry of all active connections.
/// Wrapped in Arc<Mutex<>> so it can be safely shared across tasks.
///
/// IMPORTANT: never hold this lock across an `.await` point. Doing so would
/// block all other tasks from acquiring the lock for the duration of the
/// await, and in the worst case, cause a deadlock.
pub type ConnectionRegistry = Arc<Mutex<HashMap<SocketAddr, ConnectionInfo>>>;

/// Handle a single client connection for its full lifetime.
///
/// Registers the connection on entry, deregisters on exit (clean or otherwise).
/// Races three concurrent branches on every iteration:
///   1. Incoming data      — read a length-prefixed frame and echo it back
///   2. Heartbeat timer    — send a HEARTBEAT frame if the client goes silent
///   3. Cancellation       — shut down cleanly on server shutdown signal
pub async fn handle_connection(
    socket: TcpStream,
    addr: SocketAddr,
    registry: ConnectionRegistry,
    token: CancellationToken,
    heartbeat_interval: Duration,
) -> Result<(), PulseError> {
    let span = info_span!("connection", addr = %addr);
    let _enter = span.enter();

    debug!("task spawned");

    registry.lock().map_err(|_| PulseError::Poisoned)?.insert(
        addr,
        ConnectionInfo {
            connect_time: Instant::now(),
            message_count: 0,
        },
    );

    let (mut read_half, mut write_half) = socket.into_split();

    loop {
        tokio::select! {
            // Branch 1: incoming data from client
            result = Frame::read_from(&mut read_half) => {
                match result {
                    Ok(frame) => {
                        write_half.write_all(&Frame::new(frame.payload).encode()).await?;
                        registry
                            .lock()
                            .map_err(|_| PulseError::Poisoned)?
                            .entry(addr)
                            .and_modify(|info| info.message_count += 1);
                    },
                    Err(_) => break, // client disconnected or malformed frame
                }
            },

            // Branch 2: heartbeat — fires when client goes silent
            _ = sleep(heartbeat_interval) => {
                debug!("sending heartbeat");
                write_half.write_all(&Frame::heartbeat().encode()).await?;
            },

            // Branch 3: server shutdown via CancellationToken
            _ = token.cancelled() => {
                break;
            }
        }
    }

    // Deregister connection regardless of how the loop exited
    registry
        .lock()
        .map_err(|_| PulseError::Poisoned)?
        .remove(&addr);

    info!("client disconnected");
    Ok(())
}
