use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;
use tokio::signal::ctrl_c;
use tokio::task::JoinSet;
use tokio::time::{self, Duration};
use tokio_util::sync::CancellationToken;

use tracing::info;

use crate::connection::{ConnectionInfo, handle_connection};
use crate::error::PulseError;

/// Builder for configuring and constructing a Server.
///
/// Usage:
///   Server::builder()
///       .addr("127.0.0.1:8080")
///       .heartbeat_interval(Duration::from_secs(5))
///       .report_interval(Duration::from_secs(10))
///       .build()
///       .run()
///       .await
pub struct ServerBuilder {
    addr: String,
    heartbeat_interval: Duration,
    report_interval: Duration,
}

impl Default for ServerBuilder {
    fn default() -> Self {
        Self {
            addr: "127.0.0.1:8080".to_string(),
            heartbeat_interval: Duration::from_secs(5),
            report_interval: Duration::from_secs(10),
        }
    }
}

impl ServerBuilder {
    /// Set the address and port the server binds to.
    pub fn addr(mut self, addr: &str) -> Self {
        self.addr = addr.to_string();
        self
    }

    /// How long a client can be silent before a HEARTBEAT frame is sent.
    pub fn heartbeat_interval(mut self, interval: Duration) -> Self {
        self.heartbeat_interval = interval;
        self
    }

    /// How often the active connection registry is printed to stdout.
    pub fn report_interval(mut self, interval: Duration) -> Self {
        self.report_interval = interval;
        self
    }

    /// Consume the builder and produce a configured Server.
    pub fn build(self) -> Server {
        Server {
            addr: self.addr,
            heartbeat_interval: self.heartbeat_interval,
            report_interval: self.report_interval,
        }
    }
}

/// A TCP server that accepts connections and handles them concurrently.
/// Construct via Server::builder().
pub struct Server {
    addr: String,
    heartbeat_interval: Duration,
    report_interval: Duration,
}

impl Server {
    pub fn builder() -> ServerBuilder {
        ServerBuilder::default()
    }

    /// Bind, start accepting connections, and run until Ctrl+C.
    /// Blocks until all active connection tasks have shut down cleanly.
    pub async fn run(self) -> Result<(), PulseError> {
        let listener = TcpListener::bind(&self.addr).await?;
        self.run_with_listener(listener).await
    }

    /// Run the server with a pre-bound listener. Useful for testing.
    pub async fn run_with_listener(self, listener: TcpListener) -> Result<(), PulseError> {
        info!(addr = %self.addr, "server running");

        let registry = Arc::new(Mutex::new(
            HashMap::<std::net::SocketAddr, ConnectionInfo>::new(),
        ));
        let token = CancellationToken::new();
        let mut join_set: JoinSet<Result<(), PulseError>> = JoinSet::new();

        // Spawn the registry report task
        self.spawn_report_task(registry.clone(), token.clone());

        // Main accept loop
        loop {
            tokio::select! {
                _ = ctrl_c() => {
                    info!("shutdown signal received, cancelling all tasks");
                    token.cancel();
                    break;
                },

                result = listener.accept() => {
                    let (socket, addr) = result?;
                    info!(addr = %addr, "new connection");

                    let registry = registry.clone();
                    let task_token = token.clone();
                    let heartbeat_interval = self.heartbeat_interval;

                    join_set.spawn(async move {
                        handle_connection(socket, addr, registry, task_token, heartbeat_interval).await
                    });
                }
            }
        }

        // Wait for all connection tasks to complete before exiting.
        while join_set.join_next().await.is_some() {}

        info!("all tasks shut down cleanly");
        Ok(())
    }

    /// Spawn a background task that prints registry state on a fixed interval.
    ///
    /// Uses tokio::spawn rather than join_set because this task is infrastructure
    /// rather than a per-connection handler, it doesn't need to be awaited on shutdown.
    /// The CancellationToken ensures it exits when the server shuts down.
    fn spawn_report_task(
        &self,
        registry: Arc<Mutex<HashMap<std::net::SocketAddr, ConnectionInfo>>>,
        token: CancellationToken,
    ) {
        let report_interval = self.report_interval;

        tokio::spawn(async move {
            let mut interval = time::interval(report_interval);

            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        let connections = {
                            let Ok(guard) = registry.lock() else { continue };

                            if guard.is_empty() {
                                vec![]
                            } else {
                                guard.iter()
                                    .map(|(addr, info)| (*addr, info.message_count, info.connect_time.elapsed().as_secs()))
                                    .collect::<Vec<_>>()
                            }
                        };

                        if connections.is_empty() {
                            info!("no active connections");
                            continue;
                        }

                        for (addr, messages, connected_for_secs) in connections {
                            info!(
                                addr = %addr,
                                messages,
                                connected_for_secs,
                                "connection report"
                            );
                        }
                    },

                    _ = token.cancelled() => break,
                }
            }
        });
    }
}
