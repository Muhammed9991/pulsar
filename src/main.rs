use pulsar::error;
use pulsar::server;

use error::PulseError;
use server::Server;
use tokio::time::Duration;

#[tokio::main]
async fn main() -> Result<(), PulseError> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    Server::builder()
        .addr("127.0.0.1:8080")
        .heartbeat_interval(Duration::from_secs(5))
        .report_interval(Duration::from_secs(10))
        .build()
        .run()
        .await
}
