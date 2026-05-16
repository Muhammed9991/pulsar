use pulsar::framing::Frame;
use std::net::SocketAddr;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{Duration, sleep, timeout};
use tokio_util::sync::CancellationToken;

// ----------------------------------------------------------
// Test server
//
// Binds on port 0 — the OS assigns a free port automatically.
// Returns the address so the test knows where to connect.
// The CancellationToken lets the test shut the server down cleanly.
// ----------------------------------------------------------

use pulsar::server::Server;

async fn start_test_server(token: CancellationToken) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let server = Server::builder()
        .heartbeat_interval(Duration::from_secs(5))
        .report_interval(Duration::from_secs(1))
        .build();

    tokio::spawn(async move {
        tokio::select! {
            _ = server.run_with_listener(listener) => {},
            _ = token.cancelled() => {},
        }
    });

    addr
}

// ----------------------------------------------------------
// Tests
// ----------------------------------------------------------

#[tokio::test]
async fn test_server_echoes_single_frame() {
    let token = CancellationToken::new();
    let addr = start_test_server(token.clone()).await;

    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(&Frame::new(b"HELLO".to_vec()).encode())
        .await
        .unwrap();

    let response = timeout(Duration::from_secs(2), Frame::read_from(&mut stream))
        .await
        .expect("timed out waiting for echo")
        .expect("failed to read frame");

    assert_eq!(response.payload, b"HELLO");
    token.cancel();
}

#[tokio::test]
async fn test_server_echoes_multiple_frames_in_sequence() {
    let token = CancellationToken::new();
    let addr = start_test_server(token.clone()).await;

    let mut stream = TcpStream::connect(addr).await.unwrap();
    let payloads: &[&[u8]] = &[b"ONE", b"TWO", b"THREE"];

    for payload in payloads {
        stream
            .write_all(&Frame::new(payload.to_vec()).encode())
            .await
            .unwrap();

        let response = timeout(Duration::from_secs(2), Frame::read_from(&mut stream))
            .await
            .expect("timed out")
            .expect("failed to read frame");

        assert_eq!(&response.payload, payload);
    }

    token.cancel();
}

#[tokio::test]
async fn test_server_sends_heartbeat_when_client_is_silent() {
    let token = CancellationToken::new();
    let addr = start_test_server(token.clone()).await;

    let mut stream = TcpStream::connect(addr).await.unwrap();

    // Send nothing — wait for the heartbeat which fires after 5s
    let response = timeout(Duration::from_secs(7), Frame::read_from(&mut stream))
        .await
        .expect("timed out waiting for heartbeat")
        .expect("failed to read frame");

    assert_eq!(response.payload, b"HEARTBEAT");
    token.cancel();
}

#[tokio::test]
async fn test_multiple_concurrent_clients_do_not_interfere() {
    let token = CancellationToken::new();
    let addr = start_test_server(token.clone()).await;

    let mut handles = vec![];

    for i in 0..5u8 {
        handles.push(tokio::spawn(async move {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            let payload = format!("CLIENT_{}", i).into_bytes();
            stream
                .write_all(&Frame::new(payload.clone()).encode())
                .await
                .unwrap();

            let response = timeout(Duration::from_secs(2), Frame::read_from(&mut stream))
                .await
                .expect("timed out")
                .expect("failed to read frame");

            assert_eq!(response.payload, payload);
        }));
    }

    for handle in handles {
        handle.await.unwrap();
    }

    token.cancel();
}

#[tokio::test]
async fn test_server_handles_binary_payload() {
    let token = CancellationToken::new();
    let addr = start_test_server(token.clone()).await;

    let mut stream = TcpStream::connect(addr).await.unwrap();

    // All 256 byte values including nulls — valid in length-prefix framing
    let payload: Vec<u8> = (0u8..=255).collect();
    stream
        .write_all(&Frame::new(payload.clone()).encode())
        .await
        .unwrap();

    let response = timeout(Duration::from_secs(2), Frame::read_from(&mut stream))
        .await
        .expect("timed out")
        .expect("failed to read frame");

    assert_eq!(response.payload, payload);
    token.cancel();
}

#[tokio::test]
async fn test_server_handles_client_disconnect_without_panic() {
    let token = CancellationToken::new();
    let addr = start_test_server(token.clone()).await;

    {
        // Stream drops at end of this block, closing the connection abruptly
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(&Frame::new(b"BYE".to_vec()).encode())
            .await
            .unwrap();
    }

    // Give the server task a moment to handle the disconnect
    sleep(Duration::from_millis(100)).await;

    // Server should still be alive — connect again and verify echo still works
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(&Frame::new(b"STILL ALIVE".to_vec()).encode())
        .await
        .unwrap();

    let response = timeout(Duration::from_secs(2), Frame::read_from(&mut stream))
        .await
        .expect("timed out")
        .expect("failed to read frame");

    assert_eq!(response.payload, b"STILL ALIVE");
    token.cancel();
}
