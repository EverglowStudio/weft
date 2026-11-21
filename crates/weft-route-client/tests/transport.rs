#![cfg(not(target_arch = "wasm32"))]
use std::{net::SocketAddr, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use weft_route_client::{
    CancellationToken, Method, RouteClient, RouteClientError, RouteEndpoint, RouteLease, Url,
    header,
};

fn lease(endpoint: RouteEndpoint) -> RouteLease {
    let direct = endpoint == RouteEndpoint::Direct;
    RouteLease {
        plugin_id: "fixture".into(),
        request_id: "request-1".into(),
        attempt: 1,
        lease_id: "lease-1".into(),
        node_id: if direct { "direct" } else { "node-1" }.into(),
        node_revision: if direct { "direct-v1" } else { "revision-1" }.into(),
        engine_generation: 7,
        endpoint,
    }
}

async fn headers(socket: &mut TcpStream) -> String {
    let mut bytes = Vec::new();
    loop {
        bytes.push(socket.read_u8().await.unwrap());
        assert!(bytes.len() <= 16 * 1024);
        if bytes.ends_with(b"\r\n\r\n") {
            return String::from_utf8(bytes).unwrap();
        }
    }
}

#[tokio::test]
async fn no_proxy_environment_cannot_bypass_redirects_or_failed_proxy() {
    // A child test process sets the environment without racing the test harness's other threads.
    if std::env::var_os("WEFT_ROUTE_TEST_ENV").is_none() {
        let status = tokio::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "no_proxy_environment_cannot_bypass_redirects_or_failed_proxy",
                "--nocapture",
            ])
            .env("WEFT_ROUTE_TEST_ENV", "1")
            .env("NO_PROXY", "*")
            .env("no_proxy", "*")
            .env("HTTP_PROXY", "http://127.0.0.1:1")
            .env("HTTPS_PROXY", "http://127.0.0.1:1")
            .status()
            .await
            .unwrap();
        assert!(status.success());
        return;
    }
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = proxy.local_addr().unwrap();
    let target = Url::parse(&format!("http://{}/start", origin.local_addr().unwrap())).unwrap();
    let proxy_task = tokio::spawn(async move {
        let (mut first, _) = proxy.accept().await.unwrap();
        let first_headers = headers(&mut first).await.to_lowercase();
        assert!(first_headers.starts_with("get http://127.0.0.1:"));
        assert!(first_headers.contains("authorization: bearer fixture-secret"));
        first.write_all(b"HTTP/1.1 302 Found\r\nLocation: http://cdn.invalid/content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
        drop(first);
        let (mut second, _) = proxy.accept().await.unwrap();
        let second_headers = headers(&mut second).await.to_lowercase();
        assert!(second_headers.starts_with("get http://cdn.invalid/content "));
        assert!(!second_headers.contains("authorization:"));
        assert!(second_headers.contains("range: bytes=4-7"));
        second.write_all(b"HTTP/1.1 206 Partial Content\r\nContent-Length: 4\r\nContent-Range: bytes 4-7/20\r\nConnection: close\r\n\r\ndata").await.unwrap();
    });
    let stop = CancellationToken::new();
    let client = RouteClient::new(lease(RouteEndpoint::Mixed { address }), stop.clone()).unwrap();
    let mut request_headers = header::HeaderMap::new();
    request_headers.insert(header::RANGE, "bytes=4-7".parse().unwrap());
    let response = client
        .request(Method::GET, target.clone())
        .unwrap()
        .headers(request_headers)
        .bearer_auth("fixture-secret")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 206);
    assert_eq!(response.lease(), client.lease());
    assert_eq!(response.bytes(4).await.unwrap(), b"data");
    proxy_task.await.unwrap();
    let fresh = RouteClient::new(lease(RouteEndpoint::Mixed { address }), stop).unwrap();
    assert!(matches!(
        fresh
            .request(Method::GET, target.clone())
            .unwrap()
            .send()
            .await,
        Err(RouteClientError::Transport)
    ));
    assert!(
        tokio::time::timeout(Duration::from_millis(100), origin.accept())
            .await
            .is_err()
    );
    // Explicit direct has its own lease and ignores the deliberately invalid HTTP_PROXY.
    let direct_task = tokio::spawn(async move {
        let (mut socket, _) = origin.accept().await.unwrap();
        assert!(headers(&mut socket).await.starts_with("GET /start "));
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
            .await
            .unwrap();
    });
    let direct = RouteClient::new(lease(RouteEndpoint::Direct), CancellationToken::new()).unwrap();
    assert_eq!(
        direct
            .request(Method::GET, target)
            .unwrap()
            .send()
            .await
            .unwrap()
            .bytes(2)
            .await
            .unwrap(),
        b"ok"
    );
    direct_task.await.unwrap();
}

#[tokio::test]
async fn socks_connector_preserves_domain_and_revocation_closes_idle_socket() {
    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = proxy.local_addr().unwrap();
    let (closed_tx, closed) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut socket, _) = proxy.accept().await.unwrap();
        let mut greeting = [0; 3];
        socket.read_exact(&mut greeting).await.unwrap();
        assert_eq!(greeting, [5, 1, 0]);
        socket.write_all(&[5, 0]).await.unwrap();
        let mut request = [0; 4];
        socket.read_exact(&mut request).await.unwrap();
        assert_eq!(request, [5, 1, 0, 3]);
        let len = socket.read_u8().await.unwrap();
        let mut domain = vec![0; len as usize];
        socket.read_exact(&mut domain).await.unwrap();
        assert_eq!(domain, b"example.invalid");
        assert_eq!(socket.read_u16().await.unwrap(), 443);
        socket
            .write_all(&[5, 0, 0, 1, 127, 0, 0, 1, 0, 1])
            .await
            .unwrap();
        let mut nonce = [0; 16];
        socket.read_exact(&mut nonce).await.unwrap();
        socket.write_all(&nonce).await.unwrap();
        let mut byte = [0];
        let count = socket.read(&mut byte).await.unwrap();
        assert_eq!(count, 0);
        let _ = closed_tx.send(());
    });
    let stop = CancellationToken::new();
    let client = RouteClient::new(lease(RouteEndpoint::Mixed { address }), stop.clone()).unwrap();
    let mut stream = client.connect_tcp("example.invalid", 443).await.unwrap();
    stream.write_all(&[42; 16]).await.unwrap();
    let mut nonce = [0; 16];
    stream.read_exact(&mut nonce).await.unwrap();
    assert_eq!(nonce, [42; 16]);
    stop.cancel();
    tokio::time::timeout(Duration::from_secs(2), closed)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        client.connect_tcp("example.invalid", 443).await,
        Err(RouteClientError::Cancelled)
    ));
    server.await.unwrap();
}

#[tokio::test]
async fn body_cancellation_and_limit_apply_after_headers() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        headers(&mut socket).await;
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n4\r\ndata\r\n")
            .await
            .unwrap();
        let mut byte = [0];
        let _ = socket.read(&mut byte).await;
    });
    let stop = CancellationToken::new();
    let client = RouteClient::new(lease(RouteEndpoint::Direct), stop.clone()).unwrap();
    let mut response = client
        .request(
            Method::GET,
            Url::parse(&format!("http://{address}/")).unwrap(),
        )
        .unwrap()
        .send()
        .await
        .unwrap();
    assert_eq!(response.chunk().await.unwrap().unwrap(), b"data"[..]);
    stop.cancel();
    // Retain the response without polling it: revocation must still close the active body socket.
    tokio::time::timeout(Duration::from_secs(2), server)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(response.chunk().await, Err(RouteClientError::Cancelled));
}

#[tokio::test]
async fn oversized_response_is_rejected_without_reading_body() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        headers(&mut socket).await;
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1048577\r\n\r\n")
            .await
            .unwrap();
    });
    let client = RouteClient::new(lease(RouteEndpoint::Direct), CancellationToken::new()).unwrap();
    let response = client
        .request(
            Method::GET,
            Url::parse(&format!("http://{address}/")).unwrap(),
        )
        .unwrap()
        .send()
        .await
        .unwrap();
    assert_eq!(
        response.bytes(1024 * 1024).await,
        Err(RouteClientError::TooLarge)
    );
    server.await.unwrap();
}

#[test]
fn leases_reject_non_loopback_or_inconsistent_direct_identity() {
    let remote: SocketAddr = "192.0.2.1:7890".parse().unwrap();
    assert_eq!(
        lease(RouteEndpoint::Mixed { address: remote }).validate(),
        Err(RouteClientError::Invalid)
    );
    let mut direct = lease(RouteEndpoint::Direct);
    direct.node_id = "node-1".into();
    assert_eq!(direct.validate(), Err(RouteClientError::Invalid));
    let encoded = serde_json::to_string(&lease(RouteEndpoint::Direct)).unwrap();
    assert_eq!(
        serde_json::from_str::<RouteLease>(&encoded).unwrap(),
        lease(RouteEndpoint::Direct)
    );
}

#[tokio::test]
async fn failed_socks_connector_does_not_connect_to_direct_target() {
    let target = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = proxy.local_addr().unwrap();
    drop(proxy);
    let client = RouteClient::new(
        lease(RouteEndpoint::Mixed { address }),
        CancellationToken::new(),
    )
    .unwrap();
    assert!(matches!(
        client
            .connect_tcp("127.0.0.1", target.local_addr().unwrap().port())
            .await,
        Err(RouteClientError::Transport)
    ));
    assert!(
        tokio::time::timeout(Duration::from_millis(100), target.accept())
            .await
            .is_err()
    );
}
