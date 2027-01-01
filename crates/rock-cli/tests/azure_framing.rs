use object_store::{
    ClientOptions, ObjectStoreExt, RetryConfig, azure::MicrosoftAzureBuilder, path::Path,
};
use std::{
    io::{Read, Write},
    net::TcpListener,
    thread,
    time::{Duration, Instant},
};

// This exercises object_store's actual Azure parser and HTTP body reader, without Azure.
async fn read_response(response: &'static [u8]) -> object_store::Result<Vec<u8>> {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let address = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut stream = loop {
            match listener.accept() {
                Ok((stream, _)) => break stream,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    assert!(Instant::now() < deadline, "client did not connect");
                    thread::sleep(Duration::from_millis(10));
                }
                Err(error) => panic!("accept failed: {error}"),
            }
        };
        // macOS inherits nonblocking mode from the listener, bypassing the read timeout.
        stream.set_nonblocking(false).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut request = [0; 4096];
        let size = stream.read(&mut request).unwrap();
        assert!(request[..size].starts_with(b"GET "));
        stream.write_all(response).unwrap();
    });
    let store = MicrosoftAzureBuilder::new()
        .with_account("devstoreaccount1")
        .with_container_name("test-container")
        .with_access_key("MDEyMzQ1Njc4OWFiY2RlZg==")
        .with_endpoint(format!("http://{address}"))
        .with_client_options(ClientOptions::new().with_allow_http(true))
        .with_retry(RetryConfig {
            max_retries: 0,
            ..Default::default()
        })
        .build()
        .unwrap();
    let result = tokio::time::timeout(Duration::from_secs(6), async {
        match store.get(&Path::from("metadata/root")).await {
            Ok(response) => response.bytes().await.map(|bytes| bytes.to_vec()),
            Err(error) => Err(error),
        }
    })
    .await
    .expect("Azure client did not finish");
    server.join().unwrap();
    result
}

#[tokio::test]
async fn azure_get_requires_length_and_rejects_incomplete_body() {
    let complete = b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nLast-Modified: Mon, 01 Jan 2024 00:00:00 GMT\r\nETag: \"test\"\r\nConnection: close\r\n\r\ntest";
    let missing = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nLast-Modified: Mon, 01 Jan 2024 00:00:00 GMT\r\nETag: \"test\"\r\nConnection: close\r\n\r\n4\r\ntest\r\n0\r\n\r\n";
    let truncated = b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nLast-Modified: Mon, 01 Jan 2024 00:00:00 GMT\r\nETag: \"test\"\r\nConnection: close\r\n\r\ntes";
    assert_eq!(read_response(complete).await.unwrap(), b"test");
    assert!(
        read_response(missing)
            .await
            .unwrap_err()
            .to_string()
            .contains("Content-Length")
    );
    assert!(read_response(truncated).await.is_err());
}
