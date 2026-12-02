//! Integration tests for published ports.
//!
//! These tests require KVM (or libkrun on macOS). The `#[msb_test]` attribute
//! marks them `#[ignore]`, so plain `cargo test --workspace` skips them.

#![cfg(feature = "net")]

use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;

use microsandbox::{NetworkPolicy, Sandbox};
use test_utils::msb_test;
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream, UdpSocket};

//--------------------------------------------------------------------------------------------------
// Constants
//--------------------------------------------------------------------------------------------------

const UDP_ECHO_LOG_PATH: &str = "/tmp/udp-echo.log";
const UDP_ECHO_READY_PATH: &str = "/tmp/udp-echo.ready";

/// No Content-Length: the client must receive EOF to finish reading.
const CLOSE_DELIMITED_RESPONSE: &[u8] = b"HTTP/1.0 200 OK\r\n\r\nhi";

//--------------------------------------------------------------------------------------------------
// Functions
//--------------------------------------------------------------------------------------------------

async fn stop_and_remove(name: &str) {
    let handle = Sandbox::get(name).await.expect("get");
    handle.stop().await.expect("stop");
    let _ = Sandbox::remove(name).await;
}

#[msb_test]
async fn udp_published_port_round_trips() {
    let name = "network-ports-udp";
    let host_port = reserve_udp_port().await;
    let guest_port = 5353;

    let sandbox = Sandbox::builder(name)
        .image("ghcr.io/superradcompany/ci/python:3.12-alpine")
        .cpus(1)
        .memory(512)
        .port_udp(host_port, guest_port)
        .replace()
        .network(|n| n.policy(NetworkPolicy::allow_all()))
        .create()
        .await
        .expect("create sandbox");

    sandbox
        .shell(format!(
            "rm -f {UDP_ECHO_READY_PATH} {UDP_ECHO_LOG_PATH}; \
             python3 -c \"{}\" >{UDP_ECHO_LOG_PATH} 2>&1 &",
            udp_echo_server_py(guest_port)
        ))
        .await
        .expect("start UDP echo server");
    wait_for_udp_echo_server(&sandbox).await;

    let guest_probe = sandbox
        .shell(format!("python3 -c \"{}\"", udp_echo_client_py(guest_port)))
        .await
        .expect("probe UDP echo server inside guest");
    let guest_stdout = guest_probe.stdout().unwrap_or_default();
    let guest_stderr = guest_probe.stderr().unwrap_or_default();
    assert!(
        guest_probe.status().success,
        "guest UDP probe failed: stdout=`{guest_stdout}` stderr=`{guest_stderr}` server-log=`{}`",
        read_udp_echo_log(&sandbox).await
    );
    assert_eq!(guest_stdout.trim(), "guest:probe");

    let socket = UdpSocket::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
        .await
        .expect("bind host UDP client");
    let server = SocketAddr::from((Ipv4Addr::LOCALHOST, host_port));
    let mut buf = [0u8; 64];
    let mut received = None;

    for _ in 0..20 {
        socket
            .send_to(b"ping", server)
            .await
            .expect("send UDP datagram");
        match tokio::time::timeout(Duration::from_millis(250), socket.recv_from(&mut buf)).await {
            Ok(Ok((n, _))) => {
                received = Some(buf[..n].to_vec());
                break;
            }
            _ => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }

    let diagnostics = if received.is_none() {
        sandbox
            .shell(format!(
                "cat {UDP_ECHO_LOG_PATH} 2>/dev/null || true; \
                 ip addr show dev eth0 || true"
            ))
            .await
            .ok()
            .and_then(|output| output.stdout().ok())
            .unwrap_or_default()
    } else {
        String::new()
    };

    stop_and_remove(name).await;

    assert_eq!(
        received.as_deref(),
        Some(b"guest:ping".as_slice()),
        "UDP echo diagnostics:\n{diagnostics}",
    );
}

/// Regression for #1705: close-delimited HTTP must deliver EOF.
#[msb_test]
async fn tcp_published_port_delivers_guest_close_to_host() {
    let name = "network-ports-tcp-guest-close";
    let host_port = reserve_tcp_port().await;
    let guest_port = 8080;

    let sandbox = Sandbox::builder(name)
        .image("ghcr.io/superradcompany/ci/alpine")
        .cpus(1)
        .memory(512)
        .port(host_port, guest_port)
        .replace()
        .create()
        .await
        .expect("create sandbox");

    sandbox
        .shell(format!(
            "printf 'HTTP/1.0 200 OK\\r\\n\\r\\nhi' | nc -l -p {guest_port} >/dev/null 2>&1 &"
        ))
        .await
        .expect("start one-shot TCP server");
    wait_for_tcp_listener(&sandbox, guest_port).await;

    let result = tokio::time::timeout(Duration::from_secs(10), async {
        let mut stream =
            TcpStream::connect(SocketAddr::from((Ipv4Addr::LOCALHOST, host_port))).await?;
        let mut body = Vec::new();
        stream.read_to_end(&mut body).await?;
        Ok::<_, std::io::Error>(body)
    })
    .await;

    stop_and_remove(name).await;

    let body = result
        .expect("host client did not see EOF after the guest closed")
        .expect("read from published port");
    assert_eq!(body, CLOSE_DELIMITED_RESPONSE);
}

async fn wait_for_tcp_listener(sandbox: &Sandbox, port: u16) {
    for _ in 0..50 {
        let ready = sandbox
            .shell(format!(
                "netstat -tln 2>/dev/null | grep -q ':{port} ' && echo ready || true"
            ))
            .await
            .expect("check TCP listener readiness");
        if ready.stdout().unwrap_or_default().trim() == "ready" {
            return;
        }

        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    panic!("TCP listener on guest port {port} did not become ready");
}

async fn wait_for_udp_echo_server(sandbox: &Sandbox) {
    for _ in 0..50 {
        let ready = sandbox
            .shell(format!(
                "test -f {UDP_ECHO_READY_PATH} && echo ready || true"
            ))
            .await
            .expect("check UDP echo readiness");
        if ready.stdout().unwrap_or_default().trim() == "ready" {
            return;
        }

        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    panic!(
        "UDP echo server did not become ready; log:\n{}",
        read_udp_echo_log(sandbox).await
    );
}

async fn read_udp_echo_log(sandbox: &Sandbox) -> String {
    sandbox
        .shell(format!("cat {UDP_ECHO_LOG_PATH} 2>/dev/null || true"))
        .await
        .ok()
        .and_then(|output| output.stdout().ok())
        .unwrap_or_default()
}

async fn reserve_tcp_port() -> u16 {
    let listener = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
        .await
        .expect("reserve TCP port");
    listener.local_addr().expect("local TCP addr").port()
}

async fn reserve_udp_port() -> u16 {
    let socket = UdpSocket::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
        .await
        .expect("reserve UDP port");
    socket.local_addr().expect("local UDP addr").port()
}

fn udp_echo_server_py(port: u16) -> String {
    format!(
        "import pathlib, socket\n\
         s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)\n\
         s.bind(('0.0.0.0', {port}))\n\
         pathlib.Path('{UDP_ECHO_READY_PATH}').write_text('ready')\n\
         while True:\n\
         \tm, r = s.recvfrom(65535)\n\
         \ts.sendto(b'guest:' + m, r)"
    )
}

fn udp_echo_client_py(port: u16) -> String {
    format!(
        "import socket\n\
         s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)\n\
         s.settimeout(2.0)\n\
         s.sendto(b'probe', ('127.0.0.1', {port}))\n\
         print(s.recvfrom(65535)[0].decode())"
    )
}
