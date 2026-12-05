///////////////////////////////////////////////////////////////////////////////
//
//  Copyright 2018-2026 Robonomics Network <research@robonomics.network>
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
//
///////////////////////////////////////////////////////////////////////////////
//! End-to-end tests for the relay and diagnostic commands.

use base64::{engine::general_purpose::STANDARD, Engine};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

const BIN: &str = env!("CARGO_BIN_EXE_edge");

fn edge() -> Command {
    let mut command = Command::new(BIN);
    command.arg("pubsub");
    command
}

struct Relay(Child);

impl Drop for Relay {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn cli_identity_and_failures() {
    let dir = tempfile::tempdir().unwrap();
    let key = dir.path().join("key");
    let created = edge().args(["keygen", "--out"]).arg(&key).output().unwrap();
    assert!(created.status.success());
    let id = edge()
        .args(["id", "--identity"])
        .arg(&key)
        .output()
        .unwrap();
    assert!(id.status.success());
    assert_eq!(id.stdout, created.stdout);
    assert!(!edge()
        .args(["keygen", "--out"])
        .arg(&key)
        .output()
        .unwrap()
        .status
        .success());
    for arg in ["--help", "-h"] {
        assert!(edge().arg(arg).output().unwrap().status.success());
    }
    for subcommand in ["relay", "id", "keygen", "watch", "publish", "peers"] {
        assert!(edge()
            .args([subcommand, "--help"])
            .output()
            .unwrap()
            .status
            .success());
    }
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let address = format!("/ip4/127.0.0.1/tcp/{port}");
    let output = edge()
        .args([
            "watch",
            "--topic",
            "test",
            "--peer",
            &address,
            "--timeout",
            "2",
        ])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let output = edge()
        .args([
            "peers",
            "--topic",
            "test",
            "--peer",
            &address,
            "--timeout",
            "2",
        ])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("connection failed"));
}

#[test]
fn relay_rejects_duplicate_topics_before_startup() {
    let output = edge()
        .args([
            "relay",
            "--listen",
            "/ip4/127.0.0.1/tcp/0",
            "--topic",
            "test",
            "--topic",
            "test",
        ])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("unique"));
}

#[test]
fn publish_reaches_remote_watcher_without_changing_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let key = dir.path().join("key");
    let keygen = edge().args(["keygen", "--out"]).arg(&key).output().unwrap();
    assert!(
        keygen.status.success(),
        "{}",
        String::from_utf8_lossy(&keygen.stderr)
    );
    let id = String::from_utf8(keygen.stdout).unwrap().trim().to_owned();
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let metrics_port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let metrics = format!("127.0.0.1:{metrics_port}");
    let listen = format!("/ip4/127.0.0.1/tcp/{port}");
    let peer = format!("{listen}/p2p/{id}");
    let _relay = Relay(
        edge()
            .args([
                "relay",
                "--listen",
                &listen,
                "--topic",
                "test",
                "--metrics",
                &metrics,
                "--identity",
            ])
            .arg(&key)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    for _ in 0..100 {
        if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let peers = edge()
        .args(["peers", "--topic", "test", "--peer", &peer, "--json"])
        .output()
        .unwrap();
    assert!(
        peers.status.success(),
        "{}",
        String::from_utf8_lossy(&peers.stderr)
    );
    let peer_json: serde_json::Value = serde_json::from_slice(&peers.stdout).unwrap();
    assert_eq!(peer_json["peer"], id);
    let unrelated = edge()
        .args(["peers", "--topic", "unrelated", "--peer", &peer, "--json"])
        .output()
        .unwrap();
    assert!(
        unrelated.status.success(),
        "{}",
        String::from_utf8_lossy(&unrelated.stderr)
    );
    assert!(unrelated.stdout.is_empty());
    let watcher = edge()
        .args([
            "watch",
            "--topic",
            "test",
            "--peer",
            &peer,
            "--json",
            "--timeout",
            "8",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_secs(2));
    let mut publisher = edge()
        .args([
            "publish",
            "--topic",
            "test",
            "--peer",
            &peer,
            "--timeout",
            "5",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    publisher
        .stdin
        .take()
        .unwrap()
        .write_all(&[0, 255, 42, 10])
        .unwrap();
    let published = publisher.wait_with_output().unwrap();
    assert!(
        published.status.success(),
        "{}",
        String::from_utf8_lossy(&published.stderr)
    );
    let watched = watcher.wait_with_output().unwrap();
    assert!(
        watched.status.success(),
        "{}",
        String::from_utf8_lossy(&watched.stderr)
    );
    let message: serde_json::Value = serde_json::from_slice(&watched.stdout).unwrap();
    assert_eq!(message["topic"], "test");
    assert_eq!(
        STANDARD.decode(message["data"].as_str().unwrap()).unwrap(),
        [0, 255, 42, 10]
    );
    let mut socket = std::net::TcpStream::connect(&metrics).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    socket
        .write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .unwrap();
    let mut response = String::new();
    socket.read_to_string(&mut response).unwrap();
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(response.contains("edge_pubsub_process_resident_memory_bytes"));
    assert!(response.contains("edge_pubsub_gossipsub_topic_msg_recv_counts"));
    assert!(response.contains("edge_pubsub_connections{transport=\"tcp\"}"));
}

#[test]
fn publish_timeout_includes_blocked_stdin() {
    let mut child = edge()
        .args([
            "publish",
            "--topic",
            "test",
            "--peer",
            "/ip4/127.0.0.1/tcp/1",
            "--timeout",
            "1",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let _stdin = child.stdin.take().unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while child.try_wait().unwrap().is_none() {
        if std::time::Instant::now() >= deadline {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("publish did not time out while stdin remained open");
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let output = child.wait_with_output().unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("timed out"));
}

#[test]
fn websocket_publish_crosses_bootstrapped_relays() {
    let dir = tempfile::tempdir().unwrap();
    let first_key = dir.path().join("first");
    let second_key = dir.path().join("second");
    let make_key = |path: &std::path::Path| {
        let output = edge().args(["keygen", "--out"]).arg(path).output().unwrap();
        assert!(output.status.success());
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    };
    let first_id = make_key(&first_key);
    let second_id = make_key(&second_key);
    let first_port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let second_port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let metrics_port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let metrics = format!("127.0.0.1:{metrics_port}");
    let first_listen = format!("/ip4/127.0.0.1/tcp/{first_port}");
    let second_listen = format!("/ip4/127.0.0.1/tcp/{second_port}/ws");
    let first_peer = format!("{first_listen}/p2p/{first_id}");
    let second_peer = format!("{second_listen}/p2p/{second_id}");
    let _first = Relay(
        edge()
            .args([
                "relay",
                "--listen",
                &first_listen,
                "--topic",
                "test",
                "--metrics",
                "127.0.0.1:0",
                "--identity",
            ])
            .arg(first_key)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    for _ in 0..100 {
        if std::net::TcpStream::connect(("127.0.0.1", first_port)).is_ok() {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let _second = Relay(
        edge()
            .args([
                "relay",
                "--listen",
                &second_listen,
                "--topic",
                "test",
                "--bootstrap",
                &first_peer,
                "--metrics",
                &metrics,
                "--identity",
            ])
            .arg(second_key)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    for _ in 0..100 {
        if std::net::TcpStream::connect(("127.0.0.1", second_port)).is_ok() {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let watcher = edge()
        .args([
            "watch",
            "--topic",
            "test",
            "--peer",
            &first_peer,
            "--json",
            "--timeout",
            "12",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_secs(3));
    let mut publisher = edge()
        .args([
            "publish",
            "--topic",
            "test",
            "--peer",
            &second_peer,
            "--timeout",
            "8",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    publisher
        .stdin
        .take()
        .unwrap()
        .write_all(b"across-relays")
        .unwrap();
    let published = publisher.wait_with_output().unwrap();
    assert!(
        published.status.success(),
        "{}",
        String::from_utf8_lossy(&published.stderr)
    );
    let watched = watcher.wait_with_output().unwrap();
    assert!(
        watched.status.success(),
        "{}",
        String::from_utf8_lossy(&watched.stderr)
    );
    let message: serde_json::Value = serde_json::from_slice(&watched.stdout).unwrap();
    assert_eq!(
        STANDARD.decode(message["data"].as_str().unwrap()).unwrap(),
        b"across-relays"
    );
    let mut socket = std::net::TcpStream::connect(&metrics).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    socket
        .write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .unwrap();
    let mut response = String::new();
    socket.read_to_string(&mut response).unwrap();
    assert!(
        response.contains("edge_pubsub_connections{transport=\"websocket\"}"),
        "{response}"
    );
}

/// Start a relay serving `test` on a free loopback port and wait until it
/// accepts connections. Returns the relay guard, its address and its peer
/// multiaddr.
fn start_relay(dir: &std::path::Path) -> (Relay, String) {
    let key = dir.join("key");
    let keygen = edge().args(["keygen", "--out"]).arg(&key).output().unwrap();
    assert!(keygen.status.success());
    let id = String::from_utf8(keygen.stdout).unwrap().trim().to_owned();
    let free_port = || {
        TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    };
    let port = free_port();
    let metrics = format!("127.0.0.1:{}", free_port());
    let listen = format!("/ip4/127.0.0.1/tcp/{port}");
    let relay = Relay(
        edge()
            .args([
                "relay",
                "--listen",
                &listen,
                "--topic",
                "test",
                "--metrics",
                &metrics,
                "--identity",
            ])
            .arg(&key)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    for _ in 0..100 {
        if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    (relay, format!("{listen}/p2p/{id}"))
}

fn publish(peer: &str, payload: &[u8]) {
    let mut publisher = edge()
        .args([
            "publish",
            "--topic",
            "test",
            "--peer",
            peer,
            "--timeout",
            "5",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    publisher.stdin.take().unwrap().write_all(payload).unwrap();
    let output = publisher.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn watch_raw(peer: &str, extra: &[&str]) -> Child {
    edge()
        .args(["watch", "--topic", "test", "--peer", peer, "--timeout", "8"])
        .args(extra)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap()
}

#[test]
fn watch_raw_output_is_byte_exact_and_newline_is_explicit() {
    let dir = tempfile::tempdir().unwrap();
    let (_relay, peer) = start_relay(dir.path());
    let payload = [0, 255, 42, 10, 13];

    let raw = watch_raw(&peer, &[]);
    std::thread::sleep(Duration::from_secs(2));
    publish(&peer, &payload);
    let raw = raw.wait_with_output().unwrap();
    assert!(raw.status.success());
    assert_eq!(raw.stdout, payload);

    let framed = watch_raw(&peer, &["--newline"]);
    std::thread::sleep(Duration::from_secs(2));
    publish(&peer, &[1, 2, 3]);
    let framed = framed.wait_with_output().unwrap();
    assert!(framed.status.success());
    assert_eq!(framed.stdout, [1, 2, 3, b'\n']);
}

#[test]
fn identical_payloads_on_one_topic_are_delivered_once() {
    let dir = tempfile::tempdir().unwrap();
    let (_relay, peer) = start_relay(dir.path());
    let watcher = watch_raw(&peer, &["--json", "--count", "2"]);
    std::thread::sleep(Duration::from_secs(2));
    // Separate publisher processes have distinct identities and sequence
    // numbers, so only the topic-aware message ID can suppress the second copy.
    publish(&peer, b"same bytes");
    publish(&peer, b"same bytes");
    let watched = watcher.wait_with_output().unwrap();
    assert!(
        !watched.status.success(),
        "second copy must not be delivered"
    );
    let lines = String::from_utf8(watched.stdout).unwrap();
    assert_eq!(lines.lines().count(), 1, "{lines}");
}

#[cfg(unix)]
#[test]
fn relay_exits_cleanly_on_sigterm() {
    let dir = tempfile::tempdir().unwrap();
    let (mut relay, _peer) = start_relay(dir.path());
    let pid = relay.0.id().to_string();
    let status = Command::new("kill").args(["-TERM", &pid]).status().unwrap();
    assert!(status.success());
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(status) = relay.0.try_wait().unwrap() {
            assert!(status.success(), "{status:?}");
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "relay ignored SIGTERM"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}
