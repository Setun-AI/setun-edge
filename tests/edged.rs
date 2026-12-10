//! `setun-edged` as real processes over UDP on loopback.

use ed25519_dalek::SigningKey;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpStream, UdpSocket};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

struct Daemon {
    child: Child,
    key: [u8; 32],
    dir: PathBuf,
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// `n` nodes sharing one peer table; `extra` goes to every daemon. Nodes
/// at an index in `down` are listed but never started.
fn group(n: usize, extra: &[&str], down: &[usize]) -> Vec<Option<Daemon>> {
    let seeds: Vec<[u8; 32]> = (0..n).map(|_| rand::random()).collect();
    let ports: Vec<u16> = (0..n)
        .map(|_| UdpSocket::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port())
        .collect();
    let peers: Vec<serde_json::Value> = (0..n)
        .map(|i| {
            let key = SigningKey::from_bytes(&seeds[i]).verifying_key().to_bytes();
            serde_json::json!({"name": format!("n{i}"), "pubkey": hex(&key),
                "udp": format!("127.0.0.1:{}", ports[i]), "weight": 1})
        })
        .collect();
    (0..n)
        .map(|i| {
            if down.contains(&i) {
                return None;
            }
            let dir = std::env::temp_dir().join(format!("edged-{}", hex(&rand::random::<[u8; 8]>())));
            std::fs::create_dir_all(dir.join(".setun")).unwrap();
            std::fs::write(dir.join(".setun/node.key"), hex(&seeds[i])).unwrap();
            std::fs::write(
                dir.join(".setun/edge-peers.json"),
                serde_json::json!({"peers": peers}).to_string(),
            )
            .unwrap();
            let mut child = Command::new(env!("CARGO_BIN_EXE_setun-edged"))
                .args(["--dir", dir.to_str().unwrap(), "--udp", &format!("127.0.0.1:{}", ports[i])])
                .args(extra)
                .stdout(Stdio::piped())
                .spawn()
                .unwrap();
            let mut ready = String::new();
            BufReader::new(child.stdout.take().unwrap()).read_line(&mut ready).unwrap();
            assert!(ready.contains("ready"), "{ready}");
            let key = SigningKey::from_bytes(&seeds[i]).verifying_key().to_bytes();
            Some(Daemon { child, key, dir })
        })
        .collect()
}

fn connect(daemon: &Daemon) -> TcpStream {
    let api: serde_json::Value =
        serde_json::from_slice(&std::fs::read(daemon.dir.join(".setun/edge.api")).unwrap()).unwrap();
    let mut stream = TcpStream::connect(api["addr"].as_str().unwrap()).unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    let token: Vec<u8> = (0..32)
        .map(|i| u8::from_str_radix(&api["token"].as_str().unwrap()[2 * i..2 * i + 2], 16).unwrap())
        .collect();
    frame(&mut stream, &token);
    stream
}

fn frame(stream: &mut TcpStream, body: &[u8]) {
    stream.write_all(&(body.len() as u32).to_be_bytes()).unwrap();
    stream.write_all(body).unwrap();
}

fn read(stream: &mut TcpStream) -> Vec<u8> {
    let mut len = [0u8; 4];
    stream.read_exact(&mut len).unwrap();
    let mut body = vec![0; u32::from_be_bytes(len) as usize];
    stream.read_exact(&mut body).unwrap();
    body
}

fn unicast(stream: &mut TcpStream, tag: u64, dest: &[u8; 32], payload: &[u8]) {
    let mut body = vec![1];
    body.extend_from_slice(&tag.to_be_bytes());
    body.extend_from_slice(dest);
    body.extend_from_slice(payload);
    frame(stream, &body);
}

fn received(origin: &[u8; 32], payload: &[u8]) -> Vec<u8> {
    [&[3u8][..], origin, payload].concat()
}

fn outcome(tag: u64, acked: bool) -> Vec<u8> {
    [&[4u8][..], &tag.to_be_bytes(), &[acked as u8]].concat()
}

#[test]
fn unicast_and_broadcast_between_three_daemons() {
    let nodes: Vec<Daemon> = group(3, &[], &[]).into_iter().flatten().collect();
    let mut clients: Vec<TcpStream> = nodes.iter().map(connect).collect();
    let big: Vec<u8> = (0..200_000u32).map(|i| (i * 31 % 251) as u8).collect();
    for (tag, payload) in [(7, &b"offer"[..]), (8, &big[..])] {
        unicast(&mut clients[0], tag, &nodes[1].key, payload);
        assert_eq!(read(&mut clients[1]), received(&nodes[0].key, payload));
        assert_eq!(read(&mut clients[0]), outcome(tag, true));
    }
    let mut body = vec![2];
    body.extend_from_slice(&big);
    frame(&mut clients[2], &body);
    for i in [0, 1] {
        assert_eq!(read(&mut clients[i]), received(&nodes[2].key, &big));
    }
    // A key outside the group is refused at once.
    unicast(&mut clients[0], 9, &[5; 32], b"x");
    assert_eq!(read(&mut clients[0]), outcome(9, false));
}

#[test]
fn loss_is_absorbed_and_a_dead_peer_is_reported() {
    let nodes = group(3, &["--loss", "0.2", "--delay-ms", "5", "--deadline-ms", "600"], &[2]);
    let dead = {
        // The third node is listed but not running; recover its key from the table.
        let table: serde_json::Value = serde_json::from_slice(
            &std::fs::read(nodes[0].as_ref().unwrap().dir.join(".setun/edge-peers.json")).unwrap(),
        )
        .unwrap();
        let text = table["peers"][2]["pubkey"].as_str().unwrap().to_owned();
        let mut key = [0u8; 32];
        for (i, byte) in key.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&text[2 * i..2 * i + 2], 16).unwrap();
        }
        key
    };
    let (a, b) = (nodes[0].as_ref().unwrap(), nodes[1].as_ref().unwrap());
    let (mut ca, mut cb) = (connect(a), connect(b));
    let payload: Vec<u8> = (0..50_000u32).map(|i| (i % 253) as u8).collect();
    for tag in 0..20 {
        unicast(&mut ca, tag, &b.key, &payload);
        assert_eq!(read(&mut cb), received(&a.key, &payload));
        assert_eq!(read(&mut ca), outcome(tag, true));
    }
    unicast(&mut ca, 99, &dead, b"anyone there");
    assert_eq!(read(&mut ca), outcome(99, false));
}
