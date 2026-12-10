//! `setun-edged`: one edge node. Owns the UDP socket and the caster, and
//! gives a local program a small socket API to send and receive messages.
//!
//! ```text
//! setun-edged --dir DIR --udp HOST:PORT [--delay-ms F] [--jitter-ms F]
//!             [--loss F] [--rto-ms N] [--deadline-ms N] [--seed N]
//! ```
//!
//! `DIR/.setun/node.key` is the node's ed25519 seed in hex (the file Setun
//! writes). `DIR/.setun/edge-peers.json` lists every node of the group,
//! this one included: `{"peers":[{"name","pubkey","udp","weight"}]}`. All
//! nodes must hold the same list. The daemon writes `DIR/.setun/edge.api`
//! (mode 0600) with the API address and a token.
//!
//! API: TCP on loopback, frames of `u32 length (big-endian) + body`. The
//! first frame from a client is the 32-byte token. Then:
//!
//! ```text
//! client: 1 | tag u64 | dest pubkey 32 | payload     unicast
//! client: 2 | payload                                broadcast
//! daemon: 3 | origin pubkey 32 | payload             received
//! daemon: 4 | tag u64 | 1 acknowledged, 0 gave up    unicast outcome
//! ```
//!
//! `--delay-ms`, `--jitter-ms` and `--loss` hold or drop every outgoing
//! datagram, to model a long or lossy link on one machine.

use ed25519_dalek::{SigningKey, VerifyingKey};
use rand::{rngs::StdRng, Rng, SeedableRng};
use setun_edge::cast::{Caster, Config, Event, Peer, Redundancy};
use setun_edge::wire::MsgId;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, ToSocketAddrs, UdpSocket};
use std::os::fd::AsRawFd;
use std::os::unix::fs::OpenOptionsExt;
use std::path::PathBuf;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

/// Direct sends carry this much repair up front, as `fec` in the testnet.
const UNICAST: Redundancy = Redundancy {
    factor: 1.3,
    margin: 3.0,
};
const MAX_FRAME: usize = (16 << 20) + 64;

fn now_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock before 1970")
        .as_nanos() as u64
}

type Held = Reverse<(u64, u64, u16, Vec<u8>)>;

struct Node {
    caster: Mutex<Caster>,
    sock: UdpSocket,
    addrs: Vec<SocketAddr>,
    keys: Vec<[u8; 32]>,
    clients: Mutex<Vec<(u64, TcpStream)>>,
    /// Unicasts whose outcome a client is waiting for.
    pending: Mutex<HashMap<MsgId, (u64, u64)>>,
    held: Mutex<(BinaryHeap<Held>, u64)>,
    wake: Condvar,
    rng: Mutex<StdRng>,
    delay_ns: u64,
    jitter_ns: u64,
    loss: f64,
    rto_ns: u64,
}

impl Node {
    /// Send, or hold for the modelled link delay, or drop.
    fn transmit(&self, out: Vec<(u16, Vec<u8>)>) {
        for (to, bytes) in out {
            let mut wait = self.delay_ns;
            if self.loss > 0.0 || self.jitter_ns > 0 {
                let mut rng = self.rng.lock().unwrap();
                if self.loss > 0.0 && rng.gen::<f64>() < self.loss {
                    continue;
                }
                if self.jitter_ns > 0 {
                    wait += (-(1.0 - rng.gen::<f64>()).ln() * self.jitter_ns as f64) as u64;
                }
            }
            if wait == 0 {
                let _ = self.sock.send_to(&bytes, self.addrs[to as usize]);
            } else {
                let mut held = self.held.lock().unwrap();
                held.1 += 1;
                let seq = held.1;
                held.0.push(Reverse((now_ns() + wait, seq, to, bytes)));
                self.wake.notify_one();
            }
        }
    }

    fn release_held(&self) {
        let mut held = self.held.lock().unwrap();
        loop {
            let now = now_ns();
            match held.0.peek() {
                Some(Reverse((at, ..))) if *at <= now => {
                    let Reverse((_, _, to, bytes)) = held.0.pop().unwrap();
                    let _ = self.sock.send_to(&bytes, self.addrs[to as usize]);
                }
                Some(Reverse((at, ..))) => {
                    let wait = Duration::from_nanos(*at - now);
                    held = self.wake.wait_timeout(held, wait).unwrap().0;
                }
                None => held = self.wake.wait(held).unwrap(),
            }
        }
    }

    fn to_client(&self, only: Option<u64>, body: &[u8]) {
        let mut clients = self.clients.lock().unwrap();
        clients.retain_mut(|(id, stream)| {
            if only.is_some_and(|o| o != *id) {
                return true;
            }
            stream
                .write_all(&(body.len() as u32).to_be_bytes())
                .and_then(|_| stream.write_all(body))
                .is_ok()
        });
    }

    fn outcome(&self, msg_id: &MsgId, acked: bool) {
        if let Some((client, tag)) = self.pending.lock().unwrap().remove(msg_id) {
            let mut body = vec![4];
            body.extend_from_slice(&tag.to_be_bytes());
            body.push(acked as u8);
            self.to_client(Some(client), &body);
        }
    }

    fn receive(&self) {
        let mut buf = [0u8; 2048];
        loop {
            let Ok((n, _)) = self.sock.recv_from(&mut buf) else {
                continue;
            };
            let mut out = Vec::new();
            let event = self.caster.lock().unwrap().on_datagram(
                now_ns(),
                &buf[..n],
                &mut |to, bytes| out.push((to, bytes.to_vec())),
            );
            self.transmit(out);
            match event {
                Some(Event::Delivered { origin, data, .. }) => {
                    let mut body = Vec::with_capacity(33 + data.len());
                    body.push(3);
                    body.extend_from_slice(&self.keys[origin as usize]);
                    body.extend_from_slice(&data);
                    self.to_client(None, &body);
                }
                Some(Event::Acked { msg_id, .. }) => self.outcome(&msg_id, true),
                None => {}
            }
        }
    }

    /// Unicast retries, and unicasts that passed their deadline unanswered.
    fn timers(&self) {
        loop {
            std::thread::sleep(Duration::from_millis(2));
            let mut out = Vec::new();
            let gone: Vec<MsgId> = {
                let mut caster = self.caster.lock().unwrap();
                caster.poll(now_ns(), &mut |to, bytes| out.push((to, bytes.to_vec())));
                let pending = self.pending.lock().unwrap();
                pending
                    .keys()
                    .filter(|id| !caster.is_pending(id))
                    .copied()
                    .collect()
            };
            self.transmit(out);
            for id in gone {
                self.outcome(&id, false);
            }
        }
    }

    fn client(&self, id: u64, mut stream: TcpStream, token: &[u8]) -> Option<()> {
        if read_frame(&mut stream)? != token {
            return None;
        }
        self.clients
            .lock()
            .unwrap()
            .push((id, stream.try_clone().ok()?));
        loop {
            let frame = read_frame(&mut stream)?;
            let mut out = Vec::new();
            let mut emit = |to: u16, bytes: &[u8]| out.push((to, bytes.to_vec()));
            match frame.first()? {
                1 if frame.len() >= 41 => {
                    let tag = u64::from_be_bytes(frame[1..9].try_into().unwrap());
                    let dest = self.keys.iter().position(|k| k[..] == frame[9..41]);
                    let payload = &frame[41..];
                    let mut caster = self.caster.lock().unwrap();
                    match dest {
                        Some(dest) if dest as u16 != caster.index() && !payload.is_empty() => {
                            let msg_id = caster.unicast(
                                now_ns(),
                                dest as u16,
                                payload,
                                UNICAST,
                                self.rto_ns,
                                &mut emit,
                            );
                            self.pending.lock().unwrap().insert(msg_id, (id, tag));
                        }
                        _ => {
                            drop(caster);
                            let mut body = vec![4];
                            body.extend_from_slice(&tag.to_be_bytes());
                            body.push(0);
                            self.to_client(Some(id), &body);
                        }
                    }
                }
                2 if frame.len() > 1 && self.keys.len() > 1 => {
                    let mut caster = self.caster.lock().unwrap();
                    caster.broadcast(now_ns(), &frame[1..], &mut emit);
                }
                _ => return None,
            }
            self.transmit(out);
        }
    }
}

fn read_frame(stream: &mut TcpStream) -> Option<Vec<u8>> {
    let mut len = [0u8; 4];
    stream.read_exact(&mut len).ok()?;
    let len = u32::from_be_bytes(len) as usize;
    if len > MAX_FRAME {
        return None;
    }
    let mut frame = vec![0; len];
    stream.read_exact(&mut frame).ok()?;
    Some(frame)
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex32(text: &str) -> Option<[u8; 32]> {
    let text = text.trim();
    if text.len() != 64 || !text.is_ascii() {
        return None;
    }
    let mut out = [0u8; 32];
    for (i, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[2 * i..2 * i + 2], 16).ok()?;
    }
    Some(out)
}

fn fail(message: &str) -> ! {
    eprintln!("setun-edged: {message}");
    std::process::exit(2)
}

fn main() {
    let mut args: HashMap<String, String> = HashMap::new();
    let mut words = std::env::args().skip(1);
    while let Some(key) = words.next() {
        let value = words
            .next()
            .unwrap_or_else(|| fail("every option takes a value"));
        args.insert(key, value);
    }
    let number = |key: &str, default: f64| -> f64 {
        args.get(key).map_or(default, |v| {
            v.parse()
                .unwrap_or_else(|_| fail(&format!("{key} must be a number")))
        })
    };
    let dir = PathBuf::from(args.get("--dir").unwrap_or_else(|| fail("--dir is required")))
        .join(".setun");
    let udp = args
        .get("--udp")
        .unwrap_or_else(|| fail("--udp is required"));

    let seed = std::fs::read_to_string(dir.join("node.key"))
        .ok()
        .and_then(|t| unhex32(&t))
        .unwrap_or_else(|| fail("cannot read .setun/node.key"));
    let sk = SigningKey::from_bytes(&seed);
    let listed: serde_json::Value = std::fs::read(dir.join("edge-peers.json"))
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_else(|| fail("cannot read .setun/edge-peers.json"));
    // Every node sorts by key, so all hold the same table in the same order.
    let mut table: Vec<([u8; 32], Peer, SocketAddr)> = listed["peers"]
        .as_array()
        .unwrap_or_else(|| fail("edge-peers.json has no peers"))
        .iter()
        .map(|p| {
            let entry = (|| {
                let key = unhex32(p["pubkey"].as_str()?)?;
                let addr = p["udp"].as_str()?.to_socket_addrs().ok()?.next()?;
                let peer = Peer {
                    name: p["name"].as_str()?.to_owned(),
                    key: VerifyingKey::from_bytes(&key).ok()?,
                    weight: p["weight"].as_u64().unwrap_or(1) as u32,
                };
                Some((key, peer, addr))
            })();
            entry.unwrap_or_else(|| fail("malformed entry in edge-peers.json"))
        })
        .collect();
    table.sort_by_key(|(key, ..)| *key);
    if !table.iter().any(|(key, ..)| *key == sk.verifying_key().to_bytes()) {
        fail("this node's key is not in edge-peers.json");
    }

    let sock = UdpSocket::bind(udp).unwrap_or_else(|_| fail("cannot bind the UDP address"));
    let size: libc::c_int = 4 << 20;
    for opt in [libc::SO_RCVBUF, libc::SO_SNDBUF] {
        // Best effort: a smaller buffer only makes real drops more likely.
        unsafe {
            libc::setsockopt(
                sock.as_raw_fd(),
                libc::SOL_SOCKET,
                opt,
                (&size as *const libc::c_int).cast(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );
        }
    }
    let delay_ns = (number("--delay-ms", 0.0) * 1e6) as u64;
    let jitter_ns = (number("--jitter-ms", 0.0) * 1e6) as u64;
    let config = Config {
        unicast_deadline_ns: (number("--deadline-ms", 5000.0) * 1e6) as u64,
        ..Config::default()
    };
    let default_rto = (2 * delay_ns + 8 * jitter_ns) as f64 / 1e6 + 20.0;
    let node = Arc::new(Node {
        caster: Mutex::new(Caster::new(
            sk.clone(),
            table.iter().map(|(_, peer, _)| peer.clone()).collect(),
            config,
        )),
        sock,
        addrs: table.iter().map(|(.., addr)| *addr).collect(),
        keys: table.iter().map(|(key, ..)| *key).collect(),
        clients: Mutex::new(Vec::new()),
        pending: Mutex::new(HashMap::new()),
        held: Mutex::new((BinaryHeap::new(), 0)),
        wake: Condvar::new(),
        rng: Mutex::new(StdRng::seed_from_u64(number("--seed", 1.0) as u64)),
        delay_ns,
        jitter_ns,
        loss: number("--loss", 0.0),
        rto_ns: (number("--rto-ms", default_rto) * 1e6) as u64,
    });

    let listener =
        TcpListener::bind("127.0.0.1:0").unwrap_or_else(|_| fail("cannot bind the API socket"));
    let api = listener.local_addr().unwrap();
    let token: [u8; 32] = rand::random();
    let temp = dir.join(format!("edge.api.{}", std::process::id()));
    let written = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&temp)
        .and_then(|mut f| {
            f.write_all(
                serde_json::json!({"addr": api.to_string(), "token": hex(&token)})
                    .to_string()
                    .as_bytes(),
            )
        })
        .and_then(|_| std::fs::rename(&temp, dir.join("edge.api")));
    if written.is_err() {
        fail("cannot write .setun/edge.api");
    }
    println!(
        "{}",
        serde_json::json!({"edged": "ready", "udp": node.sock.local_addr().unwrap().to_string(),
            "api": api.to_string(), "pubkey": hex(&sk.verifying_key().to_bytes()), "peers": node.keys.len()})
    );

    let tasks: [fn(&Node); 3] = [Node::receive, Node::timers, Node::release_held];
    for task in tasks {
        let node = node.clone();
        std::thread::spawn(move || task(&node));
    }
    for (id, stream) in listener.incoming().flatten().enumerate() {
        let node = node.clone();
        std::thread::spawn(move || {
            let _ = stream.set_nodelay(true);
            node.client(id as u64, stream, &token);
            node.clients.lock().unwrap().retain(|(c, _)| *c != id as u64);
            node.pending.lock().unwrap().retain(|_, (c, _)| *c != id as u64);
        });
    }
}
