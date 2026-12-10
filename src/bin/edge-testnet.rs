//! Local testnet: six nodes, one busy-polling thread and one UDP socket
//! each, on 127.0.0.1. Every datagram really crosses the kernel; the only
//! simulated part is geography. A sender holds each datagram for the
//! modelled fibre delay of its link (plus jitter), or drops it, before it
//! goes on the loopback wire.
//!
//! It sends frame-sized messages from Lisbon to Vladivostok three ways and
//! reports latency against the propagation floor:
//!   arq   direct, no redundancy, resend on timeout (what TCP-like transports do)
//!   fec   direct, erasure-coded
//!   cast  two-hop coded broadcast through every other node

use rand::{rngs::StdRng, Rng, SeedableRng};
use setun_edge::cast::{Caster, Config, Event, Redundancy};
use setun_edge::links::{km, Links, EURASIA, FIBRE_KM_PER_MS, VACUUM_KM_PER_MS};
use setun_edge::sim::keys_and_peers;
use setun_edge::wire::MsgId;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::net::{SocketAddr, UdpSocket};
use std::os::fd::AsRawFd;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender, TryRecvError};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

const ORIGIN: u16 = 0;
const DEST: u16 = (EURASIA.len() - 1) as u16;
const ROUTE_FACTOR: f64 = 1.3;
const FEC: Redundancy = Redundancy {
    factor: 1.3,
    margin: 3.0,
};

static SENT: AtomicU64 = AtomicU64::new(0);

fn now_ns() -> u64 {
    static START: OnceLock<Instant> = OnceLock::new();
    START.get_or_init(Instant::now).elapsed().as_nanos() as u64
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Mode {
    Arq,
    Fec,
    Cast,
}

enum Cmd {
    Links(Arc<Links>),
    Send {
        mode: Mode,
        payload: Arc<Vec<u8>>,
        rto_ns: u64,
        tag: u64,
    },
    Stop,
}

enum Report {
    Sent {
        tag: u64,
        id: MsgId,
    },
    Delivered {
        node: u16,
        id: MsgId,
        sent_ns: u64,
        at_ns: u64,
    },
}

/// What handling one received datagram involved, for the per-hop timings.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Work {
    Chunk,
    Forward,
    Verify,
    Decode,
    VerifyDeliver,
}

fn socket() -> UdpSocket {
    let s = UdpSocket::bind("127.0.0.1:0").expect("bind");
    s.set_nonblocking(true).unwrap();
    let size: libc::c_int = 4 << 20;
    for opt in [libc::SO_RCVBUF, libc::SO_SNDBUF] {
        // Best effort: a smaller buffer only makes real drops more likely.
        unsafe {
            libc::setsockopt(
                s.as_raw_fd(),
                libc::SOL_SOCKET,
                opt,
                (&size as *const libc::c_int).cast(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );
        }
    }
    s
}

fn prefer_fast_cores() {
    #[cfg(target_os = "macos")]
    unsafe {
        libc::pthread_set_qos_class_self_np(libc::qos_class_t::QOS_CLASS_USER_INTERACTIVE, 0);
    }
}

type Held = Reverse<(u64, u64, u16, Vec<u8>)>;

struct Wire {
    me: usize,
    links: Arc<Links>,
    rng: StdRng,
    held: BinaryHeap<Held>,
    seq: u64,
    emitted: u32,
}

impl Wire {
    /// Hold a datagram for its link's delay, or lose it.
    fn emit(&mut self, to: u16, bytes: &[u8]) {
        let now = now_ns();
        self.emitted += 1;
        SENT.fetch_add(1, Ordering::Relaxed);
        if let Some(delay) = self.links.sample(self.me, to as usize, &mut self.rng) {
            self.seq += 1;
            self.held
                .push(Reverse((now + delay, self.seq, to, bytes.to_vec())));
        }
    }
}

fn node(
    mut caster: Caster,
    sock: UdpSocket,
    addrs: Vec<SocketAddr>,
    links: Arc<Links>,
    cmds: Receiver<Cmd>,
    reports: Sender<Report>,
    seed: u64,
) -> (Caster, Vec<(Work, u32)>, (u64, u64)) {
    prefer_fast_cores();
    let me = caster.index();
    let mut wire = Wire {
        me: me as usize,
        links,
        rng: StdRng::seed_from_u64(seed),
        held: BinaryHeap::new(),
        seq: 0,
        emitted: 0,
    };
    let mut timings = Vec::new();
    let mut buf = [0u8; 2048];
    let mut next_poll = 0u64;
    // Gaps in the busy loop: the OS took the core away, or one step ran long.
    let (mut last_spin, mut stalls, mut worst) = (now_ns(), 0u64, 0u64);
    loop {
        let spin = now_ns();
        if spin - last_spin > 1_000_000 {
            stalls += 1;
            worst = worst.max(spin - last_spin);
        }
        last_spin = spin;
        match cmds.try_recv() {
            Ok(Cmd::Links(l)) => wire.links = l,
            Ok(Cmd::Send {
                mode,
                payload,
                rto_ns,
                tag,
            }) => {
                wire.emitted = 0;
                let sent_ns = now_ns();
                let id = match mode {
                    Mode::Cast => {
                        caster.broadcast(sent_ns, &payload, &mut |to, b| wire.emit(to, b))
                    }
                    Mode::Fec => {
                        caster.unicast(sent_ns, DEST, &payload, FEC, rto_ns, &mut |to, b| {
                            wire.emit(to, b)
                        })
                    }
                    Mode::Arq => caster.unicast(
                        sent_ns,
                        DEST,
                        &payload,
                        Redundancy::NONE,
                        rto_ns,
                        &mut |to, b| wire.emit(to, b),
                    ),
                };
                let _ = reports.send(Report::Sent { tag, id });
            }
            Ok(Cmd::Stop) | Err(TryRecvError::Disconnected) => {
                return (caster, timings, (stalls, worst))
            }
            Err(TryRecvError::Empty) => {}
        }
        while let Ok((n, _)) = sock.recv_from(&mut buf) {
            wire.emitted = 0;
            let verifies = caster.stats.sig_verifies;
            let t0 = now_ns();
            let event = caster.on_datagram(t0, &buf[..n], &mut |to, b| wire.emit(to, b));
            let t1 = now_ns();
            let work = match &event {
                Some(Event::Delivered { .. }) if caster.stats.sig_verifies > verifies => {
                    Work::VerifyDeliver
                }
                Some(Event::Delivered { .. }) => Work::Decode,
                _ if caster.stats.sig_verifies > verifies => Work::Verify,
                _ if wire.emitted > 0 => Work::Forward,
                _ => Work::Chunk,
            };
            timings.push((work, (t1 - t0).min(u32::MAX as u64) as u32));
            if let Some(Event::Delivered {
                msg_id, sent_ns, ..
            }) = event
            {
                let _ = reports.send(Report::Delivered {
                    node: me,
                    id: msg_id,
                    sent_ns,
                    at_ns: t1,
                });
            }
        }
        let now = now_ns();
        while wire
            .held
            .peek()
            .is_some_and(|Reverse((due, ..))| *due <= now)
        {
            let Reverse((_, _, to, bytes)) = wire.held.pop().unwrap();
            let _ = sock.send_to(&bytes, addrs[to as usize]);
        }
        if now >= next_poll {
            next_poll = now + 200_000;
            caster.poll(now, &mut |to, b| wire.emit(to, b));
        }
        std::hint::spin_loop();
    }
}

fn pct(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return f64::NAN;
    }
    sorted[((sorted.len() - 1) as f64 * p).round() as usize]
}

fn cell_ms(sorted: &[f64], p: f64) -> String {
    if sorted.is_empty() {
        "-".to_string()
    } else {
        format!("{:.3}", pct(sorted, p))
    }
}

/// Cost of the pieces with no network in the way.
fn microbench(sizes: &[(usize, &str)]) {
    println!("## Processing cost, no network\n");
    println!("| message | chunks sent (broadcast) | first chunk ready | all chunks ready |");
    println!("|---|---|---|---|");
    let (keys, peers) = keys_and_peers(EURASIA.len());
    let mut caster = Caster::new(keys[0].clone(), peers, Config::default());
    let mut rng = StdRng::seed_from_u64(1);
    for (len, name) in sizes {
        let msg: Vec<u8> = (0..*len).map(|_| rng.gen()).collect();
        let (mut first, mut all, mut chunks) = (Vec::new(), Vec::new(), 0);
        for _ in 0..300 {
            let (mut n, mut t_first) = (0u32, 0u64);
            let t0 = now_ns();
            caster.broadcast(t0, &msg, &mut |_, _| {
                if n == 0 {
                    t_first = now_ns();
                }
                n += 1;
            });
            all.push((now_ns() - t0) as f64 / 1e3);
            first.push((t_first - t0) as f64 / 1e3);
            chunks = n;
        }
        first.sort_by(f64::total_cmp);
        all.sort_by(f64::total_cmp);
        println!(
            "| {name} | {chunks} | {:.1} µs | {:.1} µs |",
            pct(&first, 0.5),
            pct(&all, 0.5)
        );
    }

    let (a, b) = (socket(), socket());
    let (to, mut buf, mut rt) = (b.local_addr().unwrap(), [0u8; 2048], Vec::new());
    for _ in 0..20_000 {
        let t0 = now_ns();
        a.send_to(&[0u8; 1196], to).unwrap();
        while b.recv_from(&mut buf).is_err() {}
        rt.push((now_ns() - t0) as f64 / 1e3);
    }
    rt.sort_by(f64::total_cmp);
    println!("\nOne 1,196-byte datagram through this machine's loopback UDP stack (send, busy-polled receive): median {:.1} µs, p99 {:.1} µs.\n", pct(&rt, 0.5), pct(&rt, 0.99));
}

struct Scenario {
    name: &'static str,
    loss: f64,
    jitter_ns: u64,
    direct_down: bool,
}

fn main() {
    prefer_fast_cores();
    let args: Vec<String> = std::env::args().collect();
    let quick = args.iter().any(|a| a == "--quick");
    let seed = args
        .iter()
        .position(|a| a == "--seed")
        .and_then(|i| args.get(i + 1))
        .and_then(|s| s.parse().ok())
        .unwrap_or(1u64);
    let n = EURASIA.len();
    let sizes = [
        (600usize, "600 B (frame offer)"),
        (8_000, "8 KB (frame result)"),
        (65_536, "64 KB (input artifact)"),
    ];
    let plan = [(400u64, 3u64), (300, 4), (100, 15)];
    let scenarios = [
        Scenario {
            name: "clean links",
            loss: 0.0,
            jitter_ns: 0,
            direct_down: false,
        },
        Scenario {
            name: "1% loss, 0.1 ms mean jitter",
            loss: 0.01,
            jitter_ns: 100_000,
            direct_down: false,
        },
        Scenario {
            name: "5% loss, 0.5 ms mean jitter",
            loss: 0.05,
            jitter_ns: 500_000,
            direct_down: false,
        },
        Scenario {
            name: "2% loss, 0.2 ms mean jitter, direct Lisbon-Vladivostok link down",
            loss: 0.02,
            jitter_ns: 200_000,
            direct_down: true,
        },
    ];

    let base = Links::geo(&EURASIA, ROUTE_FACTOR, 0.0, 0);
    let floor_ns = base.delay_ns[ORIGIN as usize][DEST as usize];
    let dist = km(&EURASIA[ORIGIN as usize], &EURASIA[DEST as usize]);
    println!("# setun-edge local testnet\n");
    println!(
        "{n} nodes on 127.0.0.1 (seed {seed}): {}.",
        EURASIA
            .iter()
            .map(|c| c.name)
            .collect::<Vec<_>>()
            .join(", ")
    );
    println!(
        "Messages go {} to {}: {dist:.0} km on the great circle.\n",
        EURASIA[ORIGIN as usize].name, EURASIA[DEST as usize].name
    );
    println!(
        "- Light in vacuum over that distance: {:.2} ms. Nothing can be faster.",
        dist / VACUUM_KM_PER_MS
    );
    println!(
        "- Light in straight fibre: {:.2} ms.",
        dist / FIBRE_KM_PER_MS
    );
    println!("- Modelled link (fibre {ROUTE_FACTOR}x longer than the great circle): {:.3} ms one way. This is the floor below.\n", floor_ns as f64 / 1e6);

    microbench(&sizes);

    let (keys, peers) = keys_and_peers(n);
    let socks: Vec<UdpSocket> = (0..n).map(|_| socket()).collect();
    let addrs: Vec<SocketAddr> = socks.iter().map(|s| s.local_addr().unwrap()).collect();
    let cfg = Config {
        unicast_deadline_ns: 2_000_000_000,
        ttl_ns: 5_000_000_000,
        ..Config::default()
    };
    let (rep_tx, rep_rx) = channel();
    let mut cmd_tx = Vec::new();
    let mut handles = Vec::new();
    for (i, (key, sock)) in keys.into_iter().zip(socks).enumerate() {
        let (tx, rx) = channel();
        cmd_tx.push(tx);
        let caster = Caster::new(key, peers.clone(), cfg.clone());
        let (addrs, links, reports) = (addrs.clone(), Arc::new(base.clone()), rep_tx.clone());
        handles.push(std::thread::spawn(move || {
            node(
                caster,
                sock,
                addrs,
                links,
                rx,
                reports,
                seed * 1000 + i as u64,
            )
        }));
    }

    let mut rng = StdRng::seed_from_u64(seed);
    let mut cell = 0u64;
    for sc in &scenarios {
        let mut links = Links::geo(&EURASIA, ROUTE_FACTOR, sc.loss, sc.jitter_ns);
        if sc.direct_down {
            links.loss[ORIGIN as usize][DEST as usize] = 1.0;
            links.loss[DEST as usize][ORIGIN as usize] = 1.0;
        }
        let links = Arc::new(links);
        for tx in &cmd_tx {
            tx.send(Cmd::Links(links.clone())).unwrap();
        }
        // A sender that knows the round trip exactly and waits barely longer.
        let rto_ns = 2 * floor_ns + 8 * sc.jitter_ns + 2_000_000;
        println!("## {}\n", sc.name);
        println!(
            "Retransmission timeout for arq and fec: {:.1} ms.\n",
            rto_ns as f64 / 1e6
        );
        println!("| message | mode | delivered | p50 ms | p99 ms | max ms | p50 over floor | datagrams per message |");
        println!("|---|---|---|---|---|---|---|---|");
        for ((len, name), (count, gap_ms)) in sizes.iter().zip(plan) {
            let count = if quick { count / 4 } else { count };
            for mode in [Mode::Arq, Mode::Fec, Mode::Cast] {
                cell += 1;
                std::thread::sleep(Duration::from_millis(100));
                while rep_rx.try_recv().is_ok() {}
                SENT.store(0, Ordering::Relaxed);
                let payload: Arc<Vec<u8>> = Arc::new((0..*len).map(|_| rng.gen()).collect());
                for i in 0..count {
                    cmd_tx[ORIGIN as usize]
                        .send(Cmd::Send {
                            mode,
                            payload: payload.clone(),
                            rto_ns,
                            tag: cell << 32 | i,
                        })
                        .unwrap();
                    std::thread::sleep(Duration::from_millis(gap_ms));
                }
                let mut ours: HashMap<MsgId, u64> = HashMap::new();
                let mut arrived: HashMap<MsgId, f64> = HashMap::new();
                let mut early = Vec::new();
                let give_up = Instant::now() + Duration::from_millis(2500);
                while (ours.len() < count as usize || arrived.len() < ours.len())
                    && Instant::now() < give_up
                {
                    match rep_rx.recv_timeout(Duration::from_millis(20)) {
                        Ok(Report::Sent { tag, id, .. }) if tag >> 32 == cell => {
                            ours.insert(id, tag);
                        }
                        Ok(Report::Delivered {
                            node,
                            id,
                            sent_ns,
                            at_ns,
                        }) if node == DEST => early.push((id, (at_ns - sent_ns) as f64 / 1e6)),
                        _ => {}
                    }
                    early.retain(|(id, ms)| {
                        if ours.contains_key(id) {
                            arrived.insert(*id, *ms);
                        }
                        // Keep only results whose Sent report has not come yet.
                        !ours.contains_key(id) && ours.len() < count as usize
                    });
                }
                let mut ms: Vec<f64> = arrived.values().copied().collect();
                ms.sort_by(f64::total_cmp);
                let over = (pct(&ms, 0.5) - floor_ns as f64 / 1e6) * 1e3;
                let over = if ms.is_empty() {
                    "-".to_string()
                } else if over.abs() < 1000.0 {
                    format!("{over:.0} µs")
                } else {
                    format!("{:.2} ms", over / 1e3)
                };
                println!(
                    "| {name} | {} | {}/{count} | {} | {} | {} | {over} | {:.0} |",
                    format!("{mode:?}").to_lowercase(),
                    ms.len(),
                    cell_ms(&ms, 0.5),
                    cell_ms(&ms, 0.99),
                    cell_ms(&ms, 1.0),
                    SENT.load(Ordering::Relaxed) as f64 / count as f64,
                );
            }
        }
        println!();
    }

    for tx in &cmd_tx {
        let _ = tx.send(Cmd::Stop);
    }
    let mut by_work: HashMap<Work, Vec<f64>> = HashMap::new();
    let mut totals = setun_edge::cast::Stats::default();
    let (mut stalls, mut worst) = (0u64, 0u64);
    for h in handles {
        let (caster, timings, (s_n, s_max)) = h.join().unwrap();
        stalls += s_n;
        worst = worst.max(s_max);
        for (work, ns) in timings {
            by_work.entry(work).or_default().push(ns as f64);
        }
        let s = &caster.stats;
        totals.datagrams += s.datagrams;
        totals.rejected += s.rejected;
        totals.malformed += s.malformed;
        totals.forwarded += s.forwarded;
        totals.sig_verifies += s.sig_verifies;
    }
    println!("## Per-datagram processing inside a node, all scenarios\n");
    println!("Time from the datagram leaving `recv_from` to the node being done with it.\n");
    println!("| work | datagrams | p50 | p99 |");
    println!("|---|---|---|---|");
    let rows = [
        (
            Work::Chunk,
            "check Merkle proof, store chunk (signature already checked for its group)",
        ),
        (
            Work::Forward,
            "same, plus queue the chunk for the four other peers",
        ),
        (Work::Verify, "first chunk of a group: ed25519 verification"),
        (
            Work::VerifyDeliver,
            "one-chunk message: ed25519 verification and delivery",
        ),
        (
            Work::Decode,
            "last chunk of a longer message: decode and deliver",
        ),
    ];
    for (work, label) in rows {
        let mut v = by_work.remove(&work).unwrap_or_default();
        v.sort_by(f64::total_cmp);
        println!(
            "| {label} | {} | {:.2} µs | {:.2} µs |",
            v.len(),
            pct(&v, 0.5) / 1e3,
            pct(&v, 0.99) / 1e3
        );
    }
    println!(
        "\nTotals: {} datagrams received, {} forwarded, {} signature verifications, {} rejected, {} malformed.",
        totals.datagrams, totals.forwarded, totals.sig_verifies, totals.rejected, totals.malformed
    );
    println!(
        "\nBusy-loop gaps longer than 1 ms across the {n} node threads: {stalls}, the longest {:.1} ms. Each one is this machine pausing a node, and it shows up in the latency tails above.",
        worst as f64 / 1e6
    );
}
