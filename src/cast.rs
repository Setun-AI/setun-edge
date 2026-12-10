//! Two-hop broadcast and direct unicast of coded chunks.
//!
//! Broadcast: the origin gives every chunk one first-hop peer, chosen by
//! weight, and sends it there. A first hop forwards its chunks to every
//! other peer. A receiver therefore collects chunks over as many paths as
//! there are peers and decodes from whichever arrive first, so one lost
//! datagram or one dead relay costs nothing in round trips.
//!
//! Unicast: coded chunks go straight to one peer, which acknowledges the
//! decoded message. Until the ack arrives the origin sends more chunks at
//! each timeout. With a redundancy of 1.0 this is the retransmitting
//! baseline the testnet compares against.
//!
//! The type does no I/O. Callers pass the clock in and receive datagrams
//! through an `emit(peer_index, bytes)` callback.

use crate::code::{self, Reassembly, Repair};
use crate::wire::{self, Hash, Kind, Meta, MsgId, Tree, GROUP, MAX_MSG, SYMBOL};
use ed25519_dalek::{SigningKey, VerifyingKey};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};

/// All nodes of a group must hold the same peers in the same order:
/// `first_hop` on the wire is an index into this table.
#[derive(Clone)]
pub struct Peer {
    pub name: String,
    pub key: VerifyingKey,
    pub weight: u32,
}

/// Chunks sent for `k` source chunks: `ceil(factor * k + margin * sqrt(k))`.
/// The square-root term keeps short messages safe, where the law of large
/// numbers does not yet help.
#[derive(Clone, Copy, Debug)]
pub struct Redundancy {
    pub factor: f32,
    pub margin: f32,
}

impl Redundancy {
    pub const NONE: Redundancy = Redundancy {
        factor: 1.0,
        margin: 0.0,
    };

    fn chunks(self, k: u32) -> u32 {
        let k = k as f32;
        (self.factor * k + self.margin * k.sqrt()).ceil() as u32
    }
}

#[derive(Clone, Debug)]
pub struct Config {
    /// RaptorCast's published factor is 2.5: enough, for long messages, to
    /// survive a third of first hops failing and 20% loss.
    pub broadcast: Redundancy,
    /// Chunks older than this are dropped and receive state is freed.
    pub ttl_ns: u64,
    /// A unicast stops retrying this long after it was sent.
    pub unicast_deadline_ns: u64,
    /// Share of `k` sent again at each unicast timeout.
    pub retry_fraction: f32,
}

impl Default for Config {
    fn default() -> Config {
        Config {
            broadcast: Redundancy {
                factor: 2.5,
                margin: 4.0,
            },
            ttl_ns: 10_000_000_000,
            unicast_deadline_ns: 5_000_000_000,
            retry_fraction: 0.25,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct Stats {
    pub datagrams: u64,
    pub malformed: u64,
    pub unknown_origin: u64,
    pub stale: u64,
    /// Bad signature, bad Merkle proof, or fields that contradict the message.
    pub rejected: u64,
    pub duplicate: u64,
    pub forwarded: u64,
    pub delivered: u64,
    pub sig_verifies: u64,
    pub retries: u64,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Event {
    Delivered {
        origin: u16,
        msg_id: MsgId,
        sent_ns: u64,
        data: Vec<u8>,
    },
    Acked {
        msg_id: MsgId,
        by: u16,
    },
}

struct Rx {
    meta: Meta,
    /// Roots already checked against the origin's signature.
    roots: Vec<(Hash, [u8; 64])>,
    seen: HashSet<u32>,
    reassembly: Option<Reassembly>,
    done: bool,
}

struct Tx {
    dest: u16,
    meta: Meta,
    msg: Vec<u8>,
    repair: Option<Repair>,
    /// Next replica number (one-chunk messages) or repair index.
    next: u32,
    rto_ns: u64,
    next_at: u64,
    deadline: u64,
}

pub struct Caster {
    me: u16,
    sk: SigningKey,
    key: [u8; 32],
    peers: Vec<Peer>,
    by_key: HashMap<[u8; 32], u16>,
    cfg: Config,
    seq: u64,
    rx: HashMap<(u16, MsgId), Rx>,
    tx: HashMap<MsgId, Tx>,
    last_sweep: u64,
    pub stats: Stats,
}

type Emit<'a> = &'a mut dyn FnMut(u16, &[u8]);

/// Sign and emit chunks, one Merkle tree per `GROUP` of them.
fn send_chunks(sk: &SigningKey, meta: &Meta, chunks: &[(u32, u16, Cow<'_, [u8]>)], emit: Emit) {
    let (mut buf, mut proof) = (Vec::with_capacity(wire::MAX_DATAGRAM), Vec::new());
    for group in chunks.chunks(GROUP) {
        let leaves: Vec<Hash> = group
            .iter()
            .map(|(id, hop, data)| wire::leaf_hash(*id, *hop, data))
            .collect();
        let tree = Tree::new(&leaves);
        let sig = wire::sign_root(sk, meta, tree.depth(), &tree.root());
        for (i, (id, hop, data)) in group.iter().enumerate() {
            proof.clear();
            tree.proof(i, &mut proof);
            wire::write(
                &mut buf,
                meta,
                tree.depth(),
                i as u8,
                &sig,
                *id,
                *hop,
                &proof,
                data,
            );
            emit(*hop, &buf);
        }
    }
}

impl Caster {
    pub fn new(sk: SigningKey, peers: Vec<Peer>, cfg: Config) -> Caster {
        let key = sk.verifying_key().to_bytes();
        let by_key: HashMap<[u8; 32], u16> = peers
            .iter()
            .enumerate()
            .map(|(i, p)| (p.key.to_bytes(), i as u16))
            .collect();
        assert_eq!(by_key.len(), peers.len(), "duplicate peer key");
        let me = *by_key.get(&key).expect("own key must be in the peer table");
        Caster {
            me,
            sk,
            key,
            peers,
            by_key,
            cfg,
            seq: 0,
            rx: HashMap::new(),
            tx: HashMap::new(),
            last_sweep: 0,
            stats: Stats::default(),
        }
    }

    pub fn index(&self) -> u16 {
        self.me
    }

    pub fn pending_unicasts(&self) -> usize {
        self.tx.len()
    }

    /// True until the unicast is acknowledged or its deadline passes.
    pub fn is_pending(&self, msg_id: &MsgId) -> bool {
        self.tx.contains_key(msg_id)
    }

    fn next_meta(&mut self, kind: Kind, now_ns: u64, len: usize) -> Meta {
        assert!(
            len > 0 && len <= MAX_MSG,
            "message length {len} out of range"
        );
        let mut msg_id = [0u8; 16];
        msg_id[..8].copy_from_slice(&now_ns.to_be_bytes());
        msg_id[8..].copy_from_slice(&self.seq.to_be_bytes());
        self.seq += 1;
        let symbol = if len <= SYMBOL { len } else { SYMBOL } as u16;
        Meta {
            kind,
            origin: self.key,
            msg_id,
            msg_len: len as u32,
            sent_ns: now_ns,
            symbol,
        }
    }

    /// Weighted round-robin over `pool`, so consecutive chunks take
    /// different first hops and each peer's share follows its weight.
    fn hops(&self, pool: &[u16], n: u32) -> Vec<u16> {
        let weights: Vec<i64> = pool
            .iter()
            .map(|p| self.peers[*p as usize].weight.max(1) as i64)
            .collect();
        let total: i64 = weights.iter().sum();
        let mut credit = vec![0i64; pool.len()];
        (0..n)
            .map(|_| {
                let mut best = 0;
                for i in 0..pool.len() {
                    credit[i] += weights[i];
                    if credit[i] > credit[best] {
                        best = i;
                    }
                }
                credit[best] -= total;
                pool[best]
            })
            .collect()
    }

    /// Emit `n` chunks of `msg`. Source chunks are signed and emitted
    /// before the encoder is built, so the uncoded copy of the message is
    /// on the wire first. Returns the encoder if repair chunks were made.
    fn send(&self, meta: &Meta, msg: &[u8], hops: &[u16], emit: Emit) -> Option<Repair> {
        let k = code::source_chunks(msg.len());
        let n = hops.len() as u32;
        if k == 1 {
            let copies: Vec<_> = (0..n)
                .map(|i| (i, hops[i as usize], Cow::Borrowed(msg)))
                .collect();
            send_chunks(&self.sk, meta, &copies, emit);
            return None;
        }
        let source: Vec<_> = (0..k.min(n))
            .map(|i| (i, hops[i as usize], code::source_chunk(msg, i)))
            .collect();
        send_chunks(&self.sk, meta, &source, emit);
        if n <= k {
            return None;
        }
        let repair = Repair::new(msg);
        let coded: Vec<_> = repair
            .chunks(0, n - k)
            .into_iter()
            .enumerate()
            .map(|(i, (id, data))| (id, hops[k as usize + i], Cow::Owned(data)))
            .collect();
        send_chunks(&self.sk, meta, &coded, emit);
        Some(repair)
    }

    /// Send `msg` to every other peer.
    pub fn broadcast(&mut self, now_ns: u64, msg: &[u8], emit: Emit) -> MsgId {
        let pool: Vec<u16> = (0..self.peers.len() as u16)
            .filter(|p| *p != self.me)
            .collect();
        assert!(!pool.is_empty(), "broadcast needs at least one other peer");
        let meta = self.next_meta(Kind::Broadcast, now_ns, msg.len());
        let k = code::source_chunks(msg.len());
        let mut n = self.cfg.broadcast.chunks(k).max(k + 1);
        if k == 1 {
            // Every peer gets its own direct copy: the direct path is the
            // shortest one, and the forwarded copies cover its loss.
            n = n.max(pool.len() as u32);
        }
        let hops = self.hops(&pool, n);
        self.send(&meta, msg, &hops, emit);
        meta.msg_id
    }

    /// Send `msg` to one peer and keep sending chunks every `rto_ns` until
    /// it acknowledges or the deadline passes.
    pub fn unicast(
        &mut self,
        now_ns: u64,
        dest: u16,
        msg: &[u8],
        redundancy: Redundancy,
        rto_ns: u64,
        emit: Emit,
    ) -> MsgId {
        assert!(dest != self.me && (dest as usize) < self.peers.len());
        let meta = self.next_meta(Kind::Unicast, now_ns, msg.len());
        let k = code::source_chunks(msg.len());
        let n = redundancy.chunks(k).max(k);
        let repair = self.send(&meta, msg, &vec![dest; n as usize], emit);
        let next = if k == 1 { n } else { n - k };
        let deadline = now_ns + self.cfg.unicast_deadline_ns;
        self.tx.insert(
            meta.msg_id,
            Tx {
                dest,
                meta,
                msg: msg.to_vec(),
                repair,
                next,
                rto_ns,
                next_at: now_ns + rto_ns,
                deadline,
            },
        );
        meta.msg_id
    }

    /// Run timers: unicast retries and expiry of old receive state.
    pub fn poll(&mut self, now_ns: u64, emit: Emit) {
        if !self.tx.is_empty() {
            let due: Vec<MsgId> = self
                .tx
                .iter()
                .filter(|(_, t)| now_ns >= t.next_at)
                .map(|(id, _)| *id)
                .collect();
            for id in due {
                if now_ns >= self.tx[&id].deadline {
                    self.tx.remove(&id);
                    continue;
                }
                let t = self.tx.get_mut(&id).unwrap();
                let k = code::source_chunks(t.msg.len());
                let batch = ((k as f32 * self.cfg.retry_fraction).ceil() as u32).max(1);
                let chunks: Vec<(u32, u16, Cow<'_, [u8]>)> = if k == 1 {
                    (t.next..t.next + batch)
                        .map(|i| (i, t.dest, Cow::Borrowed(&t.msg[..])))
                        .collect()
                } else {
                    let repair = t.repair.get_or_insert_with(|| Repair::new(&t.msg));
                    repair
                        .chunks(t.next, batch)
                        .into_iter()
                        .map(|(i, d)| (i, t.dest, Cow::Owned(d)))
                        .collect()
                };
                send_chunks(&self.sk, &t.meta, &chunks, emit);
                t.next += batch;
                t.next_at = now_ns + t.rto_ns;
                self.stats.retries += 1;
            }
        }
        if now_ns.saturating_sub(self.last_sweep) > self.cfg.ttl_ns / 4 {
            self.last_sweep = now_ns;
            let ttl = self.cfg.ttl_ns;
            self.rx
                .retain(|_, r| now_ns < r.meta.sent_ns.saturating_add(ttl));
        }
    }

    /// Handle one received datagram. Forwarding, when this node is the
    /// chunk's first hop, happens before the chunk is fed to the decoder.
    pub fn on_datagram(&mut self, now_ns: u64, buf: &[u8], emit: Emit) -> Option<Event> {
        self.stats.datagrams += 1;
        let Some(p) = wire::parse(buf) else {
            self.stats.malformed += 1;
            return None;
        };
        let Some(&origin) = self.by_key.get(&p.meta.origin) else {
            self.stats.unknown_origin += 1;
            return None;
        };
        if p.meta.kind == Kind::Ack {
            let known = self
                .tx
                .get(&p.meta.msg_id)
                .is_some_and(|t| t.dest == origin);
            if !known {
                self.stats.duplicate += 1;
                return None;
            }
            if !wire::verify_ack(&self.peers[origin as usize].key, &p.meta.msg_id, p.sig) {
                self.stats.rejected += 1;
                return None;
            }
            self.tx.remove(&p.meta.msg_id);
            return Some(Event::Acked {
                msg_id: p.meta.msg_id,
                by: origin,
            });
        }
        if origin == self.me {
            self.stats.duplicate += 1;
            return None;
        }
        if now_ns > p.meta.sent_ns.saturating_add(self.cfg.ttl_ns) {
            self.stats.stale += 1;
            return None;
        }
        let k = code::source_chunks(p.meta.msg_len as usize);
        // Retries may run past the first batch, but not without bound.
        if p.chunk_id >= k.saturating_mul(16).saturating_add(4096)
            || (p.first_hop as usize) >= self.peers.len()
        {
            self.stats.malformed += 1;
            return None;
        }
        if p.meta.kind == Kind::Unicast && p.first_hop != self.me {
            self.stats.rejected += 1;
            return None;
        }

        let key = (origin, p.meta.msg_id);
        let root = wire::root_of(
            wire::leaf_hash(p.chunk_id, p.first_hop, p.payload),
            p.leaf as usize,
            p.proof,
        );
        let known = match self.rx.get(&key) {
            Some(rx) if rx.meta != p.meta => {
                self.stats.rejected += 1;
                return None;
            }
            Some(rx) => rx.roots.iter().any(|(r, s)| *r == root && s == p.sig),
            None => false,
        };
        if !known {
            self.stats.sig_verifies += 1;
            if !wire::verify_root(
                &self.peers[origin as usize].key,
                &p.meta,
                p.depth,
                &root,
                p.sig,
            ) {
                self.stats.rejected += 1;
                return None;
            }
        }
        let rx = self.rx.entry(key).or_insert_with(|| Rx {
            meta: p.meta,
            roots: Vec::new(),
            seen: HashSet::new(),
            reassembly: None,
            done: false,
        });
        if !known {
            rx.roots.push((root, *p.sig));
        }
        if !rx.seen.insert(p.chunk_id) {
            self.stats.duplicate += 1;
            return None;
        }

        if p.meta.kind == Kind::Broadcast && p.first_hop == self.me {
            for peer in 0..self.peers.len() as u16 {
                if peer != self.me && peer != origin {
                    emit(peer, buf);
                    self.stats.forwarded += 1;
                }
            }
        }
        if rx.done {
            // A further chunk of a finished unicast means the origin has not
            // seen our ack: it was lost, so send it again.
            if p.meta.kind == Kind::Unicast {
                let mut ack = Vec::with_capacity(wire::FIXED);
                wire::write_ack(&mut ack, &self.sk, &p.meta.msg_id);
                emit(origin, &ack);
            }
            return None;
        }

        let len = p.meta.msg_len as usize;
        let data = if k == 1 {
            Some(p.payload.to_vec())
        } else {
            rx.reassembly
                .get_or_insert_with(|| Reassembly::new(len))
                .push(p.chunk_id, p.payload)
        }?;
        rx.done = true;
        rx.reassembly = None;
        self.stats.delivered += 1;
        if p.meta.kind == Kind::Unicast {
            let mut ack = Vec::with_capacity(wire::FIXED);
            wire::write_ack(&mut ack, &self.sk, &p.meta.msg_id);
            emit(origin, &ack);
        }
        Some(Event::Delivered {
            origin,
            msg_id: p.meta.msg_id,
            sent_ns: p.meta.sent_ns,
            data,
        })
    }
}
