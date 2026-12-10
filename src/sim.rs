//! In-process network in virtual time: loss, delay, reordering (from
//! jitter) and faulty relays, with a seeded generator so runs repeat.

use crate::cast::{Caster, Config, Event, Peer, Redundancy};
use crate::links::Links;
use crate::wire::{self, Kind, MsgId};
use ed25519_dalek::SigningKey;
use rand::{rngs::StdRng, Rng, SeedableRng};
use std::cmp::Reverse;
use std::collections::BinaryHeap;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Fault {
    None,
    /// Receives, but never forwards.
    Silent,
    /// Forwards every chunk with its payload altered.
    Lying,
}

#[derive(Debug)]
pub struct Delivery {
    pub node: u16,
    pub at_ns: u64,
    pub event: Event,
}

/// Deterministic keys and a peer table for `n` nodes with equal weight.
pub fn keys_and_peers(n: usize) -> (Vec<SigningKey>, Vec<Peer>) {
    let keys: Vec<SigningKey> = (0..n)
        .map(|i| {
            SigningKey::from_bytes(
                blake3::hash(format!("setun-edge test key {i}").as_bytes()).as_bytes(),
            )
        })
        .collect();
    let peers = keys
        .iter()
        .enumerate()
        .map(|(i, k)| Peer {
            name: format!("n{i}"),
            key: k.verifying_key(),
            weight: 1,
        })
        .collect();
    (keys, peers)
}

type InFlight = Reverse<(u64, u64, u16, Vec<u8>)>;

pub struct Sim {
    pub nodes: Vec<Caster>,
    pub faults: Vec<Fault>,
    pub links: Links,
    pub now_ns: u64,
    pub deliveries: Vec<Delivery>,
    pub datagrams_sent: u64,
    queue: BinaryHeap<InFlight>,
    seq: u64,
    rng: StdRng,
}

impl Sim {
    pub fn new(links: Links, cfg: Config, seed: u64) -> Sim {
        let n = links.delay_ns.len();
        let (keys, peers) = keys_and_peers(n);
        let nodes = keys
            .into_iter()
            .map(|k| Caster::new(k, peers.clone(), cfg.clone()))
            .collect();
        Sim {
            nodes,
            faults: vec![Fault::None; n],
            links,
            now_ns: 0,
            deliveries: Vec::new(),
            datagrams_sent: 0,
            queue: BinaryHeap::new(),
            seq: 0,
            rng: StdRng::seed_from_u64(seed),
        }
    }

    fn transmit(&mut self, from: u16, out: Vec<(u16, Vec<u8>)>) {
        for (to, bytes) in out {
            self.datagrams_sent += 1;
            if let Some(delay) = self.links.sample(from as usize, to as usize, &mut self.rng) {
                self.seq += 1;
                self.queue
                    .push(Reverse((self.now_ns + delay, self.seq, to, bytes)));
            }
        }
    }

    /// Put a raw datagram on the wire, as an attacker or a replay would.
    pub fn inject(&mut self, from: u16, to: u16, bytes: Vec<u8>) {
        self.transmit(from, vec![(to, bytes)]);
    }

    pub fn broadcast(&mut self, from: u16, msg: &[u8]) -> MsgId {
        let mut out = Vec::new();
        let id = self.nodes[from as usize]
            .broadcast(self.now_ns, msg, &mut |to, b| out.push((to, b.to_vec())));
        self.transmit(from, out);
        id
    }

    pub fn unicast(
        &mut self,
        from: u16,
        to: u16,
        msg: &[u8],
        redundancy: Redundancy,
        rto_ns: u64,
    ) -> MsgId {
        let mut out = Vec::new();
        let id = self.nodes[from as usize].unicast(
            self.now_ns,
            to,
            msg,
            redundancy,
            rto_ns,
            &mut |to, b| out.push((to, b.to_vec())),
        );
        self.transmit(from, out);
        id
    }

    fn deliver(&mut self, to: u16, bytes: Vec<u8>) {
        let mut out = Vec::new();
        let event = self.nodes[to as usize].on_datagram(self.now_ns, &bytes, &mut |peer, b| {
            out.push((peer, b.to_vec()))
        });
        let fault = self.faults[to as usize];
        if fault != Fault::None {
            // Only forwarded broadcast chunks are affected; acks are the node's own.
            out.retain_mut(|(_, b)| match wire::parse(b).map(|p| p.meta.kind) {
                Some(Kind::Broadcast) if fault == Fault::Silent => false,
                Some(Kind::Broadcast) => {
                    *b.last_mut().unwrap() ^= 0x55;
                    true
                }
                _ => true,
            });
        }
        self.transmit(to, out);
        if let Some(event) = event {
            self.deliveries.push(Delivery {
                node: to,
                at_ns: self.now_ns,
                event,
            });
        }
    }

    /// Run until the network is quiet and no unicast is waiting on a timer.
    pub fn run(&mut self) {
        const TICK: u64 = 1_000_000;
        let mut next_tick = self.now_ns + TICK;
        loop {
            let pending = self.nodes.iter().any(|n| n.pending_unicasts() > 0);
            match self.queue.peek() {
                Some(Reverse((at, ..))) if !pending || *at <= next_tick => {
                    let Reverse((at, _, to, bytes)) = self.queue.pop().unwrap();
                    self.now_ns = at;
                    self.deliver(to, bytes);
                }
                None if !pending => return,
                _ => {
                    self.now_ns = next_tick;
                    next_tick += TICK;
                    for i in 0..self.nodes.len() {
                        let mut out = Vec::new();
                        self.nodes[i].poll(self.now_ns, &mut |to, b| out.push((to, b.to_vec())));
                        self.transmit(i as u16, out);
                    }
                }
            }
        }
    }

    pub fn random_message(&mut self, len: usize) -> Vec<u8> {
        (0..len).map(|_| self.rng.gen()).collect()
    }
}
