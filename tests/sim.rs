use setun_edge::cast::{Config, Event, Redundancy};
use setun_edge::links::Links;
use setun_edge::sim::{Fault, Sim};
use setun_edge::wire::{self, MsgId};

const MS: u64 = 1_000_000;
const SIZES: [usize; 5] = [1, 600, 960, 8_000, 65_536];

fn delivered_to(sim: &Sim, id: MsgId) -> Vec<(u16, &Vec<u8>)> {
    sim.deliveries
        .iter()
        .filter_map(|d| match &d.event {
            Event::Delivered { msg_id, data, .. } if *msg_id == id => Some((d.node, data)),
            _ => None,
        })
        .collect()
}

#[test]
fn broadcast_reaches_every_peer_exactly_once() {
    let mut sim = Sim::new(Links::uniform(6, 20 * MS, 0.0, MS), Config::default(), 1);
    for len in SIZES {
        let msg = sim.random_message(len);
        let id = sim.broadcast(2, &msg);
        sim.run();
        let got = delivered_to(&sim, id);
        let mut nodes: Vec<u16> = got.iter().map(|(n, _)| *n).collect();
        nodes.sort();
        assert_eq!(nodes, [0, 1, 3, 4, 5], "len {len}");
        assert!(got.iter().all(|(_, d)| **d == msg), "len {len}");
    }
}

/// Milestone J2: decode at the configured loss with a third of the relays faulty.
#[test]
fn broadcast_survives_loss_and_a_third_of_relays_faulty() {
    let mut sim = Sim::new(
        Links::uniform(10, 20 * MS, 0.10, 2 * MS),
        Config::default(),
        7,
    );
    sim.faults[3] = Fault::Silent;
    sim.faults[6] = Fault::Lying;
    sim.faults[8] = Fault::Lying;
    let honest = [1u16, 2, 4, 5, 7, 9];
    let (mut sent, mut missed) = (0, 0);
    for round in 0..40 {
        for len in [600, 8_000, 65_536] {
            let msg = sim.random_message(len);
            let id = sim.broadcast(0, &msg);
            sim.run();
            let got = delivered_to(&sim, id);
            assert!(
                got.iter().all(|(_, d)| **d == msg),
                "round {round} len {len}: wrong bytes delivered"
            );
            sent += honest.len();
            missed += honest
                .iter()
                .filter(|h| !got.iter().any(|(n, _)| n == *h))
                .count();
        }
    }
    assert_eq!(
        missed, 0,
        "{missed} of {sent} deliveries to honest nodes missing"
    );
    let rejected: u64 = honest
        .iter()
        .map(|h| sim.nodes[*h as usize].stats.rejected)
        .sum();
    assert!(
        rejected > 0,
        "altered chunks from lying relays must be rejected"
    );
}

#[test]
fn unicast_without_redundancy_recovers_through_retries() {
    let mut sim = Sim::new(Links::uniform(3, 30 * MS, 0.20, MS), Config::default(), 3);
    for len in SIZES {
        for _ in 0..10 {
            let msg = sim.random_message(len);
            let id = sim.unicast(0, 2, &msg, Redundancy::NONE, 70 * MS);
            sim.run();
            assert_eq!(delivered_to(&sim, id), [(2, &msg)], "len {len}");
            assert_eq!(
                sim.nodes[0].pending_unicasts(),
                0,
                "ack must clear the sender, len {len}"
            );
        }
    }
    assert!(sim.nodes[0].stats.retries > 0);
    assert_eq!(
        sim.nodes[1].stats.datagrams, 0,
        "a unicast involves no third node"
    );
}

#[test]
fn coded_unicast_needs_no_round_trip_under_loss() {
    let mut sim = Sim::new(Links::uniform(2, 30 * MS, 0.10, 0), Config::default(), 5);
    let fec = Redundancy {
        factor: 1.5,
        margin: 3.0,
    };
    for _ in 0..50 {
        let msg = sim.random_message(8_000);
        let start = sim.now_ns;
        let id = sim.unicast(0, 1, &msg, fec, 70 * MS);
        sim.run();
        let at = sim
            .deliveries
            .iter()
            .find(|d| matches!(&d.event, Event::Delivered { msg_id, .. } if *msg_id == id))
            .unwrap()
            .at_ns;
        assert_eq!(
            at - start,
            30 * MS,
            "delivered after one one-way delay, no retransmission"
        );
    }
}

#[test]
fn forged_replayed_and_foreign_datagrams_are_dropped() {
    let mut sim = Sim::new(Links::uniform(4, MS, 0.0, 0), Config::default(), 9);
    let msg = sim.random_message(600);
    let mut captured = Vec::new();
    let id = sim.nodes[0].broadcast(0, &msg, &mut |to, b| captured.push((to, b.to_vec())));
    let (to, good) = captured[0].clone();

    // Altered payload, altered first hop, and a signature by a key outside the table.
    let mut bad_payload = good.clone();
    *bad_payload.last_mut().unwrap() ^= 1;
    let mut bad_hop = good.clone();
    bad_hop[135] ^= 1;
    let mut foreign = good.clone();
    foreign[4] ^= 1;
    for bytes in [
        bad_payload,
        bad_hop,
        foreign,
        vec![0u8; 50],
        good[..wire::FIXED].to_vec(),
    ] {
        sim.inject(0, to, bytes);
    }
    sim.run();
    assert!(delivered_to(&sim, id).is_empty());
    let s = &sim.nodes[to as usize].stats;
    assert_eq!((s.rejected, s.unknown_origin, s.malformed), (2, 1, 2));

    // The genuine chunk is delivered once however often it is replayed.
    for _ in 0..3 {
        sim.inject(0, to, good.clone());
    }
    sim.run();
    let hits = delivered_to(&sim, id)
        .iter()
        .filter(|(n, _)| *n == to)
        .count();
    assert_eq!(hits, 1);
    assert_eq!(sim.nodes[to as usize].stats.duplicate, 2);
}

#[test]
fn only_the_first_hop_forwards() {
    let mut sim = Sim::new(Links::uniform(5, MS, 0.0, 0), Config::default(), 11);
    let msg = sim.random_message(8_000);
    sim.broadcast(0, &msg);
    sim.run();
    let k = 9u64;
    let n = (2.5f32 * 9.0 + 4.0 * 3.0).ceil() as u64;
    let forwarded: u64 = sim.nodes.iter().map(|c| c.stats.forwarded).sum();
    assert_eq!(
        forwarded,
        n * 3,
        "each chunk is forwarded once, to the three other peers"
    );
    assert_eq!(sim.datagrams_sent, n + n * 3);
    assert!(n > k);
}

/// A lost ack must not leave the origin retrying until its deadline: the
/// next retry chunk makes the receiver acknowledge again.
#[test]
fn lost_ack_is_sent_again_on_the_next_retry() {
    use setun_edge::cast::{Caster, Config, Event, Redundancy};
    let (keys, peers) = setun_edge::sim::keys_and_peers(2);
    let mut a = Caster::new(keys[0].clone(), peers.clone(), Config::default());
    let mut b = Caster::new(keys[1].clone(), peers, Config::default());
    let mut sent = Vec::new();
    let id = a.unicast(0, 1, &[7u8; 5000], Redundancy::NONE, 1_000, &mut |_, d| sent.push(d.to_vec()));
    let mut acks = Vec::new();
    let delivered = sent
        .iter()
        .filter_map(|d| b.on_datagram(1, d, &mut |_, ack| acks.push(ack.to_vec())))
        .count();
    assert_eq!((delivered, acks.len()), (1, 1));
    // The ack is dropped. The origin times out and sends more chunks.
    let mut retry = Vec::new();
    a.poll(2_000, &mut |_, d| retry.push(d.to_vec()));
    assert!(!retry.is_empty());
    let mut again = Vec::new();
    for d in &retry {
        assert!(b.on_datagram(2_001, d, &mut |_, ack| again.push(ack.to_vec())).is_none());
    }
    assert!(!again.is_empty());
    assert_eq!(a.on_datagram(2_002, &again[0], &mut |_, _| {}), Some(Event::Acked { msg_id: id, by: 1 }));
    assert!(!a.is_pending(&id));
}
