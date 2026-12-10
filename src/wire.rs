//! Datagram format: one coded chunk per datagram, at most 1,200 bytes.
//!
//! Chunks are grouped into Merkle trees of up to 32 leaves and the origin
//! signs each root once, so a receiver pays one ed25519 verification per
//! group and a few hashes per chunk.
//!
//! ```text
//! 0    version      u8
//! 1    kind         u8   0 broadcast, 1 unicast, 2 ack
//! 2    depth        u8   Merkle proof length, 0..=5
//! 3    leaf         u8   index of this chunk in its tree
//! 4    origin       32   ed25519 public key (the acker's key in an ack)
//! 36   signature    64   over the root and the message fields below
//! 100  msg_id       16
//! 116  msg_len      u32
//! 120  sent_ns      u64
//! 128  symbol       u16  payload length
//! 130  chunk_id     u32  RaptorQ encoding symbol id, or replica number
//! 134  first_hop    u16  peer index that must forward this chunk
//! 136  proof        depth * 20
//! ...  payload      symbol
//! ```

use ed25519_dalek::{Signature, Signer, SigningKey, Verifier, VerifyingKey};

pub const VERSION: u8 = 1;
pub const MAX_DATAGRAM: usize = 1200;
pub const HASH_LEN: usize = 20;
pub const MAX_DEPTH: usize = 5;
pub const GROUP: usize = 1 << MAX_DEPTH;
pub const FIXED: usize = 136;
/// Payload bytes per chunk for messages longer than one chunk.
pub const SYMBOL: usize = 960;
pub const MAX_MSG: usize = 16 << 20;

const _: () = assert!(FIXED + MAX_DEPTH * HASH_LEN + SYMBOL <= MAX_DATAGRAM);
const _: () = assert!(SYMBOL.is_multiple_of(8));

const DOMAIN: &[u8; 13] = b"setun-edge/v1";
const ACK_DOMAIN: &[u8; 17] = b"setun-edge/v1/ack";

pub type Hash = [u8; HASH_LEN];
pub type MsgId = [u8; 16];

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Kind {
    Broadcast = 0,
    Unicast = 1,
    Ack = 2,
}

/// The fields every chunk of one message shares.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Meta {
    pub kind: Kind,
    pub origin: [u8; 32],
    pub msg_id: MsgId,
    pub msg_len: u32,
    pub sent_ns: u64,
    pub symbol: u16,
}

pub struct Packet<'a> {
    pub meta: Meta,
    pub depth: u8,
    pub leaf: u8,
    pub sig: &'a [u8; 64],
    pub chunk_id: u32,
    pub first_hop: u16,
    pub proof: &'a [u8],
    pub payload: &'a [u8],
}

fn trunc(h: blake3::Hash) -> Hash {
    let mut out = [0u8; HASH_LEN];
    out.copy_from_slice(&h.as_bytes()[..HASH_LEN]);
    out
}

pub fn leaf_hash(chunk_id: u32, first_hop: u16, payload: &[u8]) -> Hash {
    let mut h = blake3::Hasher::new();
    h.update(&[0]);
    h.update(&chunk_id.to_be_bytes());
    h.update(&first_hop.to_be_bytes());
    h.update(payload);
    trunc(h.finalize())
}

fn node_hash(left: &[u8], right: &[u8]) -> Hash {
    let mut buf = [0u8; 1 + 2 * HASH_LEN];
    buf[0] = 1;
    buf[1..1 + HASH_LEN].copy_from_slice(left);
    buf[1 + HASH_LEN..].copy_from_slice(right);
    trunc(blake3::hash(&buf))
}

/// Recompute the root from a leaf and its sibling path.
pub fn root_of(mut h: Hash, mut index: usize, proof: &[u8]) -> Hash {
    for sibling in proof.chunks_exact(HASH_LEN) {
        h = if index & 1 == 0 {
            node_hash(&h, sibling)
        } else {
            node_hash(sibling, &h)
        };
        index >>= 1;
    }
    h
}

pub struct Tree {
    levels: Vec<Vec<Hash>>,
}

impl Tree {
    /// `leaves` must hold 1..=GROUP hashes; it is padded with zero leaves.
    pub fn new(leaves: &[Hash]) -> Tree {
        assert!(!leaves.is_empty() && leaves.len() <= GROUP);
        let mut level = leaves.to_vec();
        level.resize(leaves.len().next_power_of_two(), [0u8; HASH_LEN]);
        let mut levels = vec![level];
        while levels.last().unwrap().len() > 1 {
            let next = levels
                .last()
                .unwrap()
                .chunks_exact(2)
                .map(|p| node_hash(&p[0], &p[1]))
                .collect();
            levels.push(next);
        }
        Tree { levels }
    }

    pub fn depth(&self) -> u8 {
        (self.levels.len() - 1) as u8
    }

    pub fn root(&self) -> Hash {
        self.levels.last().unwrap()[0]
    }

    pub fn proof(&self, mut index: usize, out: &mut Vec<u8>) {
        for level in &self.levels[..self.levels.len() - 1] {
            out.extend_from_slice(&level[index ^ 1]);
            index >>= 1;
        }
    }
}

fn signed_bytes(meta: &Meta, depth: u8, root: &Hash) -> [u8; 97] {
    let mut b = [0u8; 97];
    b[..13].copy_from_slice(DOMAIN);
    b[13] = meta.kind as u8;
    b[14..46].copy_from_slice(&meta.origin);
    b[46..62].copy_from_slice(&meta.msg_id);
    b[62..66].copy_from_slice(&meta.msg_len.to_be_bytes());
    b[66..74].copy_from_slice(&meta.sent_ns.to_be_bytes());
    b[74..76].copy_from_slice(&meta.symbol.to_be_bytes());
    b[76] = depth;
    b[77..].copy_from_slice(root);
    b
}

fn ack_bytes(acker: &[u8; 32], msg_id: &MsgId) -> [u8; 65] {
    let mut b = [0u8; 65];
    b[..17].copy_from_slice(ACK_DOMAIN);
    b[17..49].copy_from_slice(acker);
    b[49..].copy_from_slice(msg_id);
    b
}

pub fn sign_root(sk: &SigningKey, meta: &Meta, depth: u8, root: &Hash) -> [u8; 64] {
    sk.sign(&signed_bytes(meta, depth, root)).to_bytes()
}

pub fn verify_root(vk: &VerifyingKey, meta: &Meta, depth: u8, root: &Hash, sig: &[u8; 64]) -> bool {
    vk.verify(
        &signed_bytes(meta, depth, root),
        &Signature::from_bytes(sig),
    )
    .is_ok()
}

pub fn verify_ack(vk: &VerifyingKey, msg_id: &MsgId, sig: &[u8; 64]) -> bool {
    vk.verify(
        &ack_bytes(vk.as_bytes(), msg_id),
        &Signature::from_bytes(sig),
    )
    .is_ok()
}

#[allow(clippy::too_many_arguments)]
pub fn write(
    out: &mut Vec<u8>,
    meta: &Meta,
    depth: u8,
    leaf: u8,
    sig: &[u8; 64],
    chunk_id: u32,
    first_hop: u16,
    proof: &[u8],
    payload: &[u8],
) {
    out.clear();
    out.extend_from_slice(&[VERSION, meta.kind as u8, depth, leaf]);
    out.extend_from_slice(&meta.origin);
    out.extend_from_slice(sig);
    out.extend_from_slice(&meta.msg_id);
    out.extend_from_slice(&meta.msg_len.to_be_bytes());
    out.extend_from_slice(&meta.sent_ns.to_be_bytes());
    out.extend_from_slice(&meta.symbol.to_be_bytes());
    out.extend_from_slice(&chunk_id.to_be_bytes());
    out.extend_from_slice(&first_hop.to_be_bytes());
    out.extend_from_slice(proof);
    out.extend_from_slice(payload);
}

pub fn write_ack(out: &mut Vec<u8>, sk: &SigningKey, msg_id: &MsgId) {
    let acker = sk.verifying_key().to_bytes();
    let sig = sk.sign(&ack_bytes(&acker, msg_id)).to_bytes();
    let meta = Meta {
        kind: Kind::Ack,
        origin: acker,
        msg_id: *msg_id,
        msg_len: 0,
        sent_ns: 0,
        symbol: 0,
    };
    write(out, &meta, 0, 0, &sig, 0, 0, &[], &[]);
}

/// Structural checks only; signatures and proofs are the caller's job.
pub fn parse(b: &[u8]) -> Option<Packet<'_>> {
    if b.len() < FIXED || b.len() > MAX_DATAGRAM || b[0] != VERSION {
        return None;
    }
    let kind = match b[1] {
        0 => Kind::Broadcast,
        1 => Kind::Unicast,
        2 => Kind::Ack,
        _ => return None,
    };
    let (depth, leaf) = (b[2], b[3]);
    let meta = Meta {
        kind,
        origin: b[4..36].try_into().ok()?,
        msg_id: b[100..116].try_into().ok()?,
        msg_len: u32::from_be_bytes(b[116..120].try_into().ok()?),
        sent_ns: u64::from_be_bytes(b[120..128].try_into().ok()?),
        symbol: u16::from_be_bytes(b[128..130].try_into().ok()?),
    };
    let proof_len = depth as usize * HASH_LEN;
    let symbol = meta.symbol as usize;
    if depth as usize > MAX_DEPTH
        || leaf as usize >= 1 << depth
        || b.len() != FIXED + proof_len + symbol
    {
        return None;
    }
    if kind == Kind::Ack {
        if symbol != 0 || depth != 0 {
            return None;
        }
    } else {
        let len = meta.msg_len as usize;
        // A message that fits one chunk travels as replicas of exactly its
        // own length; anything longer uses full-size symbols.
        let ok = if len <= SYMBOL {
            symbol == len
        } else {
            symbol == SYMBOL
        };
        if len == 0 || len > MAX_MSG || !ok {
            return None;
        }
    }
    Some(Packet {
        meta,
        depth,
        leaf,
        sig: b[36..100].try_into().ok()?,
        chunk_id: u32::from_be_bytes(b[130..134].try_into().ok()?),
        first_hop: u16::from_be_bytes(b[134..136].try_into().ok()?),
        proof: &b[FIXED..FIXED + proof_len],
        payload: &b[FIXED + proof_len..],
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merkle_proofs_verify_for_every_leaf_and_size() {
        for n in 1..=GROUP {
            let leaves: Vec<Hash> = (0..n)
                .map(|i| leaf_hash(i as u32, 7, &[i as u8; 40]))
                .collect();
            let tree = Tree::new(&leaves);
            for (i, leaf) in leaves.iter().enumerate() {
                let mut proof = Vec::new();
                tree.proof(i, &mut proof);
                assert_eq!(proof.len(), tree.depth() as usize * HASH_LEN);
                assert_eq!(root_of(*leaf, i, &proof), tree.root());
                let other = leaf_hash(i as u32, 8, &[i as u8; 40]);
                assert_ne!(root_of(other, i, &proof), tree.root());
            }
        }
    }

    #[test]
    fn full_chunk_fits_the_datagram_and_round_trips() {
        let sk = SigningKey::from_bytes(&[3; 32]);
        let meta = Meta {
            kind: Kind::Broadcast,
            origin: sk.verifying_key().to_bytes(),
            msg_id: [9; 16],
            msg_len: 5000,
            sent_ns: 42,
            symbol: SYMBOL as u16,
        };
        let payload = [0xabu8; SYMBOL];
        let leaves: Vec<Hash> = (0..GROUP)
            .map(|i| leaf_hash(i as u32, 1, &payload))
            .collect();
        let tree = Tree::new(&leaves);
        let sig = sign_root(&sk, &meta, tree.depth(), &tree.root());
        let (mut proof, mut out) = (Vec::new(), Vec::new());
        tree.proof(31, &mut proof);
        write(
            &mut out,
            &meta,
            tree.depth(),
            31,
            &sig,
            31,
            1,
            &proof,
            &payload,
        );
        assert!(out.len() <= MAX_DATAGRAM);
        let p = parse(&out).unwrap();
        assert_eq!(p.meta, meta);
        assert_eq!((p.chunk_id, p.first_hop, p.leaf), (31, 1, 31));
        let root = root_of(
            leaf_hash(p.chunk_id, p.first_hop, p.payload),
            p.leaf as usize,
            p.proof,
        );
        assert!(verify_root(
            &sk.verifying_key(),
            &p.meta,
            p.depth,
            &root,
            p.sig
        ));
        assert!(parse(&out[..out.len() - 1]).is_none());
    }
}
