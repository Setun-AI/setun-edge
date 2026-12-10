//! Erasure code: systematic RaptorQ over one source block.
//!
//! Source chunks are plain slices of the message, so they can leave before
//! the encoder exists; only repair chunks need it. A message that fits one
//! chunk is not coded at all: every chunk is a copy.

use crate::wire::SYMBOL;
use raptorq::{Decoder, Encoder, EncodingPacket, ObjectTransmissionInformation, PayloadId};
use std::borrow::Cow;

pub fn source_chunks(len: usize) -> u32 {
    len.div_ceil(SYMBOL) as u32
}

fn oti(len: usize) -> ObjectTransmissionInformation {
    ObjectTransmissionInformation::new(len as u64, SYMBOL as u16, 1, 1, 8)
}

/// Source chunk `i`; the last one is zero-padded to a full symbol.
pub fn source_chunk(msg: &[u8], i: u32) -> Cow<'_, [u8]> {
    let start = i as usize * SYMBOL;
    let end = (start + SYMBOL).min(msg.len());
    if end - start == SYMBOL {
        Cow::Borrowed(&msg[start..end])
    } else {
        let mut v = msg[start..end].to_vec();
        v.resize(SYMBOL, 0);
        Cow::Owned(v)
    }
}

pub struct Repair {
    encoder: Encoder,
}

impl Repair {
    pub fn new(msg: &[u8]) -> Repair {
        Repair {
            encoder: Encoder::new(msg, oti(msg.len())),
        }
    }

    /// `n` repair chunks starting at repair index `start`, as (chunk id, payload).
    pub fn chunks(&self, start: u32, n: u32) -> Vec<(u32, Vec<u8>)> {
        self.encoder.get_block_encoders()[0]
            .repair_packets(start, n)
            .into_iter()
            .map(|p| {
                let (id, data) = p.split();
                (id.encoding_symbol_id(), data)
            })
            .collect()
    }
}

pub struct Reassembly {
    decoder: Decoder,
}

impl Reassembly {
    pub fn new(len: usize) -> Reassembly {
        Reassembly {
            decoder: Decoder::new(oti(len)),
        }
    }

    /// Feed one distinct chunk; returns the message once enough have arrived.
    pub fn push(&mut self, chunk_id: u32, payload: &[u8]) -> Option<Vec<u8>> {
        self.decoder.decode(EncodingPacket::new(
            PayloadId::new(0, chunk_id),
            payload.to_vec(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::{rngs::StdRng, seq::SliceRandom, Rng, SeedableRng};

    #[test]
    fn decodes_from_any_sufficient_subset() {
        let mut rng = StdRng::seed_from_u64(1);
        for len in [SYMBOL + 1, 3 * SYMBOL, 8_000, 65_536, 200_001] {
            let msg: Vec<u8> = (0..len).map(|_| rng.gen()).collect();
            let k = source_chunks(len);
            let mut all: Vec<(u32, Vec<u8>)> = (0..k)
                .map(|i| (i, source_chunk(&msg, i).into_owned()))
                .collect();
            all.extend(Repair::new(&msg).chunks(0, k + 8));
            for round in 0..20 {
                all.shuffle(&mut rng);
                let mut r = Reassembly::new(len);
                let mut out = None;
                // RaptorQ needs K chunks plus, rarely, one or two more.
                for (used, (id, data)) in all.iter().enumerate() {
                    out = r.push(*id, data);
                    if out.is_some() {
                        assert!(
                            used < k as usize + 3,
                            "len {len} round {round}: needed {} of k {k}",
                            used + 1
                        );
                        break;
                    }
                }
                assert_eq!(out.as_deref(), Some(&msg[..]), "len {len} round {round}");
            }
        }
    }

    #[test]
    fn source_chunks_alone_decode() {
        let msg = vec![7u8; 2 * SYMBOL + 5];
        let mut r = Reassembly::new(msg.len());
        assert!(r.push(0, &source_chunk(&msg, 0)).is_none());
        assert!(r.push(2, &source_chunk(&msg, 2)).is_none());
        assert_eq!(r.push(1, &source_chunk(&msg, 1)), Some(msg));
    }
}
