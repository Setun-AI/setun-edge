//! Erasure-coded UDP message passing for Setun frames.
//!
//! The crate is sans-IO at its core: [`cast::Caster`] turns a message into
//! signed datagrams and turns datagrams back into messages, and the caller
//! owns sockets and clocks. [`sim`] drives it in virtual time; the
//! `edge-testnet` binary drives it over real UDP on loopback.

pub mod cast;
pub mod code;
pub mod links;
pub mod sim;
pub mod wire;
