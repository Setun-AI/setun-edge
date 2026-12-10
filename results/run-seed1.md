# setun-edge local testnet

6 nodes on 127.0.0.1 (seed 1): Lisbon, Frankfurt, Moscow, Almaty, Novosibirsk, Vladivostok.
Messages go Lisbon to Vladivostok: 10104 km on the great circle.

- Light in vacuum over that distance: 33.70 ms. Nothing can be faster.
- Light in straight fibre: 49.53 ms.
- Modelled link (fibre 1.3x longer than the great circle): 64.391 ms one way. This is the floor below.

## Processing cost, no network

| message | chunks sent (broadcast) | first chunk ready | all chunks ready |
|---|---|---|---|
| 600 B (frame offer) | 7 | 16.9 µs | 17.3 µs |
| 8 KB (frame result) | 35 | 22.8 µs | 92.0 µs |
| 64 KB (input artifact) | 206 | 40.5 µs | 387.2 µs |

One 1,196-byte datagram through this machine's loopback UDP stack (send, busy-polled receive): median 7.1 µs, p99 12.9 µs.

## clean links

Retransmission timeout for arq and fec: 130.8 ms.

| message | mode | delivered | p50 ms | p99 ms | max ms | p50 over floor | datagrams per message |
|---|---|---|---|---|---|---|---|
| 600 B (frame offer) | arq | 400/400 | 64.469 | 64.554 | 64.834 | 78 µs | 2 |
| 600 B (frame offer) | fec | 400/400 | 64.471 | 64.572 | 66.565 | 80 µs | 6 |
| 600 B (frame offer) | cast | 400/400 | 64.465 | 64.533 | 64.891 | 74 µs | 35 |
| 8 KB (frame result) | arq | 300/300 | 64.534 | 64.662 | 64.774 | 143 µs | 10 |
| 8 KB (frame result) | fec | 300/300 | 64.533 | 64.714 | 65.845 | 142 µs | 22 |
| 8 KB (frame result) | cast | 300/300 | 64.969 | 72.186 | 80.301 | 578 µs | 175 |
| 64 KB (input artifact) | arq | 100/100 | 65.062 | 65.253 | 65.259 | 671 µs | 70 |
| 64 KB (input artifact) | fec | 100/100 | 65.082 | 65.320 | 65.430 | 690 µs | 116 |
| 64 KB (input artifact) | cast | 100/100 | 65.700 | 66.087 | 66.147 | 1.31 ms | 1030 |

## 1% loss, 0.1 ms mean jitter

Retransmission timeout for arq and fec: 131.6 ms.

| message | mode | delivered | p50 ms | p99 ms | max ms | p50 over floor | datagrams per message |
|---|---|---|---|---|---|---|---|
| 600 B (frame offer) | arq | 400/400 | 64.556 | 196.138 | 196.453 | 165 µs | 2 |
| 600 B (frame offer) | fec | 400/400 | 64.494 | 64.603 | 64.651 | 102 µs | 6 |
| 600 B (frame offer) | cast | 400/400 | 64.541 | 65.014 | 65.210 | 150 µs | 35 |
| 8 KB (frame result) | arq | 300/300 | 64.743 | 196.489 | 196.614 | 352 µs | 11 |
| 8 KB (frame result) | fec | 300/300 | 64.632 | 65.368 | 67.474 | 241 µs | 22 |
| 8 KB (frame result) | cast | 300/300 | 65.114 | 67.104 | 73.219 | 722 µs | 174 |
| 64 KB (input artifact) | arq | 100/100 | 67.366 | 196.687 | 196.774 | 2.97 ms | 79 |
| 64 KB (input artifact) | fec | 100/100 | 65.172 | 65.743 | 66.822 | 781 µs | 119 |
| 64 KB (input artifact) | cast | 100/100 | 65.769 | 66.796 | 79.914 | 1.38 ms | 1027 |

## 5% loss, 0.5 ms mean jitter

Retransmission timeout for arq and fec: 134.8 ms.

| message | mode | delivered | p50 ms | p99 ms | max ms | p50 over floor | datagrams per message |
|---|---|---|---|---|---|---|---|
| 600 B (frame offer) | arq | 400/400 | 64.901 | 200.056 | 203.300 | 510 µs | 2 |
| 600 B (frame offer) | fec | 400/400 | 64.564 | 64.967 | 65.132 | 172 µs | 7 |
| 600 B (frame offer) | cast | 400/400 | 64.827 | 66.047 | 66.293 | 436 µs | 34 |
| 8 KB (frame result) | arq | 300/300 | 66.188 | 201.014 | 334.322 | 1.80 ms | 13 |
| 8 KB (frame result) | fec | 300/300 | 64.809 | 65.108 | 65.247 | 418 µs | 25 |
| 8 KB (frame result) | cast | 300/300 | 65.682 | 70.618 | 75.228 | 1.29 ms | 169 |
| 64 KB (input artifact) | arq | 100/100 | 199.730 | 200.111 | 200.208 | 135.34 ms | 89 |
| 64 KB (input artifact) | fec | 100/100 | 65.333 | 65.683 | 65.827 | 941 µs | 126 |
| 64 KB (input artifact) | cast | 100/100 | 66.608 | 67.234 | 67.612 | 2.22 ms | 992 |

## 2% loss, 0.2 ms mean jitter, direct Lisbon-Vladivostok link down

Retransmission timeout for arq and fec: 132.4 ms.

| message | mode | delivered | p50 ms | p99 ms | max ms | p50 over floor | datagrams per message |
|---|---|---|---|---|---|---|---|
| 600 B (frame offer) | arq | 0/400 | - | - | - | - | 16 |
| 600 B (frame offer) | fec | 0/400 | - | - | - | - | 20 |
| 600 B (frame offer) | cast | 400/400 | 65.157 | 65.951 | 66.016 | 766 µs | 31 |
| 8 KB (frame result) | arq | 0/300 | - | - | - | - | 54 |
| 8 KB (frame result) | fec | 0/300 | - | - | - | - | 66 |
| 8 KB (frame result) | cast | 300/300 | 66.185 | 66.522 | 66.681 | 1.79 ms | 145 |
| 64 KB (input artifact) | arq | 0/100 | - | - | - | - | 339 |
| 64 KB (input artifact) | fec | 0/100 | - | - | - | - | 385 |
| 64 KB (input artifact) | cast | 100/100 | 67.085 | 75.559 | 75.903 | 2.69 ms | 852 |

## Per-datagram processing inside a node, all scenarios

Time from the datagram leaving `recv_from` to the node being done with it.

| work | datagrams | p50 | p99 |
|---|---|---|---|
| check Merkle proof, store chunk (signature already checked for its group) | 573835 | 1.25 µs | 13.83 µs |
| same, plus queue the chunk for the four other peers | 92777 | 1.96 µs | 9.67 µs |
| first chunk of a group: ed25519 verification | 34707 | 21.08 µs | 94.83 µs |
| one-chunk message: ed25519 verification and delivery | 10616 | 26.83 µs | 124.75 µs |
| last chunk of a longer message: decode and deliver | 10184 | 32.42 µs | 286.62 µs |

Totals: 722119 datagrams received, 505508 forwarded, 45323 signature verifications, 0 rejected, 0 malformed.

Busy-loop gaps longer than 1 ms across the 6 node threads: 1187, the longest 22.1 ms. Each one is this machine pausing a node, and it shows up in the latency tails above.
