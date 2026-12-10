//! Link model shared by the simulator and the loopback testnet: a delay,
//! a loss probability and exponential jitter for every ordered pair.

use rand::Rng;

pub struct City {
    pub name: &'static str,
    pub lat: f64,
    pub lon: f64,
}

/// West to east across Eurasia, roughly along the terrestrial fibre routes.
pub const EURASIA: [City; 6] = [
    City {
        name: "Lisbon",
        lat: 38.72,
        lon: -9.14,
    },
    City {
        name: "Frankfurt",
        lat: 50.11,
        lon: 8.68,
    },
    City {
        name: "Moscow",
        lat: 55.76,
        lon: 37.62,
    },
    City {
        name: "Almaty",
        lat: 43.24,
        lon: 76.89,
    },
    City {
        name: "Novosibirsk",
        lat: 55.03,
        lon: 82.92,
    },
    City {
        name: "Vladivostok",
        lat: 43.12,
        lon: 131.89,
    },
];

/// Light in vacuum, and in fibre with a refractive index near 1.47.
pub const VACUUM_KM_PER_MS: f64 = 299.792;
pub const FIBRE_KM_PER_MS: f64 = 204.0;

/// Great-circle distance.
pub fn km(a: &City, b: &City) -> f64 {
    let (p1, p2) = (a.lat.to_radians(), b.lat.to_radians());
    let (dp, dl) = (p2 - p1, (b.lon - a.lon).to_radians());
    let h = (dp / 2.0).sin().powi(2) + p1.cos() * p2.cos() * (dl / 2.0).sin().powi(2);
    2.0 * 6371.0 * h.sqrt().asin()
}

#[derive(Clone)]
pub struct Links {
    pub delay_ns: Vec<Vec<u64>>,
    pub loss: Vec<Vec<f64>>,
    /// Mean of the exponential jitter added to every datagram.
    pub jitter_ns: u64,
}

impl Links {
    pub fn uniform(n: usize, delay_ns: u64, loss: f64, jitter_ns: u64) -> Links {
        Links {
            delay_ns: vec![vec![delay_ns; n]; n],
            loss: vec![vec![loss; n]; n],
            jitter_ns,
        }
    }

    /// Fibre laid `route_factor` times longer than the great circle.
    pub fn geo(cities: &[City], route_factor: f64, loss: f64, jitter_ns: u64) -> Links {
        let n = cities.len();
        let delay_ns = (0..n)
            .map(|a| {
                (0..n)
                    .map(|b| {
                        (km(&cities[a], &cities[b]) * route_factor / FIBRE_KM_PER_MS * 1e6) as u64
                    })
                    .collect()
            })
            .collect();
        Links {
            delay_ns,
            loss: vec![vec![loss; n]; n],
            jitter_ns,
        }
    }

    /// Delay for one datagram, or `None` if it is lost.
    pub fn sample(&self, from: usize, to: usize, rng: &mut impl Rng) -> Option<u64> {
        let loss = self.loss[from][to];
        if loss > 0.0 && rng.gen::<f64>() < loss {
            return None;
        }
        let jitter = if self.jitter_ns == 0 {
            0
        } else {
            (-(1.0 - rng.gen::<f64>()).ln() * self.jitter_ns as f64) as u64
        };
        Some(self.delay_ns[from][to] + jitter)
    }
}
