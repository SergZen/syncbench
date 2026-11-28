//! Deterministic, platform-independent workload primitives.
//!
//! Everything here is pure integer arithmetic on `u64`. That is deliberate:
//! floating point `sin`/`exp`/`sqrt` implementations are allowed to differ
//! between libm versions and CPU architectures, which would make the reported
//! checksums non-reproducible. Integer mixing is bit-identical everywhere.

/// splitmix64's golden-ratio increment.
pub const GOLDEN: u64 = 0x9E37_79B9_7F4A_7C15;

/// The splitmix64 finalizer: a bijective avalanche function.
#[inline(always)]
pub fn splitmix64(z: u64) -> u64 {
    let z = z.wrapping_add(GOLDEN);
    let z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    let z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// The per-event "heavy" computation.
///
/// Returns `(key_raw, weight)`. `key_raw` is reduced modulo the key-space size
/// by the caller; `weight` is in `1..=8` so that the final accumulator stays
/// well inside `u64` for every configuration used by this project.
///
/// `rounds` controls how much arithmetic is performed per event. It is a
/// *global* property of the workload, identical for every strategy and every
/// thread count, which is what makes the comparison apples-to-apples.
#[inline(always)]
pub fn event(index: u64, seed: u64, rounds: u32) -> (u64, u64) {
    let mut x = index ^ seed;
    let mut r = 0u32;
    while r < rounds {
        x = splitmix64(x ^ (r as u64).wrapping_mul(GOLDEN));
        r += 1;
    }
    // Independent second mix so the weight is not correlated with the key.
    let weight = 1 + (splitmix64(x ^ 0xA5A5_A5A5_A5A5_A5A5) & 7);
    (x, weight)
}

/// Reduce a raw key into the key space.
#[inline(always)]
pub fn key(raw: u64, keys: usize) -> usize {
    (raw % keys as u64) as usize
}

/// Key selected by the `q`-th read in the query phase.
#[inline(always)]
pub fn query_key(q: u64, seed: u64, keys: usize) -> usize {
    (splitmix64(q ^ seed ^ 0x5DEE_CE66_D1CE_2A5B) % keys as u64) as usize
}

/// Order-independent-of-timing checksum over the final accumulator table.
///
/// FNV-1a with a final avalanche. Used to prove that every strategy computed
/// exactly the same result, not merely a similar-looking one.
pub fn checksum(table: &[u64]) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    for &v in table {
        h ^= v;
        h = h.wrapping_mul(0x0000_0100_0000_01B3);
        h ^= h >> 29;
    }
    h
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splitmix_is_deterministic_and_avalanches() {
        assert_eq!(splitmix64(0), 0xE220_A839_7B1D_CDAF);
        assert_ne!(splitmix64(0), splitmix64(1));
    }

    #[test]
    fn weights_are_bounded() {
        for i in 0..10_000u64 {
            let (_, w) = event(i, 7, 8);
            assert!((1..=8).contains(&w), "weight out of range: {w}");
        }
    }

    #[test]
    fn checksum_detects_single_bit_flip() {
        let a = vec![1u64, 2, 3, 4];
        let mut b = a.clone();
        b[2] ^= 1;
        assert_ne!(checksum(&a), checksum(&b));
    }
}
