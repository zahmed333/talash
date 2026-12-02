//! Small shared utilities: hashing, the tokenizer every engine must agree on,
//! and a dependency-free deterministic random generator.

use xxhash_rust::xxh3;

#[inline]
pub fn hash64(b: &[u8]) -> u64 {
    xxh3::xxh3_64(b)
}

#[inline]
pub fn hash64_seed(b: &[u8], seed: u64) -> u64 {
    xxh3::xxh3_64_with_seed(b, seed)
}

#[inline]
pub fn hash128_seed(b: &[u8], seed: u64) -> u128 {
    xxh3::xxh3_128_with_seed(b, seed)
}

/// A strong 64-bit mixer (the splitmix64 finalizer).
#[inline]
pub fn mix64(mut x: u64) -> u64 {
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

/// Hash of a 128-bit id.
#[inline]
pub fn id_hash(id: u128) -> u64 {
    mix64((id as u64) ^ mix64((id >> 64) as u64).rotate_left(23))
}

#[inline]
fn is_token_byte(c: u8) -> bool {
    c.is_ascii_alphanumeric() || c == b'_' || c >= 0x80
}

/// Call `f` with each token of `text`, lowercased.
///
/// A token is a maximal run of ASCII letters, digits, `_`, and any non-ASCII
/// bytes. Only ASCII letters are case-folded. `buf` is scratch space.
pub fn for_each_token(text: &str, buf: &mut String, mut f: impl FnMut(&str)) {
    let b = text.as_bytes();
    let mut i = 0;
    while i < b.len() {
        while i < b.len() && !is_token_byte(b[i]) {
            i += 1;
        }
        let s = i;
        let mut upper = false;
        while i < b.len() && is_token_byte(b[i]) {
            upper |= b[i].is_ascii_uppercase();
            i += 1;
        }
        if i > s {
            // Splits happen only at ASCII bytes, so these are char boundaries.
            let t = &text[s..i];
            if upper {
                buf.clear();
                buf.push_str(t);
                buf.make_ascii_lowercase();
                f(buf.as_str());
            } else {
                f(t);
            }
        }
    }
}

/// xoshiro256++ seeded by splitmix64. Deterministic across platforms.
#[derive(Clone, Debug)]
pub struct Rng([u64; 4]);

impl Rng {
    pub fn new(seed: u64) -> Rng {
        let mut s = seed;
        let mut next = || {
            s = s.wrapping_add(0x9e37_79b9_7f4a_7c15);
            mix64(s)
        };
        Rng([next(), next(), next(), next()])
    }

    #[inline]
    pub fn next_u64(&mut self) -> u64 {
        let s = &mut self.0;
        let r = s[0].wrapping_add(s[3]).rotate_left(23).wrapping_add(s[0]);
        let t = s[1] << 17;
        s[2] ^= s[0];
        s[3] ^= s[1];
        s[1] ^= s[2];
        s[0] ^= s[3];
        s[2] ^= t;
        s[3] = s[3].rotate_left(45);
        r
    }

    /// Uniform in `0..n`. `n` must be non-zero.
    #[inline]
    pub fn below(&mut self, n: u64) -> u64 {
        ((self.next_u64() as u128 * n as u128) >> 64) as u64
    }

    /// Uniform in `lo..hi`.
    #[inline]
    pub fn range(&mut self, lo: u64, hi: u64) -> u64 {
        lo + self.below(hi - lo)
    }

    /// Uniform in `[0, 1)`.
    #[inline]
    pub fn f64(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 * (1.0 / (1u64 << 53) as f64)
    }

    #[inline]
    pub fn chance(&mut self, p: f64) -> bool {
        self.f64() < p
    }

    /// Standard normal (Box-Muller).
    pub fn normal(&mut self) -> f64 {
        let u = (1.0 - self.f64()).max(f64::MIN_POSITIVE);
        let v = self.f64();
        (-2.0 * u.ln()).sqrt() * (std::f64::consts::TAU * v).cos()
    }

    pub fn lognormal(&mut self, mu: f64, sigma: f64) -> f64 {
        (mu + sigma * self.normal()).exp()
    }

    /// Index drawn with probability proportional to `weights`.
    pub fn weighted(&mut self, weights: &[f64]) -> usize {
        let total: f64 = weights.iter().sum();
        let mut x = self.f64() * total;
        for (i, w) in weights.iter().enumerate() {
            if x < *w {
                return i;
            }
            x -= w;
        }
        weights.len() - 1
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tokenizer() {
        let mut buf = String::new();
        let mut got = Vec::new();
        for_each_token("Tool[shell]: Hello_World 42, naïve-café!", &mut buf, |t| got.push(t.to_string()));
        assert_eq!(got, ["tool", "shell", "hello_world", "42", "naïve", "café"]);
    }

    #[test]
    fn rng_is_deterministic_and_in_range() {
        let (mut a, mut b) = (Rng::new(7), Rng::new(7));
        for _ in 0..1000 {
            let x = a.below(10);
            assert_eq!(x, b.below(10));
            assert!(x < 10);
            let f = a.f64();
            b.f64();
            assert!((0.0..1.0).contains(&f));
        }
        let mut c = Rng::new(1);
        let mut counts = [0u32; 3];
        for _ in 0..30_000 {
            counts[c.weighted(&[1.0, 2.0, 7.0])] += 1;
        }
        assert!(counts[0] < counts[1] && counts[1] < counts[2]);
    }
}
