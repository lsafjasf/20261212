const SEED: u64 = 0x9e37_79b9_7f4a_7c15;
const MUL: u64 = 0xbf58_476d_1ce4_e5b9;

/// A fast, deterministic checksum for immutable generation payloads.
///
/// This is an integrity check for the mapped publication protocol, not a
/// cryptographic hash.
pub(crate) fn checksum64(bytes: &[u8]) -> u64 {
    let mut hash = SEED ^ bytes.len() as u64;
    let (chunks, remainder) = bytes.as_chunks::<8>();

    for chunk in chunks {
        let word = u64::from_le_bytes(*chunk);
        hash ^= word.wrapping_mul(MUL);
        hash = hash.rotate_left(27).wrapping_mul(0x94d0_49bb_1331_11eb);
    }

    let mut tail = 0u64;
    for (shift, byte) in remainder.iter().enumerate() {
        tail |= u64::from(*byte) << (shift * 8);
    }
    hash ^= tail.wrapping_mul(MUL);
    hash ^= hash >> 30;
    hash = hash.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    hash ^= hash >> 27;
    hash = hash.wrapping_mul(0x94d0_49bb_1331_11eb);
    hash ^ (hash >> 31)
}

#[cfg(test)]
mod tests {
    use super::checksum64;

    #[test]
    fn checksum_is_deterministic_and_length_sensitive() {
        assert_eq!(
            checksum64(b"committed generation"),
            checksum64(b"committed generation")
        );
        assert_ne!(
            checksum64(b"committed generation"),
            checksum64(b"committed generatioN")
        );
        assert_ne!(checksum64(b""), checksum64(b"\0"));
    }
}
