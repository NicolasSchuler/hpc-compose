//! Lowercase hexadecimal encoding for digests and cache keys.

const HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";

/// Encodes `bytes` as lowercase ASCII hexadecimal without per-byte allocations.
#[must_use]
pub(crate) fn encode_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for &byte in bytes {
        out.push(HEX_DIGITS[(byte >> 4) as usize] as char);
        out.push(HEX_DIGITS[(byte & 0x0f) as usize] as char);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::encode_hex;

    #[test]
    fn encodes_empty_and_multi_byte_slices_as_lowercase_hex() {
        assert_eq!(encode_hex(&[]), "");
        assert_eq!(encode_hex(&[0x00, 0x09, 0x0a, 0x5f, 0xff]), "00090a5fff");
        assert_eq!(encode_hex(b"abc"), "616263");
    }
}
