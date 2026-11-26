use anyhow::{Context, Result};
use snap::raw::{Decoder, Encoder};

pub(crate) fn compress(data: &[u8], max_uncompressed: usize) -> Result<Vec<u8>> {
    anyhow::ensure!(
        data.len() <= max_uncompressed,
        "uncompressed Snappy payload exceeds {max_uncompressed} bytes"
    );
    Encoder::new()
        .compress_vec(data)
        .context("Snappy-compressing protocol payload")
}

pub(crate) fn decompress(data: &[u8], max_uncompressed: usize) -> Result<Vec<u8>> {
    let max_compressed = max_uncompressed
        .saturating_add(max_uncompressed / 6)
        .saturating_add(64);
    anyhow::ensure!(
        data.len() <= max_compressed,
        "compressed Snappy payload exceeds {max_compressed} bytes"
    );
    let decoded_size = snap::raw::decompress_len(data).context("reading Snappy payload length")?;
    anyhow::ensure!(
        decoded_size <= max_uncompressed,
        "decompressed Snappy payload exceeds {max_uncompressed} bytes"
    );
    Decoder::new()
        .decompress_vec(data)
        .context("Snappy-decompressing protocol payload")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_compressed_payload() {
        let payload = vec![0x42; 256];
        let compressed = compress(&payload, 256).unwrap();
        assert_eq!(decompress(&compressed, 256).unwrap(), payload);
    }

    #[test]
    fn rejects_declared_oversized_payload_before_decompression() {
        let compressed = compress(&vec![0; 257], 257).unwrap();
        assert!(decompress(&compressed, 256).is_err());
    }

    #[test]
    fn rejects_invalid_snappy_data() {
        assert!(decompress(&[0xff, 0xff], 256).is_err());
    }
}
