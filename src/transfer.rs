use std::ffi::OsStr;
use std::path::Path;

use crate::error::{FrsError, Result};
use crate::model::{CompressionMode, PayloadEncoding};

pub fn encode_payload(
    path: &Path,
    data: &[u8],
    mode: &CompressionMode,
) -> Result<(PayloadEncoding, Vec<u8>)> {
    match mode {
        CompressionMode::Off => Ok((PayloadEncoding::Raw, data.to_vec())),
        CompressionMode::Zstd => zstd_payload(data),
        CompressionMode::Auto => {
            if !looks_compressible(path) || data.len() < 512 {
                return Ok((PayloadEncoding::Raw, data.to_vec()));
            }
            let (encoding, encoded) = zstd_payload(data)?;
            if encoded.len() + 32 < data.len() {
                Ok((encoding, encoded))
            } else {
                Ok((PayloadEncoding::Raw, data.to_vec()))
            }
        }
    }
}

pub fn decode_payload(
    encoding: &PayloadEncoding,
    encoded: Vec<u8>,
    expected_len: u64,
) -> Result<Vec<u8>> {
    let decoded = match encoding {
        PayloadEncoding::Raw => encoded,
        PayloadEncoding::Zstd => zstd::stream::decode_all(&encoded[..])
            .map_err(|err| FrsError::io("decompress zstd payload", err))?,
    };
    if decoded.len() as u64 != expected_len {
        return Err(FrsError::Protocol(format!(
            "decoded payload length mismatch: got {}, expected {expected_len}",
            decoded.len()
        )));
    }
    Ok(decoded)
}

fn zstd_payload(data: &[u8]) -> Result<(PayloadEncoding, Vec<u8>)> {
    let encoded = zstd::stream::encode_all(data, 1)
        .map_err(|err| FrsError::io("compress zstd payload", err))?;
    Ok((PayloadEncoding::Zstd, encoded))
}

fn looks_compressible(path: &Path) -> bool {
    let Some(ext) = path.extension().and_then(OsStr::to_str) else {
        return true;
    };
    !matches!(
        ext.to_ascii_lowercase().as_str(),
        "7z" | "avi"
            | "avif"
            | "br"
            | "bz2"
            | "dmg"
            | "flac"
            | "gif"
            | "gz"
            | "heic"
            | "jpeg"
            | "jpg"
            | "lz4"
            | "mov"
            | "mp3"
            | "mp4"
            | "ogg"
            | "png"
            | "rar"
            | "webm"
            | "webp"
            | "xz"
            | "zip"
            | "zst"
    )
}
