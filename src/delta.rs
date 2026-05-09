use std::collections::HashMap;
use std::fs::File;
use std::io::{BufReader, Read, Seek, SeekFrom, Write};
use std::path::Path;

use crate::error::{FrsError, Result};
use crate::model::{BlockSignature, CompressionMode, DeltaOp};
use crate::transfer::encode_payload;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PreparedDelta {
    pub ops: Vec<DeltaOp>,
    pub data_segments: Vec<Vec<u8>>,
    pub encoded_bytes: u64,
}

const LITERAL_FLUSH_BYTES: usize = 4 * 1024 * 1024;

pub fn build_signatures(path: &Path, block_size: u64) -> Result<Vec<BlockSignature>> {
    let block_size = checked_block_size(block_size)?;
    let mut file =
        File::open(path).map_err(|err| FrsError::io(format!("open {}", path.display()), err))?;
    let mut signatures = Vec::new();
    let mut offset = 0_u64;
    let mut buffer = vec![0_u8; block_size];

    loop {
        let read = file
            .read(&mut buffer)
            .map_err(|err| FrsError::io(format!("read {}", path.display()), err))?;
        if read == 0 {
            break;
        }
        let bytes = &buffer[..read];
        signatures.push(BlockSignature {
            offset,
            len: read as u64,
            weak: weak_checksum(bytes),
            strong: strong_checksum(bytes),
        });
        offset += read as u64;
    }

    Ok(signatures)
}

pub fn build_delta(
    source_path: &Path,
    block_size: u64,
    signatures: &[BlockSignature],
    compression: &CompressionMode,
) -> Result<PreparedDelta> {
    let block_size = checked_block_size(block_size)?;
    let file = File::open(source_path)
        .map_err(|err| FrsError::io(format!("open {}", source_path.display()), err))?;
    let mut reader = BufReader::new(file);

    let mut by_weak: HashMap<u32, Vec<&BlockSignature>> = HashMap::new();
    for signature in signatures {
        if signature.len as usize == block_size {
            by_weak.entry(signature.weak).or_default().push(signature);
        }
    }

    if by_weak.is_empty() {
        return literal_delta_from_reader(source_path, &mut reader, compression);
    }

    let mut ops = Vec::new();
    let mut data_segments = Vec::new();
    let mut literal = Vec::new();
    let mut encoded_bytes = 0_u64;
    let mut window = Vec::with_capacity(block_size);
    read_up_to(&mut reader, block_size, &mut window, source_path)?;

    if window.len() < block_size {
        literal.extend_from_slice(&window);
        flush_literal(
            source_path,
            &mut ops,
            &mut data_segments,
            &mut encoded_bytes,
            &mut literal,
            compression,
        )?;
        return Ok(PreparedDelta {
            ops,
            data_segments,
            encoded_bytes,
        });
    }

    loop {
        let weak = weak_checksum(&window);
        if let Some(signature) = matching_signature(&window, weak, &by_weak) {
            flush_literal(
                source_path,
                &mut ops,
                &mut data_segments,
                &mut encoded_bytes,
                &mut literal,
                compression,
            )?;
            ops.push(DeltaOp::Copy {
                offset: signature.offset,
                len: signature.len,
            });
            window.clear();
            read_up_to(&mut reader, block_size, &mut window, source_path)?;
            if window.len() < block_size {
                break;
            }
        } else {
            literal.push(window.remove(0));
            if literal.len() >= LITERAL_FLUSH_BYTES {
                flush_literal(
                    source_path,
                    &mut ops,
                    &mut data_segments,
                    &mut encoded_bytes,
                    &mut literal,
                    compression,
                )?;
            }
            let mut next = [0_u8; 1];
            let read = reader
                .read(&mut next)
                .map_err(|err| FrsError::io(format!("read {}", source_path.display()), err))?;
            if read == 0 {
                break;
            }
            window.push(next[0]);
        }
    }

    literal.extend_from_slice(&window);
    flush_literal(
        source_path,
        &mut ops,
        &mut data_segments,
        &mut encoded_bytes,
        &mut literal,
        compression,
    )?;

    Ok(PreparedDelta {
        ops,
        data_segments,
        encoded_bytes,
    })
}

pub fn apply_delta<R: Read, W: Write>(
    reader: &mut R,
    base_path: &Path,
    output: &mut W,
    ops: &[DeltaOp],
) -> Result<(u64, u64)> {
    let mut base = File::open(base_path)
        .map_err(|err| FrsError::io(format!("open delta base {}", base_path.display()), err))?;
    let mut decoded_total = 0_u64;
    let mut encoded_total = 0_u64;

    for op in ops {
        match op {
            DeltaOp::Copy { offset, len } => {
                base.seek(SeekFrom::Start(*offset)).map_err(|err| {
                    FrsError::io(format!("seek delta base {}", base_path.display()), err)
                })?;
                let copied = std::io::copy(&mut Read::by_ref(&mut base).take(*len), output)
                    .map_err(|err| FrsError::io("copy delta base block", err))?;
                if copied != *len {
                    return Err(FrsError::Protocol(format!(
                        "delta base ended after {copied} bytes, expected {len}"
                    )));
                }
                decoded_total += len;
            }
            DeltaOp::Data {
                len,
                encoded_len,
                encoding,
            } => {
                let mut encoded = vec![0_u8; *encoded_len as usize];
                reader
                    .read_exact(&mut encoded)
                    .map_err(|err| FrsError::io("read delta data segment", err))?;
                let decoded = crate::transfer::decode_payload(encoding, encoded, *len)?;
                output
                    .write_all(&decoded)
                    .map_err(|err| FrsError::io("write delta data segment", err))?;
                decoded_total += *len;
                encoded_total += *encoded_len;
            }
        }
    }

    Ok((decoded_total, encoded_total))
}

pub fn weak_checksum(bytes: &[u8]) -> u32 {
    let mut a = 0_u32;
    let mut b = 0_u32;
    let len = bytes.len() as u32;
    for (index, byte) in bytes.iter().enumerate() {
        a = a.wrapping_add(*byte as u32);
        b = b.wrapping_add((len - index as u32).wrapping_mul(*byte as u32));
    }
    (b << 16) | (a & 0xffff)
}

fn strong_checksum(bytes: &[u8]) -> String {
    blake3::hash(bytes).to_hex().to_string()
}

fn matching_signature<'a>(
    window: &[u8],
    weak: u32,
    by_weak: &'a HashMap<u32, Vec<&'a BlockSignature>>,
) -> Option<&'a BlockSignature> {
    by_weak.get(&weak).and_then(|candidates| {
        let strong = strong_checksum(window);
        candidates
            .iter()
            .copied()
            .find(|signature| signature.strong == strong)
    })
}

fn literal_delta_from_reader<R: Read>(
    source_path: &Path,
    reader: &mut R,
    compression: &CompressionMode,
) -> Result<PreparedDelta> {
    let mut ops = Vec::new();
    let mut data_segments = Vec::new();
    let mut encoded_bytes = 0_u64;
    let mut buffer = vec![0_u8; LITERAL_FLUSH_BYTES];

    loop {
        let read = reader
            .read(&mut buffer)
            .map_err(|err| FrsError::io(format!("read {}", source_path.display()), err))?;
        if read == 0 {
            break;
        }
        let mut literal = buffer[..read].to_vec();
        flush_literal(
            source_path,
            &mut ops,
            &mut data_segments,
            &mut encoded_bytes,
            &mut literal,
            compression,
        )?;
    }

    Ok(PreparedDelta {
        ops,
        data_segments,
        encoded_bytes,
    })
}

fn flush_literal(
    source_path: &Path,
    ops: &mut Vec<DeltaOp>,
    data_segments: &mut Vec<Vec<u8>>,
    encoded_bytes: &mut u64,
    literal: &mut Vec<u8>,
    compression: &CompressionMode,
) -> Result<()> {
    if literal.is_empty() {
        return Ok(());
    }
    let (encoding, encoded) = encode_payload(source_path, literal, compression)?;
    ops.push(DeltaOp::Data {
        len: literal.len() as u64,
        encoded_len: encoded.len() as u64,
        encoding,
    });
    *encoded_bytes += encoded.len() as u64;
    data_segments.push(encoded);
    literal.clear();
    Ok(())
}

fn checked_block_size(block_size: u64) -> Result<usize> {
    if block_size == 0 || block_size > 16 * 1024 * 1024 {
        return Err(FrsError::Protocol(format!(
            "invalid delta block size {block_size}"
        )));
    }
    Ok(block_size as usize)
}

fn read_up_to<R: Read>(
    reader: &mut R,
    len: usize,
    buffer: &mut Vec<u8>,
    path: &Path,
) -> Result<()> {
    while buffer.len() < len {
        let remaining = len - buffer.len();
        let mut chunk = vec![0_u8; remaining.min(64 * 1024)];
        let read = reader
            .read(&mut chunk)
            .map_err(|err| FrsError::io(format!("read {}", path.display()), err))?;
        if read == 0 {
            break;
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::build_delta;
    use crate::model::{BlockSignature, CompressionMode, DeltaOp};
    use std::fs;
    use tempfile::tempdir;

    #[test]
    fn streaming_delta_splits_large_literal_without_signatures() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("literal.bin");
        fs::write(&path, vec![7_u8; super::LITERAL_FLUSH_BYTES + 128]).unwrap();

        let delta =
            build_delta(&path, 1024, &[] as &[BlockSignature], &CompressionMode::Off).unwrap();

        assert!(delta.data_segments.len() >= 2);
        let literal_bytes: u64 = delta
            .ops
            .iter()
            .map(|op| match op {
                DeltaOp::Data { len, .. } => *len,
                DeltaOp::Copy { .. } => 0,
            })
            .sum();
        assert_eq!(literal_bytes, (super::LITERAL_FLUSH_BYTES + 128) as u64);
    }
}
