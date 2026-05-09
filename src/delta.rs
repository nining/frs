use std::collections::HashMap;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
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
    let mut source = Vec::new();
    File::open(source_path)
        .map_err(|err| FrsError::io(format!("open {}", source_path.display()), err))?
        .read_to_end(&mut source)
        .map_err(|err| FrsError::io(format!("read {}", source_path.display()), err))?;

    if source.len() < block_size || signatures.is_empty() {
        return literal_delta(source_path, &source, compression);
    }

    let mut by_weak: HashMap<u32, Vec<&BlockSignature>> = HashMap::new();
    for signature in signatures {
        if signature.len as usize == block_size {
            by_weak.entry(signature.weak).or_default().push(signature);
        }
    }

    if by_weak.is_empty() {
        return literal_delta(source_path, &source, compression);
    }

    let mut ops = Vec::new();
    let mut data_segments = Vec::new();
    let mut literal = Vec::new();
    let mut encoded_bytes = 0_u64;
    let mut offset = 0_usize;

    while offset + block_size <= source.len() {
        let window = &source[offset..offset + block_size];
        let weak = weak_checksum(window);
        if let Some(signature) = matching_signature(window, weak, &by_weak) {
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
            offset += signature.len as usize;
        } else {
            literal.push(source[offset]);
            offset += 1;
        }
    }

    literal.extend_from_slice(&source[offset..]);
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

fn literal_delta(
    source_path: &Path,
    source: &[u8],
    compression: &CompressionMode,
) -> Result<PreparedDelta> {
    let (encoding, encoded) = encode_payload(source_path, source, compression)?;
    Ok(PreparedDelta {
        ops: vec![DeltaOp::Data {
            len: source.len() as u64,
            encoded_len: encoded.len() as u64,
            encoding,
        }],
        encoded_bytes: encoded.len() as u64,
        data_segments: vec![encoded],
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
