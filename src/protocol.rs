use std::io::{BufRead, Write};

use serde::{Deserialize, Serialize};

use crate::error::{FrsError, Result};
use crate::model::{
    ApplyStats, BundleFile, DeltaOp, Manifest, ProtocolFeatures, SyncOptions, SyncPlan,
    TransferHeader,
};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Frame {
    Init {
        min_version: u32,
        version: u32,
        features: ProtocolFeatures,
        options: SyncOptions,
        manifest: Manifest,
    },
    Plan {
        version: u32,
        features: ProtocolFeatures,
        plan: SyncPlan,
    },
    File {
        header: TransferHeader,
    },
    Bundle {
        files: Vec<BundleFile>,
    },
    Delta {
        header: TransferHeader,
        base_path: String,
        ops: Vec<DeltaOp>,
    },
    End,
    Done {
        stats: ApplyStats,
    },
    Error {
        message: String,
    },
}

pub fn write_frame<W: Write>(writer: &mut W, frame: &Frame) -> Result<()> {
    serde_json::to_writer(&mut *writer, frame)
        .map_err(|err| FrsError::json("write protocol frame", err))?;
    writer
        .write_all(b"\n")
        .map_err(|err| FrsError::io("write protocol newline", err))?;
    writer
        .flush()
        .map_err(|err| FrsError::io("flush protocol frame", err))?;
    Ok(())
}

pub fn read_frame<R: BufRead>(reader: &mut R) -> Result<Frame> {
    let mut line = String::new();
    let bytes = reader
        .read_line(&mut line)
        .map_err(|err| FrsError::io("read protocol frame", err))?;
    if bytes == 0 {
        return Err(FrsError::Protocol(
            "unexpected EOF while reading protocol frame".to_string(),
        ));
    }

    serde_json::from_str(line.trim_end()).map_err(|err| FrsError::json("parse protocol frame", err))
}
