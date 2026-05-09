use std::io;

#[derive(Debug, thiserror::Error)]
pub enum FrsError {
    #[error("{context}: {source}")]
    Io {
        context: String,
        #[source]
        source: io::Error,
    },

    #[error("{context}: {source}")]
    Json {
        context: String,
        #[source]
        source: serde_json::Error,
    },

    #[error("{context}: {source}")]
    Sqlite {
        context: String,
        #[source]
        source: rusqlite::Error,
    },

    #[error("invalid remote destination '{0}', expected [user@]host:/path")]
    InvalidRemoteSpec(String),

    #[error("invalid relative path '{0}'")]
    InvalidRelativePath(String),

    #[error("invalid exclude pattern '{pattern}': {message}")]
    InvalidExcludePattern { pattern: String, message: String },

    #[error("protocol error: {0}")]
    Protocol(String),

    #[error("remote process failed: {0}")]
    RemoteProcess(String),
}

impl FrsError {
    pub fn io(context: impl Into<String>, source: io::Error) -> Self {
        Self::Io {
            context: context.into(),
            source,
        }
    }

    pub fn json(context: impl Into<String>, source: serde_json::Error) -> Self {
        Self::Json {
            context: context.into(),
            source,
        }
    }

    pub fn sqlite(context: impl Into<String>, source: rusqlite::Error) -> Self {
        Self::Sqlite {
            context: context.into(),
            source,
        }
    }
}

pub type Result<T> = std::result::Result<T, FrsError>;
