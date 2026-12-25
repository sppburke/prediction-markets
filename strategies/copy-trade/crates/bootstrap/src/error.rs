use thiserror::Error;

#[derive(Debug, Error)]
pub enum BootstrapError {
    #[error("temporary source failure ({source_name}): {message}")]
    TransientSource {
        source_name: &'static str,
        message: String,
    },
    #[error("polymarket fetch for {wallet}: {message}")]
    Polymarket { wallet: String, message: String },
    #[error("cache: {message}")]
    Cache { message: String },
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("json: {0}")]
    Json(#[from] serde_json::Error),
    #[error("sqlite: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("config: {0}")]
    Config(Box<figment::Error>),
    #[error("parse: {message}")]
    Parse { message: String },
    #[error("gamma: {message}")]
    Gamma { message: String },
    #[error("clob: {message}")]
    Clob { message: String },
    #[error(
        "resolution audit blocked: {blocked} market(s) whose available venue truth could not \
         be recorded, {clipped} market(s) clipped by the repair cap"
    )]
    ResolutionAuditIncomplete { blocked: usize, clipped: usize },
    #[error("leaderboard: {message}")]
    Leaderboard { message: String },
    #[error("datadash: {message}")]
    Datadash { message: String },
    #[error("purge: {message}")]
    Purge { message: String },
    /// Runtime configuration or invariant violation, such as an invalid cache
    /// tuning value. `Parse` covers input parsing and `Config` wraps figment
    /// loader errors.
    #[error("invalid: {message}")]
    Invalid { message: String },
    #[error("discovery spool refused: {message}")]
    DiscoverySpoolRefused { message: String },
    #[error("{message}")]
    DiscoveryRecorded { exit_code: i32, message: String },
    #[error("internal error")]
    Internal,
}

impl BootstrapError {
    pub const TEMPFAIL_EXIT_CODE: i32 = 75;
    pub const DISCOVERY_SPOOL_REFUSED_EXIT_CODE: i32 = 77;

    pub fn exit_code(&self) -> i32 {
        match self {
            Self::TransientSource { .. } => Self::TEMPFAIL_EXIT_CODE,
            Self::DiscoverySpoolRefused { .. } => Self::DISCOVERY_SPOOL_REFUSED_EXIT_CODE,
            Self::DiscoveryRecorded { exit_code, .. } => *exit_code,
            _ => 1,
        }
    }
}

impl From<figment::Error> for BootstrapError {
    fn from(e: figment::Error) -> Self {
        BootstrapError::Config(Box::new(e))
    }
}

#[cfg(test)]
mod tests {
    use super::BootstrapError;

    #[test]
    fn transient_source_uses_tempfail_exit_code() {
        let error = BootstrapError::TransientSource {
            source_name: "gamma-events",
            message: "body read failed".to_owned(),
        };
        assert_eq!(error.exit_code(), BootstrapError::TEMPFAIL_EXIT_CODE);
    }

    #[test]
    fn permanent_error_uses_fatal_exit_code() {
        let error = BootstrapError::Gamma {
            message: "invalid payload".to_owned(),
        };
        assert_eq!(error.exit_code(), 1);
    }
}
