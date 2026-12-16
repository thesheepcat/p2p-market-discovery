//! Pluggable anti-spam / trust policy, called at the last validation step.
//!
//! v1 ships [`NoSpamGuard`]. A proof-of-work check, bonds or other schemes carried in the
//! `trust_proofs` field can be added later behind the same trait without touching networking
//! code.

use thiserror::Error;

use super::model::MakerOnline;

#[derive(Debug, Error)]
#[error("{0}")]
pub struct SpamError(pub String);

pub trait SpamGuard: Send + Sync {
    /// `body` is the exact signed body bytes of `online`.
    fn check(&self, online: &MakerOnline, body: &[u8]) -> Result<(), SpamError>;
}

/// Accepts everything.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoSpamGuard;

impl SpamGuard for NoSpamGuard {
    fn check(&self, _online: &MakerOnline, _body: &[u8]) -> Result<(), SpamError> {
        Ok(())
    }
}
