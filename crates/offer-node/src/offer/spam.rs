//! Pluggable anti-spam policy, called at validation step 9.
//!
//! v1 ships [`NoSpamGuard`]. A proof-of-work guard (Equi-X over the `pow` field), maker reputation
//! or deposits can be added later behind the same trait without touching networking code.

use thiserror::Error;

use super::model::MakerBook;

#[derive(Debug, Error)]
#[error("{0}")]
pub struct SpamError(pub String);

pub trait SpamGuard: Send + Sync {
    /// `body` is the exact signed body bytes of `book`.
    fn check(&self, book: &MakerBook, body: &[u8]) -> Result<(), SpamError>;
}

/// Accepts everything.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoSpamGuard;

impl SpamGuard for NoSpamGuard {
    fn check(&self, _book: &MakerBook, _body: &[u8]) -> Result<(), SpamError> {
        Ok(())
    }
}
