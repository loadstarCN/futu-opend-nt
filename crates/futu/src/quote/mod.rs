pub mod subscribe;
pub mod snapshot;
pub mod history;

pub use subscribe::QuoteError;

// Verify the gateway security before projecting a single-security response
// onto the Nautilus instrument ID. The per-row ticker and K-line data lack IDs.
fn validate_security(
    requested: &crate::generated::qot_common::Security,
    returned: Option<&crate::generated::qot_common::Security>,
) -> Result<(), QuoteError> {
    match returned {
        Some(sec) if sec == requested => Ok(()),
        Some(_) => Err(QuoteError::Decode("response security mismatch".into())),
        None => Err(QuoteError::Decode("missing quote response payload".into())),
    }
}
