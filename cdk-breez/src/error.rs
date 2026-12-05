//! Errors raised by the Breez payment backend.

use breez_sdk_spark::SdkError;

/// Errors from the Breez backend. They reach the mint as
/// [`cdk_common::payment::Error::Backend`].
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The Breez SDK returned an error.
    #[error("Breez SDK error: {0}")]
    Sdk(#[from] SdkError),
    /// A payment hash was not 32 bytes of hex.
    #[error("Invalid payment hash")]
    InvalidPaymentHash,
    /// Breez returned a payment request that is not a valid BOLT11 invoice.
    #[error("Breez returned an invalid BOLT11 invoice")]
    InvalidInvoice,
    /// The mint asked about a payment by an identifier this backend never issues.
    #[error("Unsupported payment identifier")]
    UnsupportedPaymentIdentifier,
    /// An amount did not fit the target integer type.
    #[error("Amount out of range")]
    AmountOverflow,
}

impl From<Error> for cdk_common::payment::Error {
    fn from(e: Error) -> Self {
        Self::Backend(Box::new(e))
    }
}
