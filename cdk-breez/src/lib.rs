//! # cdk-breez
//!
//! A [CDK](https://github.com/cashubtc/cdk) mint payment backend that uses the
//! [Breez SDK (Spark)](https://sdk-doc-spark.breez.technology/) for Lightning.
//! A Cashu mint can then send and receive Lightning payments without running
//! a Lightning node, opening channels or managing liquidity.
//!
//! The backend implements [`MintPayment`]. The `cdk-breez-processor` binary
//! serves it over CDK's gRPC payment-processor protocol, so a stock
//! `cdk-mintd` can use it through its `[grpc_processor]` setting.
//!
//! ## Units
//! Breez works in whole sats, so the backend's native unit is `sat`. Amounts
//! the mint gives in `msat` are converted. Rounding always favours the mint:
//! fees are rounded up, and invoice amounts that are not whole sats are
//! refused rather than over- or under-paid.
//!
//! ## Never paying twice
//! Outgoing payments are guarded twice:
//! 1. Before sending, the backend asks the Spark operators for any earlier
//!    payment of the same invoice (by payment hash) and reports that one.
//! 2. When the melt quote id is a UUID, it is used as Breez's idempotency key,
//!    so a retried send returns the original payment instead of a new one.
//!
//! Payment status is reported conservatively, as the [`MintPayment`] contract
//! requires: `Failed` only when the payment can no longer settle.

mod error;

use std::cmp::max;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use breez_sdk_spark::{
    BreezSdk, ConnectRequest, EventListener, FetchHtlcPaymentsRequest, GetInfoRequest,
    GetPaymentRequest, HtlcPayment, Network, Payment, PaymentDetails, PaymentRequest,
    PaymentStatus, PaymentType, PrepareSendPaymentRequest, PrepareSendPaymentResponse,
    ReceivePaymentMethod, ReceivePaymentRequest, SdkError, SdkEvent, Seed, SendPaymentMethod,
    SendPaymentOptions, SendPaymentRequest, SparkHtlcStatus,
};
use cdk_common::common::FeeReserve;
use cdk_common::nuts::{CurrencyUnit, MeltOptions, MeltQuoteState};
use cdk_common::payment::{
    self, Bolt11Settings, CreateIncomingPaymentResponse, Event, IncomingPaymentOptions,
    MakePaymentResponse, MintPayment, OutgoingPaymentOptions, PaymentIdentifier,
    PaymentQuoteResponse, SettingsResponse, WaitPaymentResponse,
};
use cdk_common::util::hex;
use cdk_common::{Amount, Bolt11Invoice, QuoteId};
use futures::{Stream, StreamExt};
use tokio::sync::broadcast;
use tokio_stream::wrappers::BroadcastStream;
use tokio_util::sync::CancellationToken;

pub use error::Error;

/// Default lifetime of invoices the mint issues, when the mint gives none.
pub const DEFAULT_INVOICE_EXPIRY_SECS: u32 = 3600;
/// Default time `make_payment` waits for a Lightning payment to settle before
/// reporting it as pending. The mint then polls `check_outgoing_payment`.
pub const DEFAULT_PAYMENT_TIMEOUT_SECS: u32 = 60;

/// How to connect to the Breez SDK.
#[derive(Clone)]
pub struct BreezConfig {
    /// BIP39 mnemonic for the mint's Breez wallet. Keep it secret: it controls
    /// the mint's Lightning funds.
    pub mnemonic: String,
    /// Optional BIP39 passphrase.
    pub passphrase: Option<String>,
    /// Breez API key. Required on mainnet; request one free from Breez.
    pub api_key: Option<String>,
    /// Bitcoin network.
    pub network: Network,
    /// Directory for the Breez SDK's local database.
    pub storage_dir: String,
}

impl std::fmt::Debug for BreezConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BreezConfig")
            .field("mnemonic", &"[REDACTED]")
            .field(
                "passphrase",
                &self.passphrase.as_ref().map(|_| "[REDACTED]"),
            )
            .field("api_key", &self.api_key.as_ref().map(|_| "[REDACTED]"))
            .field("network", &self.network)
            .field("storage_dir", &self.storage_dir)
            .finish()
    }
}

/// CDK mint payment backend backed by the Breez SDK (Spark).
pub struct CdkBreez {
    sdk: Arc<BreezSdk>,
    fee_reserve: FeeReserve,
    invoice_expiry_secs: u32,
    payment_timeout_secs: u32,
    incoming_tx: broadcast::Sender<WaitPaymentResponse>,
    stream_active: Arc<AtomicBool>,
    stream_cancel: Mutex<CancellationToken>,
}

impl CdkBreez {
    /// Connect to Breez and build the backend.
    pub async fn connect(config: BreezConfig, fee_reserve: FeeReserve) -> Result<Self, Error> {
        let mut sdk_config = breez_sdk_spark::default_config(config.network);
        // Real-time sync keeps several devices on one wallet in step. A mint is
        // a single instance, and the service rejects requests without a key.
        if config.api_key.is_none() {
            sdk_config.real_time_sync_server_url = None;
        }
        sdk_config.api_key = config.api_key;

        let sdk = breez_sdk_spark::connect(ConnectRequest {
            config: sdk_config,
            seed: Seed::Mnemonic {
                mnemonic: config.mnemonic,
                passphrase: config.passphrase,
            },
            storage_dir: config.storage_dir,
        })
        .await?;

        Ok(Self::from_sdk(Arc::new(sdk), fee_reserve).await)
    }

    /// Build the backend on an already connected Breez SDK.
    pub async fn from_sdk(sdk: Arc<BreezSdk>, fee_reserve: FeeReserve) -> Self {
        // Large enough to absorb bursts. A lagging receiver only drops
        // notifications; the mint recovers those payments through
        // `check_incoming_payment_status`.
        let (incoming_tx, _) = broadcast::channel(1024);

        sdk.add_event_listener(Box::new(IncomingListener {
            tx: incoming_tx.clone(),
        }))
        .await;

        Self {
            sdk,
            fee_reserve,
            invoice_expiry_secs: DEFAULT_INVOICE_EXPIRY_SECS,
            payment_timeout_secs: DEFAULT_PAYMENT_TIMEOUT_SECS,
            incoming_tx,
            stream_active: Arc::new(AtomicBool::new(false)),
            stream_cancel: Mutex::new(CancellationToken::new()),
        }
    }

    /// Set the lifetime of invoices issued when the mint gives no expiry.
    pub fn with_invoice_expiry_secs(mut self, secs: u32) -> Self {
        self.invoice_expiry_secs = secs;
        self
    }

    /// Set how long `make_payment` waits for a payment to settle.
    pub fn with_payment_timeout_secs(mut self, secs: u32) -> Self {
        self.payment_timeout_secs = secs;
        self
    }

    /// The underlying Breez SDK, for operator tooling (balance, history).
    pub fn sdk(&self) -> &Arc<BreezSdk> {
        &self.sdk
    }

    /// Wallet balance in sats.
    pub async fn balance_sats(&self) -> Result<u64, Error> {
        let info = self
            .sdk
            .get_info(GetInfoRequest {
                ensure_synced: Some(false),
            })
            .await?;
        Ok(info.balance_sats)
    }

    /// Disconnect the Breez SDK. Call once when shutting down.
    pub async fn disconnect(&self) -> Result<(), Error> {
        self.sdk.disconnect().await?;
        Ok(())
    }

    async fn prepare_bolt11(
        &self,
        bolt11: &Bolt11Invoice,
        amount_sats: Option<u64>,
    ) -> Result<PrepareSendPaymentResponse, SdkError> {
        self.sdk
            .prepare_send_payment(PrepareSendPaymentRequest {
                payment_request: PaymentRequest::Input {
                    input: bolt11.to_string(),
                },
                amount: amount_sats.map(u128::from),
                token_identifier: None,
                conversion_options: None,
                fee_policy: None,
            })
            .await
    }

    /// The most settled outgoing payment for a payment hash, if any.
    ///
    /// Asks the Spark operators rather than only the local database, so it
    /// still works after the local database is lost.
    async fn find_outgoing(&self, payment_hash: &str) -> Result<Option<Outgoing>, Error> {
        let htlcs = self
            .sdk
            .fetch_htlc_payments(FetchHtlcPaymentsRequest {
                payment_hash: payment_hash.to_string(),
            })
            .await?;

        let mut best: Option<Outgoing> = None;
        for htlc in htlcs
            .payments
            .iter()
            .filter(|h| matches!(h.payment_type, PaymentType::Send))
        {
            let state = match self
                .sdk
                .get_payment(GetPaymentRequest {
                    payment_id: htlc.id.clone(),
                })
                .await
            {
                Ok(found) => Outgoing::from_payment(&found.payment)?,
                // Not in the local database: fall back to the operators' view.
                Err(_) => Outgoing::from_htlc(htlc),
            };
            best = Some(match best {
                Some(current) if current.rank() >= state.rank() => current,
                _ => state,
            });
        }
        Ok(best)
    }
}

#[async_trait]
impl MintPayment for CdkBreez {
    type Err = payment::Error;

    async fn start(&self) -> Result<(), Self::Err> {
        let balance = self.balance_sats().await?;
        tracing::info!(balance_sats = balance, "Breez payment backend started");
        Ok(())
    }

    async fn stop(&self) -> Result<(), Self::Err> {
        self.cancel_payment_event_stream();
        Ok(())
    }

    async fn get_settings(&self) -> Result<SettingsResponse, Self::Err> {
        Ok(SettingsResponse {
            unit: CurrencyUnit::Sat.to_string(),
            bolt11: Some(Bolt11Settings {
                mpp: false,
                amountless: true,
                invoice_description: true,
            }),
            bolt12: None,
            onchain: None,
            custom: Default::default(),
        })
    }

    async fn create_incoming_payment_request(
        &self,
        options: IncomingPaymentOptions,
    ) -> Result<CreateIncomingPaymentResponse, Self::Err> {
        let IncomingPaymentOptions::Bolt11(options) = options else {
            return Err(payment::Error::UnsupportedPaymentOption);
        };

        let amount_sats = to_sats_exact(&options.amount)?;
        if amount_sats == 0 {
            return Err(payment::Error::AmountMismatch);
        }

        let now = unix_time();
        let expiry_secs = match options.unix_expiry {
            Some(at) => at
                .checked_sub(now)
                .filter(|secs| *secs > 0)
                .ok_or(payment::Error::InvalidExpiry)?,
            None => u64::from(self.invoice_expiry_secs),
        };
        let expiry_secs = u32::try_from(expiry_secs).map_err(|_| payment::Error::InvalidExpiry)?;

        let response = self
            .sdk
            .receive_payment(ReceivePaymentRequest {
                payment_method: ReceivePaymentMethod::Bolt11Invoice {
                    description: options.description.unwrap_or_default(),
                    amount_sats: Some(amount_sats),
                    expiry_secs: Some(expiry_secs),
                    payment_hash: None,
                    receiver_identity_public_key: None,
                    preimage: None,
                },
            })
            .await
            .map_err(Error::from)?;

        let invoice: Bolt11Invoice = response
            .payment_request
            .parse()
            .map_err(|_| Error::InvalidInvoice)?;
        let payment_hash = parse_hash(&invoice.payment_hash().to_string())?;

        Ok(CreateIncomingPaymentResponse {
            request_lookup_id: PaymentIdentifier::PaymentHash(payment_hash),
            request: response.payment_request,
            expiry: Some(now + u64::from(expiry_secs)),
            extra_json: None,
        })
    }

    async fn get_payment_quote(
        &self,
        unit: &CurrencyUnit,
        options: OutgoingPaymentOptions,
    ) -> Result<PaymentQuoteResponse, Self::Err> {
        let OutgoingPaymentOptions::Bolt11(options) = options else {
            return Err(payment::Error::UnsupportedPaymentOption);
        };
        let bolt11 = options.bolt11;

        let amount_msat = requested_amount_msat(&bolt11, options.melt_options)?;
        let amount_sats = amount_msat.div_ceil(1000);
        let payment_hash = parse_hash(&bolt11.payment_hash().to_string())?;

        // Quote the larger of the configured reserve and Breez's own estimate,
        // so the reserve still covers the payment if routing gets dearer.
        let reserve = fee_reserve_for(&self.fee_reserve, amount_sats);
        let amountless_sats = bolt11
            .amount_milli_satoshis()
            .is_none()
            .then_some(amount_sats);
        let estimate = match self.prepare_bolt11(&bolt11, amountless_sats).await {
            Ok(prepared) => lightning_fee_sats(&prepared).unwrap_or(0),
            Err(err) => {
                tracing::warn!("Breez fee estimate failed, using the fee reserve: {err}");
                0
            }
        };
        let fee_sats = max(reserve, estimate);

        Ok(PaymentQuoteResponse {
            request_lookup_id: Some(PaymentIdentifier::PaymentHash(payment_hash)),
            amount: sats_in_unit(amount_sats, unit)?,
            fee: sats_in_unit(fee_sats, unit)?,
            state: MeltQuoteState::Unpaid,
            extra_json: None,
            estimated_blocks: None,
            fee_options: None,
        })
    }

    async fn make_payment(
        &self,
        unit: &CurrencyUnit,
        options: OutgoingPaymentOptions,
    ) -> Result<MakePaymentResponse, Self::Err> {
        let OutgoingPaymentOptions::Bolt11(options) = options else {
            return Err(payment::Error::UnsupportedPaymentOption);
        };
        let bolt11 = options.bolt11;
        let payment_hash = bolt11.payment_hash().to_string();
        let lookup_id = PaymentIdentifier::PaymentHash(parse_hash(&payment_hash)?);

        // Breez's idempotency key must be a UUID; Nutshell-style base64 quote
        // ids fall back to the payment-hash check below alone.
        let idempotency_key = match &options.quote_id {
            QuoteId::UUID(uuid) => Some(uuid.to_string()),
            QuoteId::BASE64(_) => None,
        };

        // 1. If this invoice was already paid or is in flight, report that.
        match self.find_outgoing(&payment_hash).await {
            Ok(Some(existing)) if !matches!(existing, Outgoing::Failed) => {
                tracing::info!(%payment_hash, "Invoice already has an outgoing payment");
                return existing.into_response(lookup_id, unit);
            }
            Ok(_) => {}
            Err(err) if idempotency_key.is_some() => {
                // Safe to continue: the idempotency key stops a second payment.
                tracing::warn!(%payment_hash, "Could not check for earlier payments: {err}");
            }
            Err(err) => return Err(err.into()),
        }

        // 2. Prepare and enforce the fee limit. Nothing has been sent yet, so
        //    any failure here is final.
        let amount_msat = match requested_amount_msat(&bolt11, options.melt_options) {
            Ok(msat) => msat,
            Err(err) => {
                tracing::warn!(%payment_hash, "Refusing payment: {err}");
                return failed_response(lookup_id, unit);
            }
        };
        let amountless_sats = match bolt11.amount_milli_satoshis() {
            Some(_) => None,
            None if amount_msat.is_multiple_of(1000) => Some(amount_msat / 1000),
            None => {
                tracing::warn!(%payment_hash, "Refusing amountless payment that is not whole sats");
                return failed_response(lookup_id, unit);
            }
        };
        let prepared = match self.prepare_bolt11(&bolt11, amountless_sats).await {
            Ok(prepared) => prepared,
            Err(err) => {
                tracing::warn!(%payment_hash, "Breez could not prepare payment: {err}");
                return failed_response(lookup_id, unit);
            }
        };
        if let (Some(max_fee), Some(fee)) = (&options.max_fee_amount, lightning_fee_sats(&prepared))
        {
            let max_fee_sats = to_sats_floor(max_fee)?;
            if fee > max_fee_sats {
                tracing::warn!(
                    %payment_hash,
                    fee_sats = fee,
                    max_fee_sats,
                    "Refusing payment: fee above the quoted reserve"
                );
                return failed_response(lookup_id, unit);
            }
        }

        // 3. Send. From here on, any uncertainty must not be reported as Failed.
        let result = self
            .sdk
            .send_payment(SendPaymentRequest {
                prepare_response: prepared,
                options: Some(SendPaymentOptions::Bolt11Invoice {
                    prefer_spark: false,
                    completion_timeout_secs: Some(self.payment_timeout_secs),
                }),
                idempotency_key,
            })
            .await;

        match result {
            Ok(response) => {
                Outgoing::from_payment(&response.payment)?.into_response(lookup_id, unit)
            }
            // Rejected before anything left the wallet.
            Err(
                err @ (SdkError::InsufficientFunds { .. }
                | SdkError::InvalidInput(_)
                | SdkError::InvalidUuid(_)),
            ) => {
                tracing::warn!(%payment_hash, "Breez rejected payment: {err}");
                failed_response(lookup_id, unit)
            }
            Err(err) => {
                tracing::warn!(%payment_hash, "Payment outcome unknown, mint will re-check: {err}");
                Err(Error::from(err).into())
            }
        }
    }

    async fn wait_payment_event(
        &self,
    ) -> Result<Pin<Box<dyn Stream<Item = Event> + Send>>, Self::Err> {
        let cancel = {
            let mut token = self
                .stream_cancel
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if token.is_cancelled() {
                *token = CancellationToken::new();
            }
            token.clone()
        };
        self.stream_active.store(true, Ordering::SeqCst);
        let active = self.stream_active.clone();

        let stream = BroadcastStream::new(self.incoming_tx.subscribe())
            .filter_map(|item| async move {
                match item {
                    Ok(payment) => Some(Event::PaymentReceived(payment)),
                    Err(err) => {
                        tracing::warn!("Incoming payment stream lagged: {err}");
                        None
                    }
                }
            })
            .take_until(async move {
                cancel.cancelled().await;
                active.store(false, Ordering::SeqCst);
            });

        Ok(Box::pin(stream))
    }

    fn is_payment_event_stream_active(&self) -> bool {
        self.stream_active.load(Ordering::SeqCst)
    }

    fn cancel_payment_event_stream(&self) {
        self.stream_cancel
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .cancel();
    }

    async fn check_incoming_payment_status(
        &self,
        payment_identifier: &PaymentIdentifier,
    ) -> Result<Vec<WaitPaymentResponse>, Self::Err> {
        let PaymentIdentifier::PaymentHash(hash) = payment_identifier else {
            return Err(Error::UnsupportedPaymentIdentifier.into());
        };

        let htlcs = self
            .sdk
            .fetch_htlc_payments(FetchHtlcPaymentsRequest {
                payment_hash: hex::encode(hash),
            })
            .await
            .map_err(Error::from)?;

        // Credit only payments the local wallet has completed, never an HTLC
        // that is merely in flight.
        let mut received = Vec::new();
        for htlc in htlcs
            .payments
            .iter()
            .filter(|h| matches!(h.payment_type, PaymentType::Receive))
        {
            match self
                .sdk
                .get_payment(GetPaymentRequest {
                    payment_id: htlc.id.clone(),
                })
                .await
            {
                Ok(found) => received.extend(incoming_response(&found.payment)),
                Err(err) => {
                    tracing::debug!(id = %htlc.id, "Received payment not synced yet: {err}")
                }
            }
        }
        Ok(received)
    }

    async fn check_outgoing_payment(
        &self,
        payment_identifier: &PaymentIdentifier,
    ) -> Result<MakePaymentResponse, Self::Err> {
        let PaymentIdentifier::PaymentHash(hash) = payment_identifier else {
            return unknown_response(payment_identifier.clone());
        };
        match self.find_outgoing(&hex::encode(hash)).await? {
            Some(state) => state.into_response(payment_identifier.clone(), &CurrencyUnit::Sat),
            None => unknown_response(payment_identifier.clone()),
        }
    }
}

impl Drop for CdkBreez {
    fn drop(&mut self) {
        self.cancel_payment_event_stream();
    }
}

/// Forwards completed incoming Lightning payments to the mint's event stream.
struct IncomingListener {
    tx: broadcast::Sender<WaitPaymentResponse>,
}

#[async_trait]
impl EventListener for IncomingListener {
    async fn on_event(&self, event: SdkEvent) {
        if let SdkEvent::PaymentSucceeded { payment } = event {
            if let Some(response) = incoming_response(&payment) {
                tracing::info!(
                    payment_hash = %response.payment_id,
                    amount = %response.payment_amount,
                    "Lightning payment received"
                );
                // An error only means no stream is open right now.
                let _ = self.tx.send(response);
            }
        }
    }
}

/// The mint's view of a completed incoming Lightning payment.
fn incoming_response(payment: &Payment) -> Option<WaitPaymentResponse> {
    if !matches!(payment.payment_type, PaymentType::Receive)
        || !matches!(payment.status, PaymentStatus::Completed)
    {
        return None;
    }
    let Some(PaymentDetails::Lightning { htlc_details, .. }) = &payment.details else {
        return None;
    };
    let hash = parse_hash(&htlc_details.payment_hash).ok()?;
    let amount_sats = u64::try_from(payment.amount).ok()?;

    Some(WaitPaymentResponse {
        payment_identifier: PaymentIdentifier::PaymentHash(hash),
        payment_amount: Amount::new(amount_sats, CurrencyUnit::Sat),
        payment_id: htlc_details.payment_hash.clone(),
    })
}

/// State of an outgoing payment, as the mint should see it.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Outgoing {
    Paid {
        total_spent_sats: u64,
        preimage: Option<String>,
    },
    Pending,
    Failed,
}

impl Outgoing {
    fn from_payment(payment: &Payment) -> Result<Self, Error> {
        let htlc = match &payment.details {
            Some(PaymentDetails::Lightning { htlc_details, .. }) => Some(htlc_details),
            _ => None,
        };
        Ok(match payment.status {
            PaymentStatus::Completed => Outgoing::Paid {
                total_spent_sats: u64::try_from(payment.amount + payment.fees)
                    .map_err(|_| Error::AmountOverflow)?,
                preimage: htlc.and_then(|h| h.preimage.clone()),
            },
            PaymentStatus::Pending => Outgoing::Pending,
            // A Lightning HTLC can still settle until it has been returned.
            PaymentStatus::Failed => match htlc.map(|h| &h.status) {
                None | Some(SparkHtlcStatus::Returned) => Outgoing::Failed,
                Some(_) => Outgoing::Pending,
            },
        })
    }

    fn from_htlc(htlc: &HtlcPayment) -> Self {
        match htlc.htlc_details.status {
            SparkHtlcStatus::PreimageShared => Outgoing::Paid {
                // For a Lightning send this amount includes the fee.
                total_spent_sats: htlc.amount_sats,
                preimage: htlc.htlc_details.preimage.clone(),
            },
            SparkHtlcStatus::WaitingForPreimage => Outgoing::Pending,
            SparkHtlcStatus::Returned => Outgoing::Failed,
        }
    }

    fn rank(&self) -> u8 {
        match self {
            Outgoing::Paid { .. } => 2,
            Outgoing::Pending => 1,
            Outgoing::Failed => 0,
        }
    }

    fn into_response(
        self,
        lookup_id: PaymentIdentifier,
        unit: &CurrencyUnit,
    ) -> Result<MakePaymentResponse, payment::Error> {
        let (status, total_spent_sats, preimage) = match self {
            Outgoing::Paid {
                total_spent_sats,
                preimage,
            } => (MeltQuoteState::Paid, total_spent_sats, preimage),
            Outgoing::Pending => (MeltQuoteState::Pending, 0, None),
            Outgoing::Failed => (MeltQuoteState::Failed, 0, None),
        };
        Ok(MakePaymentResponse {
            payment_lookup_id: lookup_id,
            payment_proof: preimage,
            status,
            total_spent: sats_in_unit(total_spent_sats, unit)?,
        })
    }
}

fn failed_response(
    lookup_id: PaymentIdentifier,
    unit: &CurrencyUnit,
) -> Result<MakePaymentResponse, payment::Error> {
    Outgoing::Failed.into_response(lookup_id, unit)
}

fn unknown_response(lookup_id: PaymentIdentifier) -> Result<MakePaymentResponse, payment::Error> {
    Ok(MakePaymentResponse {
        payment_lookup_id: lookup_id,
        payment_proof: None,
        status: MeltQuoteState::Unknown,
        total_spent: Amount::new(0, CurrencyUnit::Sat),
    })
}

/// Breez's Lightning fee estimate for a prepared payment.
fn lightning_fee_sats(prepared: &PrepareSendPaymentResponse) -> Option<u64> {
    match &prepared.payment_method {
        SendPaymentMethod::Bolt11Invoice {
            lightning_fee_sats, ..
        } => Some(*lightning_fee_sats),
        _ => None,
    }
}

/// The fee reserve for an amount: `percent_fee_reserve` of it rounded up to a
/// whole sat, or `min_fee_reserve` if that is larger. Rounding up means the
/// reserve always covers the full proportional fee (1% of 1,550 is 16, not 15).
fn fee_reserve_for(reserve: &FeeReserve, amount_sats: u64) -> u64 {
    let parts_per_million = (f64::from(reserve.percent_fee_reserve) * 1_000_000.0)
        .round()
        .max(0.0) as u64;
    let relative = (u128::from(amount_sats) * u128::from(parts_per_million)).div_ceil(1_000_000);
    let relative = u64::try_from(relative).unwrap_or(u64::MAX);
    max(relative, u64::from(reserve.min_fee_reserve))
}

/// The amount to pay for an invoice, in msat.
fn requested_amount_msat(
    bolt11: &Bolt11Invoice,
    melt_options: Option<MeltOptions>,
) -> Result<u64, payment::Error> {
    match melt_options {
        Some(MeltOptions::Amountless { amountless }) => {
            let requested = u64::from(amountless.amount_msat);
            match bolt11.amount_milli_satoshis() {
                Some(invoice_amount) if invoice_amount != requested => {
                    Err(payment::Error::AmountMismatch)
                }
                _ => Ok(requested),
            }
        }
        Some(MeltOptions::Mpp { .. }) => Err(payment::Error::UnsupportedPaymentOption),
        None => bolt11
            .amount_milli_satoshis()
            .ok_or(payment::Error::AmountMismatch),
    }
}

/// Whole sats in `amount`, refusing amounts that are not whole sats.
fn to_sats_exact(amount: &Amount<CurrencyUnit>) -> Result<u64, payment::Error> {
    match amount.unit() {
        CurrencyUnit::Sat => Ok(amount.value()),
        CurrencyUnit::Msat if amount.value().is_multiple_of(1000) => Ok(amount.value() / 1000),
        CurrencyUnit::Msat => Err(payment::Error::AmountMismatch),
        _ => Err(payment::Error::UnsupportedUnit),
    }
}

/// Whole sats in `amount`, rounded down. Used for limits.
fn to_sats_floor(amount: &Amount<CurrencyUnit>) -> Result<u64, payment::Error> {
    match amount.unit() {
        CurrencyUnit::Sat => Ok(amount.value()),
        CurrencyUnit::Msat => Ok(amount.value() / 1000),
        _ => Err(payment::Error::UnsupportedUnit),
    }
}

fn sats_in_unit(sats: u64, unit: &CurrencyUnit) -> Result<Amount<CurrencyUnit>, payment::Error> {
    Ok(Amount::new(sats, CurrencyUnit::Sat).convert_to(unit)?)
}

fn parse_hash(hex_str: &str) -> Result<[u8; 32], Error> {
    hex::decode(hex_str)
        .ok()
        .and_then(|bytes| bytes.try_into().ok())
        .ok_or(Error::InvalidPaymentHash)
}

fn unix_time() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_sats_refuses_fractions() {
        assert_eq!(
            to_sats_exact(&Amount::new(21, CurrencyUnit::Sat)).unwrap(),
            21
        );
        assert_eq!(
            to_sats_exact(&Amount::new(21_000, CurrencyUnit::Msat)).unwrap(),
            21
        );
        assert!(to_sats_exact(&Amount::new(21_500, CurrencyUnit::Msat)).is_err());
        assert!(to_sats_exact(&Amount::new(1, CurrencyUnit::Usd)).is_err());
    }

    #[test]
    fn fee_reserve_rounds_up_and_respects_minimum() {
        let reserve = FeeReserve {
            min_fee_reserve: 2.into(),
            percent_fee_reserve: 0.01,
        };
        assert_eq!(fee_reserve_for(&reserve, 1_550), 16);
        assert_eq!(fee_reserve_for(&reserve, 100), 2);
        assert_eq!(fee_reserve_for(&reserve, 0), 2);
        assert_eq!(fee_reserve_for(&reserve, 1_000_000), 10_000);
    }

    #[test]
    fn fee_limits_round_down() {
        assert_eq!(
            to_sats_floor(&Amount::new(2_999, CurrencyUnit::Msat)).unwrap(),
            2
        );
        assert_eq!(
            to_sats_floor(&Amount::new(3, CurrencyUnit::Sat)).unwrap(),
            3
        );
    }

    #[test]
    fn amounts_convert_to_requested_unit() {
        assert_eq!(sats_in_unit(5, &CurrencyUnit::Msat).unwrap().value(), 5_000);
        assert_eq!(sats_in_unit(5, &CurrencyUnit::Sat).unwrap().value(), 5);
    }

    #[test]
    fn payment_hash_must_be_32_bytes() {
        assert!(parse_hash(&"ab".repeat(32)).is_ok());
        assert!(parse_hash("abcd").is_err());
        assert!(parse_hash("not hex").is_err());
    }

    #[test]
    fn settled_state_wins() {
        let paid = Outgoing::Paid {
            total_spent_sats: 10,
            preimage: None,
        };
        assert!(paid.rank() > Outgoing::Pending.rank());
        assert!(Outgoing::Pending.rank() > Outgoing::Failed.rank());
    }

    #[test]
    fn responses_carry_status_and_spend() {
        let id = PaymentIdentifier::PaymentHash([7; 32]);
        let paid = Outgoing::Paid {
            total_spent_sats: 12,
            preimage: Some("00".repeat(32)),
        }
        .into_response(id.clone(), &CurrencyUnit::Msat)
        .unwrap();
        assert_eq!(paid.status, MeltQuoteState::Paid);
        assert_eq!(paid.total_spent.value(), 12_000);

        let pending = Outgoing::Pending
            .into_response(id.clone(), &CurrencyUnit::Sat)
            .unwrap();
        assert_eq!(pending.status, MeltQuoteState::Pending);
        assert_eq!(pending.total_spent.value(), 0);

        assert_eq!(
            unknown_response(id).unwrap().status,
            MeltQuoteState::Unknown
        );
    }
}
