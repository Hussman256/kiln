//! A small Breez wallet for testing a cdk-breez mint on regtest.
//! It plays the part of a customer's Lightning wallet.
//!
//! Environment:
//!   TEST_WALLET_MNEMONIC   BIP39 words (use a different wallet from the mint's)
//!   TEST_WALLET_DIR        storage directory (default ./test-wallet-data)
//!
//! Commands:
//!   address               on-chain deposit address (fund it from the regtest faucet)
//!   balance [wait_secs]   balance; optionally keep polling until it is non-zero
//!   invoice <sats>        create a BOLT11 invoice
//!   pay <bolt11>          pay a BOLT11 invoice
//!   history               recent payments

use std::env;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use breez_sdk_spark::{
    BreezSdk, ConnectRequest, GetInfoRequest, ListPaymentsRequest, Network, PaymentRequest,
    PrepareSendPaymentRequest, ReceivePaymentMethod, ReceivePaymentRequest, Seed,
    SendPaymentOptions, SendPaymentRequest,
};

#[tokio::main]
async fn main() -> Result<()> {
    let _ = dotenvy::from_filename("test-wallet.env");
    let args: Vec<String> = env::args().skip(1).collect();
    let command = args.first().map(String::as_str).unwrap_or("help");
    if command == "help" {
        println!("commands: address | balance [wait_secs] | invoice <sats> | pay <bolt11> | history");
        return Ok(());
    }

    let sdk = connect().await?;
    let result = run(&sdk, command, &args[1..]).await;
    let _ = sdk.disconnect().await;
    result
}

async fn connect() -> Result<BreezSdk> {
    let mut config = breez_sdk_spark::default_config(Network::Regtest);
    config.real_time_sync_server_url = None;
    let sdk = breez_sdk_spark::connect(ConnectRequest {
        config,
        seed: Seed::Mnemonic {
            mnemonic: env::var("TEST_WALLET_MNEMONIC").context("TEST_WALLET_MNEMONIC is required")?,
            passphrase: None,
        },
        storage_dir: env::var("TEST_WALLET_DIR").unwrap_or_else(|_| "./test-wallet-data".into()),
    })
    .await?;
    Ok(sdk)
}

async fn balance(sdk: &BreezSdk) -> Result<u64> {
    Ok(sdk
        .get_info(GetInfoRequest {
            ensure_synced: Some(true),
        })
        .await?
        .balance_sats)
}

async fn run(sdk: &BreezSdk, command: &str, rest: &[String]) -> Result<()> {
    match command {
        "address" => {
            let response = sdk
                .receive_payment(ReceivePaymentRequest {
                    payment_method: ReceivePaymentMethod::BitcoinAddress { new_address: None },
                })
                .await?;
            println!("{}", response.payment_request);
        }
        "balance" => {
            let wait_secs: u64 = rest.first().map(|s| s.parse()).transpose()?.unwrap_or(0);
            let mut sats = balance(sdk).await?;
            let mut waited = 0;
            while sats == 0 && waited < wait_secs {
                tokio::time::sleep(Duration::from_secs(10)).await;
                waited += 10;
                sats = balance(sdk).await?;
                println!("waited {waited}s, balance {sats} sats");
            }
            println!("balance: {sats} sats");
        }
        "invoice" => {
            let sats: u64 = rest.first().context("usage: invoice <sats>")?.parse()?;
            let response = sdk
                .receive_payment(ReceivePaymentRequest {
                    payment_method: ReceivePaymentMethod::Bolt11Invoice {
                        description: "cdk-breez test".into(),
                        amount_sats: Some(sats),
                        expiry_secs: Some(3600),
                        payment_hash: None,
                        receiver_identity_public_key: None,
                        preimage: None,
                    },
                })
                .await?;
            println!("{}", response.payment_request);
        }
        "pay" => {
            let invoice = rest.first().context("usage: pay <bolt11>")?;
            // Sync first, so the wallet knows which of its coins are spendable.
            println!("balance before paying: {} sats", balance(sdk).await?);
            let prepared = sdk
                .prepare_send_payment(PrepareSendPaymentRequest {
                    payment_request: PaymentRequest::Input {
                        input: invoice.clone(),
                    },
                    amount: None,
                    token_identifier: None,
                    conversion_options: None,
                    fee_policy: None,
                })
                .await?;
            let sent = sdk
                .send_payment(SendPaymentRequest {
                    prepare_response: prepared,
                    options: Some(SendPaymentOptions::Bolt11Invoice {
                        prefer_spark: false,
                        completion_timeout_secs: Some(60),
                    }),
                    idempotency_key: None,
                })
                .await?;
            println!(
                "status: {:?}, amount: {} sats, fees: {} sats",
                sent.payment.status, sent.payment.amount, sent.payment.fees
            );
        }
        "history" => {
            balance(sdk).await?; // sync first, so recent payments are listed
            let payments = sdk
                .list_payments(ListPaymentsRequest {
                    type_filter: None,
                    status_filter: None,
                    asset_filter: None,
                    payment_details_filter: None,
                    from_timestamp: None,
                    to_timestamp: None,
                    offset: None,
                    limit: Some(10),
                    sort_ascending: Some(false),
                })
                .await?;
            for p in payments.payments {
                println!(
                    "{:?} {:?} {} sats (fees {}) {:?}",
                    p.payment_type, p.status, p.amount, p.fees, p.method
                );
            }
        }
        other => bail!("unknown command {other}; try help"),
    }
    Ok(())
}
