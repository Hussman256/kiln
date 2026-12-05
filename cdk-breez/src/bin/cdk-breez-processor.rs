//! Serves the Breez backend over CDK's gRPC payment-processor protocol.
//!
//! Point `cdk-mintd` at it with its `[grpc_processor]` setting.
//! All configuration comes from environment variables; see `.env.example`.

use std::env;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use breez_sdk_spark::Network;
use cdk_breez::{BreezConfig, CdkBreez, DEFAULT_INVOICE_EXPIRY_SECS, DEFAULT_PAYMENT_TIMEOUT_SECS};
use cdk_common::common::FeeReserve;
use cdk_common::payment::MintPayment;
use cdk_payment_processor::PaymentProcessorServer;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<()> {
    if env::args().any(|a| a == "--generate-mnemonic") {
        // Printed only to the operator's terminal. Write it down offline.
        println!("{}", bip39::Mnemonic::generate(12)?);
        return Ok(());
    }

    // Read a local .env if present; real environment variables take precedence.
    let _ = dotenvy::dotenv();

    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| {
            EnvFilter::new("info,breez_sdk_spark=warn,spark_wallet=warn,spark=warn,h2=warn")
        }))
        .init();

    let network = match env_or("CDK_BREEZ_NETWORK", "regtest")
        .to_lowercase()
        .as_str()
    {
        "mainnet" | "bitcoin" => Network::Mainnet,
        "regtest" => Network::Regtest,
        other => bail!("CDK_BREEZ_NETWORK must be mainnet or regtest, got {other}"),
    };
    let api_key = env::var("CDK_BREEZ_API_KEY").ok().filter(|k| !k.is_empty());
    if matches!(network, Network::Mainnet) && api_key.is_none() {
        bail!("CDK_BREEZ_API_KEY is required on mainnet (request one free from Breez)");
    }

    let config = BreezConfig {
        mnemonic: env::var("CDK_BREEZ_MNEMONIC")
            .context("CDK_BREEZ_MNEMONIC is required: the BIP39 words for the mint's wallet")?,
        passphrase: env::var("CDK_BREEZ_PASSPHRASE")
            .ok()
            .filter(|p| !p.is_empty()),
        api_key,
        network,
        storage_dir: env_or("CDK_BREEZ_STORAGE_DIR", "./breez-data"),
    };
    let fee_reserve = FeeReserve {
        min_fee_reserve: parse_env::<u64>("CDK_BREEZ_MIN_FEE_SATS", 2)?.into(),
        percent_fee_reserve: parse_env::<f32>("CDK_BREEZ_FEE_PERCENT", 0.01)?,
    };
    let host = env_or("CDK_BREEZ_LISTEN_HOST", "127.0.0.1");
    let port = parse_env::<u16>("CDK_BREEZ_LISTEN_PORT", 50051)?;
    let tls_dir = env::var("CDK_BREEZ_TLS_DIR").ok().map(PathBuf::from);

    tracing::info!(?network, storage_dir = %config.storage_dir, "Connecting to Breez");
    let backend = CdkBreez::connect(config, fee_reserve)
        .await
        .context("Failed to connect to Breez")?
        .with_invoice_expiry_secs(parse_env(
            "CDK_BREEZ_INVOICE_EXPIRY_SECS",
            DEFAULT_INVOICE_EXPIRY_SECS,
        )?)
        .with_payment_timeout_secs(parse_env(
            "CDK_BREEZ_PAYMENT_TIMEOUT_SECS",
            DEFAULT_PAYMENT_TIMEOUT_SECS,
        )?);
    let backend = Arc::new(backend);
    backend.start().await?;

    if tls_dir.is_none() && host != "127.0.0.1" && host != "localhost" && host != "::1" {
        tracing::warn!(
            "Listening on {host} without TLS. Anyone who can reach this port can spend the \
             mint's funds. Set CDK_BREEZ_TLS_DIR or listen on 127.0.0.1."
        );
    }

    let mut server = PaymentProcessorServer::new(backend.clone(), &host, port)?;
    server.start(tls_dir).await?;
    tracing::info!("cdk-breez payment processor listening on {host}:{port}");

    tokio::signal::ctrl_c().await?;
    tracing::info!("Shutting down");
    server.stop().await?;
    backend.stop().await?;
    backend.disconnect().await?;
    Ok(())
}

fn env_or(key: &str, default: &str) -> String {
    env::var(key)
        .ok()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| default.to_string())
}

fn parse_env<T>(key: &str, default: T) -> Result<T>
where
    T: FromStr,
    T::Err: std::fmt::Display,
{
    match env::var(key) {
        Ok(value) if !value.is_empty() => value
            .parse()
            .map_err(|e| anyhow::anyhow!("{key} is invalid ({value}): {e}")),
        _ => Ok(default),
    }
}
