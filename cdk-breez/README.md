# cdk-breez

**Run a Cashu mint without running a Lightning node.**

`cdk-breez` is a payment backend for [CDK](https://github.com/cashubtc/cdk) mints that uses the
[Breez SDK (Spark)](https://sdk-doc-spark.breez.technology/) for Lightning. There are no channels,
no liquidity to manage and no node to keep online. The Breez wallet that holds the mint's reserves
is self-custodial, controlled by the operator's own 12 words.

![cdk-breez architecture](docs/architecture.png)

The backend implements CDK's `MintPayment` trait. The `cdk-breez-processor` binary serves it over
CDK's gRPC payment-processor protocol, so a **stock `cdk-mintd`** uses it through
`backend = "grpcprocessor"`.

## Status

**Early code. Do not use with real funds yet.** Built against CDK `v0.18.4` and Breez SDK `0.29.0`.

Verified on regtest with a stock `cdk-mintd` and the `cdk-cli` wallet: a full deposit and
withdrawal. The wallet minted 2,000 sats of ecash by paying a Breez invoice, melted 500 sats to pay
an external Lightning invoice, got the unused fee reserve back, and a second payment of the same
invoice was refused. Balances matched to the sat on both sides.

| Feature | Status |
|---|---|
| Mint: issue BOLT11 invoice, credit ecash when paid | Tested on regtest |
| Melt: pay BOLT11 invoices | Tested on regtest |
| Fee quotes (configured reserve or Breez estimate, whichever is larger) | Tested on regtest, unit tested |
| Refusing a second payment of the same invoice | Tested on regtest |
| Melt: amountless invoices | Implemented, not yet tested |
| Recovery after restart (status from the Spark operators) | Implemented, not yet tested |
| Mainnet | Not yet tested |
| BOLT12, on-chain (NUT-30), MPP | Not yet |

To try it yourself on regtest, `examples/test_wallet.rs` is a small Breez wallet that plays the
customer: fund it from the [Lightspark regtest faucet](https://app.lightspark.com/regtest-faucet),
then use it to pay mint invoices and to receive melts.

## Run it

Prerequisites: a recent stable Rust toolchain, and a Breez API key for mainnet
([request one free](https://breez.technology/request-api-key/)).

```sh
git clone https://github.com/Hussman256/mintkit && cd mintkit/cdk-breez

# 1. Configure
cp .env.example .env        # then set CDK_BREEZ_MNEMONIC, and CDK_BREEZ_API_KEY for mainnet

# 2. Start the payment processor
cargo run --release --bin cdk-breez-processor

# 3. In another terminal, install and configure a stock CDK mint (once)
cargo install --git https://github.com/cashubtc/cdk --tag v0.18.4 cdk-mintd \
  --no-default-features --features grpc-processor,sqlite
export CDK_MINTD_MNEMONIC="<different 12 words>"   # cdk-breez-processor --generate-mnemonic
cdk-mintd -w ./mint config init --new-mint --file mintd.example.toml

# 4. Start the mint
cdk-mintd -w ./mint --enable-logging
```

Generate a new mnemonic with `cdk-breez-processor --generate-mnemonic`. On Linux, building needs
`protobuf-compiler` and `libprotobuf-dev`.

Then add `http://127.0.0.1:8085` as a mint in any Cashu wallet, mint some ecash and melt it back.

## Configuration

All settings are environment variables; see [`.env.example`](.env.example).

| Variable | Default | Meaning |
|---|---|---|
| `CDK_BREEZ_MNEMONIC` | required | BIP39 words for the mint's Breez wallet |
| `CDK_BREEZ_API_KEY` | required on mainnet | Breez API key |
| `CDK_BREEZ_NETWORK` | `regtest` | `mainnet` or `regtest` |
| `CDK_BREEZ_STORAGE_DIR` | `./breez-data` | Breez SDK local database |
| `CDK_BREEZ_LISTEN_HOST` / `_PORT` | `127.0.0.1` / `50051` | gRPC address for cdk-mintd |
| `CDK_BREEZ_TLS_DIR` | none | `server.pem`, `server.key`, `ca.pem` for mTLS |
| `CDK_BREEZ_MIN_FEE_SATS` | `2` | Minimum melt fee reserve |
| `CDK_BREEZ_FEE_PERCENT` | `0.01` | Proportional melt fee reserve (0.01 = 1%) |
| `CDK_BREEZ_INVOICE_EXPIRY_SECS` | `3600` | Invoice lifetime when the mint gives none |
| `CDK_BREEZ_PAYMENT_TIMEOUT_SECS` | `60` | Wait for settlement before reporting a melt as pending |

## Security notes

- **Two different secrets.** `CDK_BREEZ_MNEMONIC` controls the mint's Lightning funds.
  `CDK_MINTD_MNEMONIC` controls its ecash signing keys. Back up both, separately.
- **Keep the gRPC port private.** Anyone who can reach it can spend the mint's funds. Keep it on
  `127.0.0.1`, or use mTLS.
- **Payment status is conservative.** A melt is reported `Failed` only when the payment can no
  longer settle: rejected before sending, or the Lightning HTLC was returned. Anything uncertain is
  reported `Pending` or `Unknown`, so the mint never refunds ecash for a payment that later succeeds.

## How it maps

| `MintPayment` | Breez SDK |
|---|---|
| `create_incoming_payment_request` | `receive_payment` (BOLT11) |
| `wait_payment_event` | `SdkEvent::PaymentSucceeded` for received Lightning payments |
| `get_payment_quote` | `prepare_send_payment` (fee estimate) |
| `make_payment` | `fetch_htlc_payments` (already paid?), `prepare_send_payment`, `send_payment` |
| `check_incoming_payment_status` | `fetch_htlc_payments` + `get_payment` (completed only) |
| `check_outgoing_payment` | `fetch_htlc_payments` + `get_payment`, falling back to the HTLC status |

## To verify during testing

- `Payment.amount` for a Lightning send excludes fees (the code adds `fees` to get `total_spent`).
- `fetch_htlc_payments` returns received Lightning payments by payment hash, as its documentation says.
- Behaviour when an invoice's payee is another Spark wallet (`prefer_spark = false` is set).

## License

MIT
