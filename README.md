# mintkit

**A community mint kit: run a Cashu mint without a Lightning node, managed from a phone.**

![cdk-breez architecture](cdk-breez/docs/architecture.png)

The goal is to make it easy for communities, events and circular economies to run their own Cashu mint,
with no Lightning node, managed from a phone.

## Why

- Cashu's tooling and wallets are maturing fast (CDK, cashu-ts, Coco, Minibits, cashu.me, Macadamia,
  Numo POS), but there are only about 58 known mints, roughly 33 of them online (cashumints.space,
  September 2026).
- Running a mint today means running a Lightning node or relying on a custodial service. No CDK
  backend uses Breez.
- Breez SDK (Spark) gives self-custodial Lightning with no node. Combined with CDK, a mint becomes
  something a community can actually run.

## Roadmap

1. **[`cdk-breez`](cdk-breez/)**: Breez payment backend for CDK mints. *Working on regtest.*
2. **End-to-end demo**: stock `cdk-mintd` + `cdk-breez-processor`. *Done on regtest:* cashu.me
   minted 1,000 sats of ecash by paying the mint's invoice, then melted 500 back out to an external
   Lightning invoice. Next: mainnet with small limits, and Minibits.
3. **Mobile operator app**: set up a mint, see reserves against outstanding ecash, set limits, publish
   proof of liabilities, get alerts. Flutter or React Native on CDK's bindings.
4. **Distribution**: upstream `cdk-breez` to CDK or publish it as a crate, package for Umbrel and
   Start9, apply for an OpenSats grant.

## Not building (already exists)

- Consumer wallets with ecash and Lightning: Zeus already auto-sweeps ecash to self-custody.
- Merchant POS: Numo already handles NFC tap-to-pay and BTCPay integration.

## Status

Early and in development. **Do not use with real funds yet.** See
[cdk-breez/README.md](cdk-breez/README.md) for exactly what is tested.

## License

MIT
