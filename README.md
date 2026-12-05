# kiln

**Fire up a Cashu mint without running a Lightning node.**

![kiln architecture](cdk-breez/docs/architecture.png)

Cashu gives a community private, instant ecash. The catch is the mint: it needs Lightning, and
Lightning has meant a node, channels, inbound liquidity and someone keeping it all online. That's
why a few dozen mints exist instead of thousands.

kiln removes the node. A stock [CDK](https://github.com/cashubtc/cdk) mint gets its Lightning from
the [Breez SDK](https://sdk-doc-spark.breez.technology/), self-custodial and controlled by the
operator's own 12 words. Nothing to open, balance or babysit.

## What works today

On regtest, with an unmodified `cdk-mintd` and the cashu.me wallet:

- **Deposit:** cashu.me paid the mint's Lightning invoice and received 1,000 sats of ecash.
- **Withdrawal:** cashu.me melted ecash to pay an outside 500 sat invoice, and got the unused fee
  reserve back.
- **Paying twice:** a second melt of the same invoice was refused, and no funds moved.

The piece that makes this work is [`cdk-breez`](cdk-breez/), a Breez payment backend for CDK mints.
Setup and the full test status are in its README.

## What's next

- Mainnet, with small limits
- More wallets: Minibits, Macadamia
- A phone app to run your mint: setup, reserves against outstanding ecash, limits and alerts

## Status

Early. **Don't put real funds in it yet.**

## License

MIT
