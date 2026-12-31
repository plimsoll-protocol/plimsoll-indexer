# Supply breakdowns

Each `<hash>.json` is the exact body whose SHA-256 the Plimsoll supply poster
recorded on chain as `breakdown_hash` (testnet). Check one with:

```bash
curl -s https://raw.githubusercontent.com/plimsoll-protocol/plimsoll-indexer/breakdowns/<hash>.json | sha256sum
```

Files are added by the [Demo supply](https://github.com/plimsoll-protocol/plimsoll-indexer/blob/main/.github/workflows/demo-supply.yml)
workflow and by hand when a snapshot is posted outside it. They are never edited.
