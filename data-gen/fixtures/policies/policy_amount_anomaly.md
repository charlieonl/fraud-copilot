# Policy: Amount Anomaly

**Rule:** `amount_anomaly` — a transaction far above the customer's
baseline average spend (more than 5x; high severity above 10x).

## Automatic containment (already done)

- **medium** (5-10x): "Was this you?" text sent (`verification_text`).
- **high** (>10x): `temporary_hold` on card and online banking, plus the text.

## Case resolution (recommend; analyst approves)

- **Fraud likely** — the amount is >10x, the merchant category is new for the
  customer, or another signal fired (new device, foreign location, failed
  logins): recommend `keep_hold`, `reissue_card`,
  `reverse_transactions` for the anomalous charge, and `contact_customer`.
  Add `escalate` if it is part of a multi-signal account takeover.
- **Likely legitimate** — a single large purchase in a familiar category,
  from a trusted device, in the home location, with nothing else unusual:
  recommend `release_hold` (if held) or `no_action`.

## Notes for the investigating agent

Large legitimate purchases happen (a new appliance, a flight). Weigh this
rule much more heavily when it co-occurs with a device, login, or location
signal than when it fires alone.
