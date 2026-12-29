# Policy: High Transaction Velocity

**Rule:** `high_velocity` — 4 or more transactions on the same card within a
2-minute window (high severity at 6 or more).

## Automatic containment (already done)

- **medium** (4-5 transactions): "Was this you?" text sent.
- **high** (6+ transactions): `temporary_hold` on card and online banking,
  plus the text.

## Case resolution (recommend; analyst approves)

- **Card testing or fraud likely** — many small amounts, merchants unrelated
  to the customer's usual categories, or a foreign location: recommend
  `keep_hold`, `reissue_card`, `reverse_transactions` for the burst, and
  `contact_customer`. Add `escalate` if other rules fired for the customer.
- **Likely legitimate** — normal amounts at the customer's usual merchants
  in their home area: recommend `release_hold` (if held) or `no_action`.

## Notes for the investigating agent

Card testing (small, rapid authorizations against a stolen card) is the most
common cause. Small amounts plus unfamiliar merchant categories together
raise confidence this is fraud rather than a shopping spree.
