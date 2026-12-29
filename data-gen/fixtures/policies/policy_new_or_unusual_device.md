# Policy: New or Unusual Device

**Rule:** `new_or_unusual_device` — a successful login from a device not in
the customer's trusted list. Low severity.

## Automatic containment

None. A new device alone is common (new phone, new browser), so the alert
waits in the analyst queue. If other rules fired for the same customer, their
containment (hold or text) already applies.

## Case resolution (recommend; analyst approves)

- **Alone, home location, normal activity** — recommend `trust_device`, or
  `no_action`.
- **With an unusual location or above-average spending** — recommend
  `temporary_hold` (if not already held) and `contact_customer`.
- **Part of a multi-signal pattern** (failed logins, impossible travel,
  amount anomaly) — treat as account takeover: follow the strongest
  co-occurring rule's policy, and recommend `escalate`.

- **Followed by a payment to a new payee from the same device** — this is
  the `risky_transfer` rule, which has already held the payment and locked
  the account: follow the Risky Transfer policy.

## Notes for the investigating agent

Only escalate when the device co-occurs with another signal: amount,
location, or login failures.
