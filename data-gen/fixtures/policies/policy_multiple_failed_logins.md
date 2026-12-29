# Policy: Multiple Failed Logins

**Rule:** `multiple_failed_logins` — 3 or more failed logins for a customer
within a 3-minute window (high severity at 5 or more).

## Automatic containment (already done)

- **medium** (3-4 failures): "Was this you?" text sent.
- **high** (5+ failures): `temporary_hold` on card and online banking, plus
  the text.

## Case resolution (recommend; analyst approves)

- **Credential stuffing or takeover likely** — failures from a new device or
  foreign location, or followed by a successful login and unusual
  transactions: recommend `keep_hold`, `escalate`, and `contact_customer`
  (the customer should reset their password); add `reissue_card` and
  `reverse_transactions` if fraudulent charges followed.
- **Customer mistyped their password** — failures from a trusted device in
  the home location, nothing else unusual: recommend `release_hold` (if
  held) or `no_action`.

## Notes for the investigating agent

A new device *and* a new location together is a strong signal. Check the
devices and locations in the customer's recent logins.
