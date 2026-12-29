# Policy: Risky Transfer (Account Takeover in Progress)

**Rule:** `risky_transfer` — an outgoing payment of **more than $1,000** to a
**new payee**, sent
from a device that is **not** in the customer's trusted list and that signed
in to the customer's online banking within the previous 15 minutes. Always
high severity. Payments of $1,000 or less to a new payee are not held by
this rule (the new-device alert still waits in the analyst queue).

Each event on its own looks harmless: a successful login, a low-severity new
device, a transfer within the customer's limits. Joined on the same customer
and device, they are the classic account-takeover pattern: stolen
credentials, a new device, a new payee, and money sent on an instant rail
(RTP, FedNow, Zelle) where it settles in seconds and cannot be recalled.

## Automatic containment (already done)

Within about a second of the payment, before it is released to the payment
rail:

- `transfer_hold` — the payment is held; the funds have not left the bank.
- `account_lock` — online banking is locked and every session, including the
  attacker's, is signed out.

These rows are in the audit trail with status `executed` and actor
`realtime_policy`. They are done; do not ask the analyst to approve them.

## Case resolution (recommend; analyst approves)

- **Account takeover likely** (the default for this rule) — the device is
  not trusted, the payee is new, and the customer's own trusted devices were
  not used in the session. Recommend exactly these four actions:
  1. `keep_account_locked` — keep online banking locked until the customer's
     identity is re-verified.
  2. `cancel_transfer` — cancel the held payment so it is never released.
  3. `contact_customer` — text the customer on the **verified phone number
     on file** (never contact details added or changed during the
     suspicious session) to confirm the activity was not theirs. For this
     rule the verification text is sent automatically the moment the
     analyst approves (through the bank's SMS gateway) and logged in the
     audit trail as `customer_notified`; no separate draft is needed. It
     names the amount stopped, says the account is locked, asks the customer
     to call the number on the back of their card, and never contains links
     or asks for passwords or codes.
  4. `reset_credentials` — force a password reset and re-enrol the one-time
     code (MFA) device, since the password and code were compromised.
  Do not recommend `escalate` for a fully contained case (transfer held,
  account locked, single customer): the money did not leave. Escalate only
  under the escalation policy (funds already left the bank, the same payee or
  device appears for other customers, or evidence is unclear).
- **Customer confirms the transfer is genuine** (only after verified-phone
  contact) — recommend `release_transfer`, `unlock_account` and
  `trust_device`.

## What the analyst needs in the case summary

1. Timeline: new-device login (time, city, authentication method) → payment
   to the new payee (amount, rail, seconds after the login) → held and
   locked automatically (time).
2. The customer's normal behaviour: home city, average transaction amount
   (and how many times larger this payment is, e.g. a $2,450 transfer is
   about 11 times a $217 average), trusted devices, and the
   fact that none of their trusted devices was used.
3. Verdict, confidence, and the four recommended actions above.

## Notes for the investigating agent

The amount alone is not the signal; the combination is. A new device plus a
new payee plus an instant payment within minutes is high-confidence account
takeover even when the login succeeded and the location is the customer's
home city.
