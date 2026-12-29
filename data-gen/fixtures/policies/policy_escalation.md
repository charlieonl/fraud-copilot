# Policy: Real-Time Containment, Escalation and Human Approval

**This policy overrides all others.**

## 1. Automatic containment (no human, no agent)

The bank's real-time detection rules in Confluent act within a second of an
alert, before anyone looks at it. Only reversible, customer-protecting steps
are automatic:

- **high** severity: `temporary_hold` — card and online banking are placed on
  a temporary hold, and the customer receives a "Was this you?" text.
- **medium** severity: `verification_text` — "Was this you?" text only; no
  hold.
- **low** severity: nothing automatic; the alert waits in the analyst queue.
- **risky_transfer** (payment over $1,000 to a new payee from an untrusted
  device that just logged in): `transfer_hold` (the payment is held before it leaves the
  bank) and `account_lock` (online banking locked, sessions signed out). See
  the Risky Transfer policy for how to resolve it.

These rows appear in the audit trail with status `executed` and actor
`realtime_policy`. Agents must never describe them as their own actions and
never ask the analyst to approve them; they have already happened.

## 2. Case resolution requires human approval

Everything after containment is a decision with lasting impact on the
customer, so a human analyst approves it. The investigating agent records
each proposed step with status `recommended`; only the analyst's explicit
word turns it into `approved` or `rejected`. No agent approves its own
recommendation.

Resolution actions:

- `keep_hold` — fraud confirmed or still likely; the hold stays until the
  card is replaced.
- `reissue_card` — cancel the compromised card and send a new one.
- `reverse_transactions` — refund the charges identified as fraudulent.
- `release_hold` — false positive; lift the hold.
- `trust_device` — false positive caused by a new device; add it to the
  customer's trusted devices.
- `temporary_hold` — for a low-severity case the analyst wants held.
- `contact_customer` — personal follow-up message, drafted by the customer
  outreach agent and sent by the analyst.
- `escalate` — priority review by the fraud operations lead (possible
  account takeover, organised fraud, or regulatory reporting). Do not
  attempt further automated steps on an escalated case.
  A risky_transfer case that is fully contained (payment held, account
  locked, one customer) is resolved under the Risky Transfer policy without
  escalation.
- `no_action` — close with nothing further.
- `keep_account_locked` — keep online banking locked until the customer's
  identity is re-verified (risky_transfer).
- `cancel_transfer` — cancel a held payment so it is never released.
- `reset_credentials` — force a password reset and re-enrol the one-time
  code device.
- `release_transfer` / `unlock_account` — false positive confirmed by the
  customer on their verified phone; release the payment / unlock.

## 3. What the analyst needs from the agent

State what the real-time rules already did and when, the specific evidence,
the policy applied, the recommended resolution, and a confidence level, so
the analyst can decide quickly. If evidence is thin, say so and prefer
`escalate` over a confident recommendation.
