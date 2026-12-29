# Policy: Impossible Travel

**Rule:** `impossible_travel` — two successful logins for the same customer
from different countries within 20 minutes. Always high severity.

## Automatic containment (already done)

`temporary_hold` on card and online banking, plus a "Was this you?" text.

## Case resolution (recommend; analyst approves)

- **Account takeover likely** — neither location, device or IP has history
  for this customer, or other rules fired too: recommend `keep_hold`,
  `reissue_card`, `escalate`, and `contact_customer`; add
  `reverse_transactions` for any charges made from the foreign session.
- **VPN or location-masking on the customer's own phone (false positive)** —
  both logins come from the same device that is already in the customer's
  trusted list, both used strong authentication (OTP or biometric), there
  were no failed logins, and recent transactions are normal for the customer
  (usual amounts and categories, in the home city): recommend `release_hold`
  only. No card reissue, no escalation; the device is already trusted. Note
  the customer friction: every minute on hold is a customer who can't pay.
- **Other plausible explanation** — one location matches a device or travel
  pattern the customer has used before, and nothing else fired: recommend
  `release_hold`, and `trust_device` if the device is the customer's own.

## Notes for the investigating agent

This is one of the strongest single signals of account takeover. If neither
location has any prior history for this customer, confidence is high.
