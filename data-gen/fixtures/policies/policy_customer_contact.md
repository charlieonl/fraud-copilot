# Policy: Customer Contact During a Fraud Investigation

**Applies when:** an analyst has approved `contact_customer` (alone or with
`card_lock`), and a customer message needs to be drafted.

## Channel

- **high** severity or a card lock in place: SMS first, then email.
- **medium** severity: email, or SMS if the customer has no email on file.
- Never use contact details that appeared only in the suspicious activity
  (for example a new phone number or email added during the session).

## What every message must contain

1. That the message comes from the bank's fraud team.
2. A plain description of the activity: merchant category, approximate
   amount and time. Never the full card number; last 4 digits at most.
3. What has been done (for example "we have temporarily locked your card").
4. A clear next step: reply YES if the activity was theirs, NO if not, or
   call the number on the back of their card.

## What a message must never contain

- Links, attachments, or requests for passwords, PINs, one-time codes or
  full card numbers. Fraudsters imitate exactly these messages.
- Speculation about who is responsible, or internal rule names.

## Tone and length

Calm, specific, under 60 words for SMS and under 150 words for email.
Drafts are reviewed and sent by a human analyst; agents never send them.
