# Policy: Customer Contact During a Fraud Investigation

**Applies when:** an analyst has approved `contact_customer`, and a personal
follow-up message needs to be drafted. (The automatic "Was this you?" text
sent at containment is separate and has already gone out.)

## Channel

- A hold in place or **high** severity: SMS first, then email.
- **medium** severity: email, or SMS if the customer has no email on file.
- Never use contact details that appeared only in the suspicious activity
  (for example a new phone number or email added during the session).

## What every message must contain

1. That the message comes from the bank's fraud team.
2. A plain description of the activity: merchant category, approximate
   amount and time. Never the full card number; last 4 digits at most.
3. What has been done, in plain words: for example "we placed a temporary
   hold on your card and online banking", "we are sending you a new card",
   "the unauthorised charges will be refunded", or "we have lifted the hold".
4. A clear next step: reply YES if the activity was theirs, NO if not, or
   call the number on the back of their card.

## What a message must never contain

- Links, attachments, or requests for passwords, PINs, one-time codes or
  full card numbers. Fraudsters imitate exactly these messages.
- Speculation about who is responsible, or internal rule names.

## Tone and length

Calm, specific, under 60 words for SMS and under 150 words for email.
Drafts are reviewed and sent by a human analyst; agents never send them.
