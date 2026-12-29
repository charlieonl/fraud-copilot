-- Rule: risky_transfer (cross-system account-takeover pattern)
-- An outgoing payment over $1,000 to a NEW payee, from a device that is not on the
-- customer's trusted list and that logged in to the customer's account
-- within the previous 15 minutes. Each event alone looks harmless (a
-- successful login, a low-severity new device, a transfer within limits);
-- joined on customer + device, it is an account takeover in progress.
-- Severity high. No windows and no aggregation: an inner stream-stream
-- join emits the moment the payment arrives, so the alert and the
-- containment below land within about a second.
--
-- Containment (same convention as 07_auto_containment.sql): two rows in
-- the audit topic fraud-copilot.case-actions, status 'executed', actor
-- 'realtime_policy':
--   transfer_hold  - the payment is held before it is released to the rail
--   account_lock   - online banking locked; all sessions signed out
--
-- Keys / co-partitioning:
-- * alerts_new_or_unusual_device (04) is keyed by '<customer_id>:<device_id>'
--   (alert_key), 3 partitions, KAFKA key format.
-- * payments_by_device re-keys payments the same way (PARTITION BY), into a
--   3-partition topic, so the two sides are co-partitioned and the join on
--   the key covers "same customer AND same device".
-- * WITHIN (15 MINUTES, 10 SECONDS): the new-device login may be up to 15
--   minutes before the payment (the 10 s after only absorbs clock jitter).
--   GRACE PERIOD bounds join state for late records (as in 05).
-- * The alert keeps the plain STRING key alert_key, so the containment
--   INSERTs go through case_actions_keyed (defined in 07). Apply 07 first.
--
-- INSERT INTO is not idempotent, so each has a fixed QUERY_ID;
-- apply_ksql.py skips one that is already running, and --drop terminates
-- them by QUERY_ID.

CREATE STREAM IF NOT EXISTS payments_by_device
  WITH (
    KAFKA_TOPIC = 'fraud-copilot.internal.payments-by-device',
    VALUE_FORMAT = 'JSON',
    PARTITIONS = 3
  ) AS
SELECT
  CONCAT(customer_id, ':', device_id) AS payment_key,
  payment_id,
  customer_id,
  account_id,
  amount,
  currency,
  rail,
  payee_id,
  payee_name,
  payee_is_new,
  device_id,
  `location`
FROM payments
WHERE device_id IS NOT NULL
PARTITION BY CONCAT(customer_id, ':', device_id)
EMIT CHANGES;

CREATE STREAM IF NOT EXISTS alerts_risky_transfer
  WITH (
    KAFKA_TOPIC = 'fraud-copilot.alerts.risky-transfer',
    VALUE_FORMAT = 'JSON',
    PARTITIONS = 3
  ) AS
SELECT
  p.payment_key AS alert_key,
  UUID() AS `alert_id`,
  TIMESTAMPTOSTRING(p.ROWTIME, 'yyyy-MM-dd''T''HH:mm:ss.SSS''Z''', 'UTC') AS `generated_at`,
  p.customer_id AS `customer_id`,
  p.account_id AS `account_id`,
  'risky_transfer' AS `rule_triggered`,
  'high' AS `severity`,
  ARRAY[d.`related_event_ids`[1], p.payment_id] AS `related_event_ids`,
  MAP(
    'payment_id' := p.payment_id,
    'amount' := CAST(CAST(p.amount AS DECIMAL(12, 2)) AS STRING),
    'currency' := p.currency,
    'rail' := p.rail,
    'payee_id' := p.payee_id,
    'payee_name' := p.payee_name,
    'payee_is_new' := CAST(p.payee_is_new AS STRING),
    'device_id' := p.device_id,
    'device_name' := d.`evidence`['device_name'],
    'device_trusted' := 'false',
    'new_device_alert_id' := d.`alert_id`,
    'new_device_login_at' := d.`generated_at`,
    'seconds_since_new_device_login' := CAST((p.ROWTIME - d.ROWTIME) / 1000 AS STRING),
    -- FALLBACK if ksqlDB rejects ROWTIME arithmetic here (05 uses the same
    -- form and is live, so unlikely): replace the line above with
    -- 'seconds_since_new_device_login' := CAST((UNIX_TIMESTAMP() - STRINGTOTIMESTAMP(d.`generated_at`, 'yyyy-MM-dd''T''HH:mm:ss.SSS''Z''', 'UTC')) / 1000 AS STRING),
    'login_city' := d.`evidence`['city'],
    'login_country' := d.`evidence`['country'],
    'login_auth_method' := d.`evidence`['auth_method'],
    'login_ip_address' := d.`evidence`['ip_address'],
    'transfer_status' := 'held',
    'account_status' := 'locked'
  ) AS `evidence`,
  'new' AS `status`
FROM payments_by_device p
JOIN alerts_new_or_unusual_device d
  WITHIN (15 MINUTES, 10 SECONDS) GRACE PERIOD 1 MINUTE
  ON p.payment_key = d.alert_key
WHERE p.payee_is_new = TRUE
  AND p.amount > 1000
EMIT CHANGES;

INSERT INTO case_actions_keyed
  WITH (QUERY_ID = 'FC_AUTO_RISKY_TRANSFER_HOLD')
SELECT
  alert_key,
  `alert_id` AS alert_id,
  'transfer_hold' AS action_type,
  'executed' AS status,
  'realtime_policy' AS actor,
  CONCAT('transfer_hold issued to payment hub: ', `evidence`['currency'], ' ', `evidence`['amount'], ' ',
         `evidence`['rail'], ' to new payee ', `evidence`['payee_name'], ' (payment ', `evidence`['payment_id'],
         ') held pending review; funds have not left the bank. Rule risky_transfer.') AS notes,
  TIMESTAMPTOSTRING(UNIX_TIMESTAMP(), 'yyyy-MM-dd''T''HH:mm:ss.SSS''Z''', 'UTC') AS recorded_at
FROM alerts_risky_transfer
EMIT CHANGES;

INSERT INTO case_actions_keyed
  WITH (QUERY_ID = 'FC_AUTO_RISKY_TRANSFER_LOCK')
SELECT
  alert_key,
  `alert_id` AS alert_id,
  'account_lock' AS action_type,
  'executed' AS status,
  'realtime_policy' AS actor,
  CONCAT('account_lock issued to digital banking: sessions revoked, logins blocked. Untrusted device ',
         COALESCE(`evidence`['device_name'], `evidence`['device_id']), ' logged in ', `evidence`['seconds_since_new_device_login'],
         ' s before the transfer. Rule risky_transfer; pending review.') AS notes,
  TIMESTAMPTOSTRING(UNIX_TIMESTAMP(), 'yyyy-MM-dd''T''HH:mm:ss.SSS''Z''', 'UTC') AS recorded_at
FROM alerts_risky_transfer
EMIT CHANGES;

-- Third automatic row: the case lands in the analyst queue as high priority.
-- Joins the customer's name from customer_profiles (LEFT JOIN, so a missing
-- profile still writes the row, with the customer id). The stream-table
-- join is on customer_id, so ksqlDB repartitions by it; the key is projected
-- as alert_key (STRING), matching case_actions_keyed (same pattern as 01).
INSERT INTO case_actions_keyed
  WITH (QUERY_ID = 'FC_AUTO_RISKY_TRANSFER_CASE')
SELECT
  a.`customer_id` AS alert_key,
  a.`alert_id` AS alert_id,
  'case_opened' AS action_type,
  'executed' AS status,
  'realtime_policy' AS actor,
  CONCAT('High-priority case opened in the fraud analyst queue: ', COALESCE(p.name, a.`customer_id`), ', $',
         a.`evidence`['amount'], ' ', a.`evidence`['rail'], ' to new payee ', a.`evidence`['payee_name'],
         ' held.') AS notes,
  TIMESTAMPTOSTRING(UNIX_TIMESTAMP(), 'yyyy-MM-dd''T''HH:mm:ss.SSS''Z''', 'UTC') AS recorded_at
FROM alerts_risky_transfer a
LEFT JOIN customer_profiles p ON a.`customer_id` = p.customer_id
EMIT CHANGES;
