-- Automatic real-time containment, the way banks actually run it: the
-- moment a rule fires, Confluent itself takes the first, reversible step.
-- No agent and no human in that path. The agent and the analyst then work
-- the case and decide how to resolve it (see the knowledge base policies).
--
--   high   -> temporary_hold     (card + online banking on hold, and a
--                                  "Was this you?" text to the customer)
--   medium -> verification_text  ("Was this you?" text only)
--   low    -> nothing automatic  (stays in the analyst's queue)
--
-- Rows go to the audit topic the agent uses, fraud-copilot.case-actions,
-- with status 'executed' and actor 'realtime_policy'.
--
-- Two shapes, because INSERT INTO needs the source key to match the target:
-- * amount_anomaly and impossible_travel alerts have a plain STRING key, so
--   they go through case_actions_keyed, a keyed view of the same topic.
-- * high_velocity and multiple_failed_logins alerts come from windowed
--   aggregates, so their key is windowed (Into can't change windowing,
--   and PARTITION BY doesn't help). A key-less view over each alert topic
--   reads just the two fields needed and feeds key-less case_actions.
-- Consumers of case_actions ignore the key either way.
--
-- INSERT INTO is not idempotent, so each query has a fixed QUERY_ID;
-- apply_ksql.py skips one that already exists. --drop terminates these
-- queries (sinks CASE_ACTIONS / CASE_ACTIONS_KEYED) and drops the views;
-- topics are kept. Applied on Nomos 2026-12-09.

CREATE STREAM IF NOT EXISTS case_actions_keyed (
  alert_key STRING KEY,
  alert_id STRING,
  action_type STRING,
  status STRING,
  actor STRING,
  notes STRING,
  recorded_at STRING
) WITH (
  KAFKA_TOPIC = 'fraud-copilot.case-actions',
  KEY_FORMAT = 'KAFKA',
  VALUE_FORMAT = 'JSON'
);

CREATE STREAM IF NOT EXISTS alerts_high_velocity_unkeyed (
  `alert_id` STRING,
  `severity` STRING
) WITH (
  KAFKA_TOPIC = 'fraud-copilot.alerts.high-velocity',
  VALUE_FORMAT = 'JSON'
);

CREATE STREAM IF NOT EXISTS alerts_failed_logins_unkeyed (
  `alert_id` STRING,
  `severity` STRING
) WITH (
  KAFKA_TOPIC = 'fraud-copilot.alerts.multiple-failed-logins',
  VALUE_FORMAT = 'JSON'
);

INSERT INTO case_actions_keyed
  WITH (QUERY_ID = 'FC_AUTO_AMOUNT_ANOMALY')
SELECT
  alert_key,
  `alert_id` AS alert_id,
  CASE WHEN `severity` = 'high' THEN 'temporary_hold' ELSE 'verification_text' END AS action_type,
  'executed' AS status,
  'realtime_policy' AS actor,
  CASE WHEN `severity` = 'high'
    THEN 'Automatic containment: high-severity amount_anomaly. Card and online banking placed on temporary hold; Was-this-you text sent to the customer. Pending analyst review.'
    ELSE 'Automatic step: medium-severity amount_anomaly. Was-this-you text sent to the customer; no hold. Pending analyst review.'
  END AS notes,
  TIMESTAMPTOSTRING(UNIX_TIMESTAMP(), 'yyyy-MM-dd''T''HH:mm:ss.SSS''Z''', 'UTC') AS recorded_at
FROM alerts_amount_anomaly
WHERE `severity` IN ('high', 'medium')
EMIT CHANGES;

INSERT INTO case_actions_keyed
  WITH (QUERY_ID = 'FC_AUTO_IMPOSSIBLE_TRAVEL')
SELECT
  alert_key,
  `alert_id` AS alert_id,
  CASE WHEN `severity` = 'high' THEN 'temporary_hold' ELSE 'verification_text' END AS action_type,
  'executed' AS status,
  'realtime_policy' AS actor,
  CASE WHEN `severity` = 'high'
    THEN 'Automatic containment: high-severity impossible_travel. Card and online banking placed on temporary hold; Was-this-you text sent to the customer. Pending analyst review.'
    ELSE 'Automatic step: medium-severity impossible_travel. Was-this-you text sent to the customer; no hold. Pending analyst review.'
  END AS notes,
  TIMESTAMPTOSTRING(UNIX_TIMESTAMP(), 'yyyy-MM-dd''T''HH:mm:ss.SSS''Z''', 'UTC') AS recorded_at
FROM alerts_impossible_travel
WHERE `severity` IN ('high', 'medium')
EMIT CHANGES;

INSERT INTO case_actions
  WITH (QUERY_ID = 'FC_AUTO_HIGH_VELOCITY')
SELECT
  `alert_id` AS alert_id,
  CASE WHEN `severity` = 'high' THEN 'temporary_hold' ELSE 'verification_text' END AS action_type,
  'executed' AS status,
  'realtime_policy' AS actor,
  CASE WHEN `severity` = 'high'
    THEN 'Automatic containment: high-severity high_velocity. Card and online banking placed on temporary hold; Was-this-you text sent to the customer. Pending analyst review.'
    ELSE 'Automatic step: medium-severity high_velocity. Was-this-you text sent to the customer; no hold. Pending analyst review.'
  END AS notes,
  TIMESTAMPTOSTRING(UNIX_TIMESTAMP(), 'yyyy-MM-dd''T''HH:mm:ss.SSS''Z''', 'UTC') AS recorded_at
FROM alerts_high_velocity_unkeyed
WHERE `severity` IN ('high', 'medium')
EMIT CHANGES;

INSERT INTO case_actions
  WITH (QUERY_ID = 'FC_AUTO_FAILED_LOGINS')
SELECT
  `alert_id` AS alert_id,
  CASE WHEN `severity` = 'high' THEN 'temporary_hold' ELSE 'verification_text' END AS action_type,
  'executed' AS status,
  'realtime_policy' AS actor,
  CASE WHEN `severity` = 'high'
    THEN 'Automatic containment: high-severity multiple_failed_logins. Card and online banking placed on temporary hold; Was-this-you text sent to the customer. Pending analyst review.'
    ELSE 'Automatic step: medium-severity multiple_failed_logins. Was-this-you text sent to the customer; no hold. Pending analyst review.'
  END AS notes,
  TIMESTAMPTOSTRING(UNIX_TIMESTAMP(), 'yyyy-MM-dd''T''HH:mm:ss.SSS''Z''', 'UTC') AS recorded_at
FROM alerts_failed_logins_unkeyed
WHERE `severity` IN ('high', 'medium')
EMIT CHANGES;
