# Confluent + watsonx Orchestrate fraud demo (Nomos)

Full from-scratch setup, expected outputs and troubleshooting: [docs/SETUP.md](docs/SETUP.md).

No OpenShift, no alert API, no database. Two products, talking directly:

    synthetic events --> Confluent topics --> ksqlDB rules --> alert topics
                                                                   |
           analyst <--> watsonx Orchestrate agent  <-- ksqlDB pull queries
                                  |
                                  +--> fraud-copilot.case-actions (Kafka audit trail)

## One-time setup (from your Mac, on the IBM network)

```bash
cd ~/Downloads/fraud-copilot
export KSQL=https://controlcenter-confluent.apps.sc-fin-cp4d.pok-lb.techzone.ibm.com/api/ksql/ksqldb
echo "KSQL_URL=$KSQL" >> infra/.env

# 1. Rules (already live) + the new case-actions stream. Idempotent.
python3 streaming/ksqldb/apply_ksql.py --url $KSQL

# 2. Reference data: 200 customer baselines + 367 trusted devices
python3 -m streaming.producers.reference_loader --sink ksql

# 3. Orchestrate on Software Hub: everything, from the CLI
#    (connection, 9 tools, policy knowledge base, 2 agents)
WXO_URL=<WxO instance URL from Software Hub> ./orchestrate/setup_orchestrate.sh   # first run lists models
WXO_LLM=<model id> ./orchestrate/setup_orchestrate.sh                             # does the rest
./orchestrate/test_cli.sh            # CLI chat: connection check (no UI needed)
```

What gets built:
- connection `confluent_ksqldb` (key-value: `ksql_url`, `tls_verify`)
- 9 tools: get_attention_queue, get_case_brief (fixed-format replies the
  agent relays verbatim), check_confluent_connection, get_fraud_summary,
  list_fraud_alerts, get_alert, get_customer_context, record_recommendations,
  decide_case
- knowledge base `fraud_response_policies`: the 8 policy docs in
  `orchestrate/knowledge/` (sources: `data-gen/fixtures/policies/*.md`)
- `customer_outreach_agent` (drafts customer SMS/email per policy) as a
  collaborator of `fraud_analyst_agent` (welcome text + 3 starter prompts)

While the UI is down, everything can be exercised with
`orchestrate chat ask --agent-name fraud_analyst_agent` (interactive keeps
the thread, so you can answer "Approved").

## If check_confluent_connection fails

The tools try the URLs in the connection's `ksql_url` in order and the
reply says which one worked; if all fail, the error lists why for each.
Fix it without touching code, then re-run the check:

```bash
# e.g. relay only, skip TLS verification (demo environment only)
for e in draft live; do orchestrate connections set-credentials -a confluent_ksqldb --env $e \
  -e ksql_url=https://controlcenter-confluent.apps.sc-fin-cp4d.pok-lb.techzone.ibm.com/api/ksql/ksqldb \
  -e tls_verify=false; done
./orchestrate/test_cli.sh
```

Timeouts on every URL mean the tool runtime has no route to Confluent at all.

`KSQL_URL` in `infra/.env` (for scripts on your Mac) must stay the Control
Center relay URL: the `.svc.cluster.local` name only resolves inside the
cluster.

## Dec 18 live run: account takeover stopped before the money leaves

One customer, one story, all live. Jessica Lopez (`cust_e43ae54d66b4`,
New York, `acct_2403246a2aec`):

1. Attacker logs in successfully from an "Unrecognized Samsung Galaxy S24" in New York
   -> `new_or_unusual_device` (low; nothing automatic, no other rule fires).
2. ~20 s later, same device: RTP transfer of $2,450 to new payee
   "Andrei Popescu" (`fraud-copilot.payments`).
3. Rule 08 `alerts_risky_transfer` joins the two on customer + device
   (within 15 min, amount over $1,000, new payee) -> `transfer_hold` + `account_lock` rows in
   `fraud-copilot.case-actions`, actor `realtime_policy`, ~1 s. No windows.
4. Orchestrate: "What happened with Jessica Lopez's held transfer?" ->
   case summary + 4 recommendations -> type "Approved" -> `decide_case`
   writes the approvals to the same audit topic and, because
   `contact_customer` was approved, a `customer_notified` row with the exact
   verification text. **The SMS gateway is a stub**: nothing is sent; in
   production this calls the bank's SMS provider (see `_send_verification_sms`
   in `orchestrate/tools/confluent_tools.py`).

One-time deploy of the new pieces (tools, policy, agent). The ksqlDB side
(payments stream, rule 08, new `device_name` / `phone_last4` columns) is
deployed by the full reset in `prepare_demo.sh`: `CREATE ... IF NOT EXISTS`
cannot add columns to existing streams, so don't apply 00/08 on their own.

```bash
cd ~/Downloads/fraud-copilot
WXO_LLM=<model id> ./orchestrate/setup_orchestrate.sh   # re-imports tools, KB (8 docs), agents
```

Each rehearsal / the real run (the case is PRE-STAGED; nothing waits on stage):

```bash
./demo/prepare_demo.sh                       # T-30 min: reset (type RESET), ~4 min, ready check
python3 -m demo.trigger_live_takeover --dry-run   # optional: see what will be sent
```

Then, ~5 min before going on, all off-screen:

A. `python3 -m demo.trigger_live_takeover` (contained ~0.3 s after the transfer).
B. Control Center ksqlDB editor (auto.offset.reset = Earliest): run the audit
   query and refresh until the `transfer_hold` + `account_lock` rows show:

```sql
SELECT RECORDED_AT, ACTION_TYPE, STATUS, ACTOR, NOTES FROM case_actions WHERE ACTION_TYPE IN ('case_opened','transfer_hold','account_lock','keep_account_locked','cancel_transfer','contact_customer','reset_credentials','customer_notified') EMIT CHANGES;
```

C. Orchestrate web chat, new chat with fraud_analyst_agent: ask
   "What happened with Jessica Lopez's held transfer?" and leave the case
   waiting for approval.
D. `python3 -m demo.check_demo_state` to confirm (held + locked, no other rules).
E. On stage the only live step is typing "Approved"; then refresh Control
   Center to show the approvals and `customer_notified` in the audit trail.

Optional, spare terminal: `python3 -m demo.background_traffic --seconds 900`
keeps the topics moving. Another rehearsal needs `prepare_demo.sh` first.

If applying `08_risky_transfer.sql` fails on the `seconds_since_new_device_login`
line (ROWTIME arithmetic in the join), swap it for the commented fallback
directly below it in that file and re-run `prepare_demo.sh`.

`approve` safety net: if "Approved" arrives before the agent recorded its
recommendations, `decide_case` records the four standard risky-transfer
recommendations itself, then approves them and sends the (simulated) text.

Optional second query (the joined alert itself):

```sql
SELECT `generated_at`, `evidence`['amount'] AS amount, `evidence`['payee_name'] AS payee,
       `evidence`['device_name'] AS device, `evidence`['seconds_since_new_device_login'] AS secs_after_login
FROM alerts_risky_transfer EMIT CHANGES;
```

## Pitch run (Dec 15): deterministic flow (superseded)

The scripted Show section (James at Beacon Financial Group) lives in the
"Beacon Financial Fraud Demo: Show Section Script" doc. The repo side:

```bash
./demo/prepare_demo.sh             # T-30 min: reset Nomos (type RESET) + stage Jessica Lopez's takeover
python3 -m demo.check_demo_state   # ready check, any time
python3 -m demo.trigger_false_positive   # live, during Beat 3: Sofia Chen's VPN login
```

Customers: Jessica Lopez `cust_e43ae54d66b4` (opening takeover, staged) and
Sofia Chen `cust_49c870f959dd` (live false positive, kept clean by the prep).

## Running the demo (older, unscripted flow)

1. Show Control Center: `stellar-offers` for "live data on this cluster", then
   the `fraud-copilot.*` topics and ksqlDB → Flow (the rules as a graph).
2. Optional background traffic in a terminal:
   `python3 -m streaming.producers.transaction_producer --sink ksql --topic fraud-copilot.transactions --count 300 --rate 1 --anomaly-rate 0 --burst-rate 0`
3. Trigger the attack: `python3 -m demo.trigger_account_takeover`
   Watch alert topics fill in Control Center (instant: amount, device,
   travel; ~3-4 min: failed logins, velocity).
4. Orchestrate chat: "What needs attention right now?" → "Investigate
   <customer>" → agent explains with evidence and records a recommendation
   → you say "Approved" → agent records the approval.
5. Back in Control Center: `fraud-copilot.case-actions` → Messages shows the
   recommendation and approval landing in Kafka.

Have a screen recording of steps 3-5 as a backup.
