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
#    (connection, 6 tools, policy knowledge base, 2 agents)
WXO_URL=<WxO instance URL from Software Hub> ./orchestrate/setup_orchestrate.sh   # first run lists models
WXO_LLM=<model id> ./orchestrate/setup_orchestrate.sh                             # does the rest
./orchestrate/test_cli.sh            # CLI chat: connection check (no UI needed)
```

What gets built:
- connection `confluent_ksqldb` (key-value: `ksql_url`, `tls_verify`)
- 6 tools: check_confluent_connection, get_fraud_summary, list_fraud_alerts,
  get_alert, get_customer_context, record_case_action
- knowledge base `fraud_response_policies`: the 7 policy docs in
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

## Running the demo (about 10 minutes of the 20)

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
