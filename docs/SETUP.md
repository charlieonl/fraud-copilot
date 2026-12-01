# Fraud-Copilot on Nomos: setup from scratch

A repeatable runbook for building the whole demo from an empty environment:
Confluent (ksqlDB rules, topics, reference data) plus watsonx Orchestrate on
IBM Software Hub (connection, tools, knowledge base, agents), using only
scripts and the ADK CLI. Each step lists the exact command, what success
looks like (copied from real runs on 2026-12-01), and the problems we hit.

For the live demo script itself, see [`DEMO.md`](../DEMO.md).

---

## 1. What you are building

```
 synthetic events ──INSERT──▶ Confluent topics ──▶ ksqlDB rules (5) ──▶ alert topics (5)
 (Mac, --sink ksql)            fraud-copilot.*                          fraud-copilot.alerts.*
                                      │                                        │
                    reference tables (profiles, trusted devices)    ksqlDB pull queries
                                                                               │
 analyst ◀──chat──▶ watsonx Orchestrate: fraud_analyst_agent ◀── 6 Python tools
                       │        │                                      │
                       │        └── knowledge base: fraud_response_policies (7 docs)
                       └── collaborator: customer_outreach_agent       │
                                                                       ▼
                                               fraud-copilot.case-actions (Kafka audit trail)
```

There is **no** alert API, database, OpenShift deployment or tunnel in this
version. Those belonged to the earlier Confluent Cloud / Developer Sandbox
build (see §10). Orchestrate's tools talk to ksqlDB directly over REST.

### Environment facts (Nomos, TechZone)

| Thing | Value |
|---|---|
| OpenShift cluster | `sc-fin-cp4d` (no `oc`/console access needed) |
| Confluent | self-managed Confluent Platform, namespace `confluent`, ksqlDB **8.1.0**, no Flink |
| Control Center | `https://controlcenter-confluent.apps.sc-fin-cp4d.pok-lb.techzone.ibm.com` (no login) |
| ksqlDB REST via Control Center | `https://controlcenter-confluent.apps.sc-fin-cp4d.pok-lb.techzone.ibm.com/api/ksql/ksqldb` |
| ksqlDB in-cluster service | `http://ksqldb.confluent.svc.cluster.local:8088` (only resolves inside the cluster) |
| Kafka brokers | `kafka.confluent.svc.cluster.local:9071`, internal only; Kafka REST is **not** exposed |
| Orchestrate instance URL | `https://cpd-cpd-instance.apps.sc-fin-cp4d.pok-lb.techzone.ibm.com/orchestrate/cpd-instance/instances/1788354889870993` (Orchestrate → Settings → API details) |
| ADK version used | **2.11.0** (Software Hub support is an "early access preview") |
| LLM | `watsonx/openai/gpt-oss-120b` (tenant default) |

Everything reaches Confluent through the **Control Center relay**: it
exposes the full ksqlDB REST API (`/info`, `/ksql`, `/query`) without login,
so scripts can create streams and write events with `INSERT ... VALUES`.
Control Center is shared and unauthenticated: only touch `fraud-copilot.*`
objects.

---

## 2. Prerequisites

- A Mac on the **IBM network / VPN** (Control Center and Software Hub are
  only reachable there). The Claude/Cowork Linux VM can't reach them, so
  every command below runs in your own terminal.
- Python 3.10+.
- The repo, on branch **`nomos`**:
  ```bash
  git clone https://github.com/chucksagents/Fraud-Copilot.git fraud-copilot   # or use the existing ~/Downloads/fraud-copilot
  cd fraud-copilot && git checkout nomos
  ```
- The watsonx Orchestrate ADK, matching the Software Hub version:
  ```bash
  pip install ibm-watsonx-orchestrate==2.11.0
  orchestrate --version
  ```
- A Software Hub username and an **API key** (Software Hub → avatar, top
  right → Profile and settings → API key). A password also works.
- Optional: `pandoc`, only if you edit the policy documents (§6.4).

All commands run from the repo root.

---

## 3. Python environment for the scripts

```bash
python3 -m venv .venv && source .venv/bin/activate        # recommended
pip install -r streaming/producers/requirements.txt        # jsonschema, python-dotenv
```

> **Hit on 2026-12-01:** `ModuleNotFoundError: No module named 'jsonschema'`
> from `reference_loader`, followed by a misleading `No module named 'common'`.
> The second error is just the fallback import failing too. Installing the
> requirements fixes both. If plain `pip install` says
> "externally-managed-environment", use the venv above.

`confluent-kafka` is **not** needed: on Nomos every script uses `--sink ksql`.

---

## 4. Point the scripts at Nomos

```bash
export KSQL=https://controlcenter-confluent.apps.sc-fin-cp4d.pok-lb.techzone.ibm.com/api/ksql/ksqldb
echo "KSQL_URL=$KSQL" >> infra/.env       # one time; infra/.env is gitignored
```

The producers, the reference loader and the demo trigger read `KSQL_URL`
from `infra/.env`. Quick reachability check:

```bash
curl -s $KSQL/info      # {"KsqlServerInfo":{"version":"8.1.0",...}}
```

If Python later fails TLS verification against this URL, point
`SSL_CERT_FILE` at the IBM CA bundle. Don't disable verification in the scripts.

---

## 5. Confluent side

### 5.1 Streams, tables and the 5 rules

```bash
python3 streaming/ksqldb/apply_ksql.py --url $KSQL
```

Idempotent (`CREATE ... IF NOT EXISTS`). Expected output, one line per object:

```
[ok]   00_sources.sql: CREATE STREAM IF NOT EXISTS txn_stream (
[ok]   00_sources.sql: CREATE STREAM IF NOT EXISTS login_stream (
[ok]   00_sources.sql: CREATE STREAM IF NOT EXISTS login_stream_b (
[ok]   00_sources.sql: CREATE TABLE IF NOT EXISTS customer_profiles (
[ok]   00_sources.sql: CREATE TABLE IF NOT EXISTS trusted_devices (
[ok]   01_amount_anomaly.sql: CREATE STREAM IF NOT EXISTS alerts_amount_anomaly
[ok]   02_high_velocity.sql: CREATE TABLE IF NOT EXISTS hv_windows
[ok]   02_high_velocity.sql: CREATE STREAM IF NOT EXISTS hv_windows_stream (
[ok]   02_high_velocity.sql: CREATE STREAM IF NOT EXISTS alerts_high_velocity
[ok]   03_multiple_failed_logins.sql: CREATE TABLE IF NOT EXISTS mfl_windows
[ok]   03_multiple_failed_logins.sql: CREATE STREAM IF NOT EXISTS mfl_windows_stream (
[ok]   03_multiple_failed_logins.sql: CREATE STREAM IF NOT EXISTS alerts_multiple_failed_logins
[ok]   04_new_or_unusual_device.sql: CREATE STREAM IF NOT EXISTS login_by_device
[ok]   04_new_or_unusual_device.sql: CREATE STREAM IF NOT EXISTS alerts_new_or_unusual_device
[ok]   05_impossible_travel.sql: CREATE STREAM IF NOT EXISTS alerts_impossible_travel
[ok]   06_case_actions.sql: CREATE STREAM IF NOT EXISTS case_actions (  Stream created
```

The rules:

| Rule | Logic | Severity | Output topic |
|---|---|---|---|
| amount_anomaly | txn > 5× the customer's baseline average | high > 10× | `fraud-copilot.alerts.amount-anomaly` |
| high_velocity | ≥ 4 txns per card in a 2-min tumbling window (EMIT FINAL) | high ≥ 6 | `fraud-copilot.alerts.high-velocity` |
| multiple_failed_logins | ≥ 3 failed logins per customer in a 3-min tumbling window (EMIT FINAL) | high ≥ 5 | `fraud-copilot.alerts.multiple-failed-logins` |
| new_or_unusual_device | login from a device not in the customer's trusted list | low | `fraud-copilot.alerts.new-or-unusual-device` |
| impossible_travel | two logins in different countries within 20 min | high | `fraud-copilot.alerts.impossible-travel` |

`case_actions` writes `fraud-copilot.case-actions`, the audit trail the agent
writes to. Details and design notes are in `streaming/ksqldb/README.md`.

### 5.2 Reference data (customer baselines + trusted devices)

```bash
python3 -m streaming.producers.reference_loader --sink ksql
```

Expected:

```
Loaded 200 customer profiles -> fraud-copilot.customer-profiles, 367 trusted devices -> fraud-copilot.trusted-devices (sink=ksql)
```

Always run the producers **as modules from the repo root** (`python3 -m
streaming.producers...`), not as file paths.

### 5.3 Check in Control Center

Topics → filter `fraud-copilot`: you should see the 4 source topics, the 5
alert topics and `case-actions`. ksqlDB → Flow shows the rules as a graph.

---

## 6. watsonx Orchestrate side (ADK CLI only)

One script builds everything: `orchestrate/setup_orchestrate.sh`. It's
idempotent, so re-running it updates everything in place.

### 6.1 First run: log in and list models

```bash
WXO_URL=https://cpd-cpd-instance.apps.sc-fin-cp4d.pok-lb.techzone.ibm.com/orchestrate/cpd-instance/instances/1788354889870993 \
  ./orchestrate/setup_orchestrate.sh
```

What happens:
1. `orchestrate env add -n nomos -u $WXO_URL --type cpd`. If `nomos` already
   exists, it asks `Would you like to update the environment 'nomos'? (Y/n)`; answer **Y**.
2. `orchestrate env activate nomos` prompts for `CPD Username`, then
   `CPD API key (or leave blank to use password)`.
3. `[WARNING] - Support for CPD clusters is currently an early access preview`. Expected; ignore.
4. With no `WXO_LLM` set, the script prints the model list and exits (code 2).
   On 2026-12-01 the list was:
   ```
   ◆ virtual-model/openai/qwen38-flash-next
   ◆ virtual-model/watsonx/openai/gpt-oss-120b
   ✔ watsonx/openai/gpt-oss-120b          (default)
   ```

If `env add`/`activate` fails on the TLS certificate, add the env yourself
with `--insecure`, then run the script without `WXO_URL`:
`orchestrate env add -n nomos -u <url> --type cpd --insecure`.

### 6.2 Second run: build everything

```bash
WXO_LLM=watsonx/openai/gpt-oss-120b ./orchestrate/setup_orchestrate.sh
```

Leave out `WXO_URL` once the env exists, so it doesn't ask to update it again.
The script, in order:

| Step | Command (simplified) | Expected |
|---|---|---|
| Connection | `orchestrate connections import -f orchestrate/connections/confluent_ksqldb.yaml` | `Successfully created connection 'confluent_ksqldb'`, configs for draft + live |
| Connection values | `orchestrate connections set-credentials -a confluent_ksqldb --env draft\|live -e ksql_url=... -e tls_verify=true` | `Credentials successfully set` ×2 |
| Tools | `orchestrate tools import -k python -f orchestrate/tools/confluent_tools.py -r orchestrate/tools/confluent_requirements.txt -a confluent_ksqldb` | `Tool '<name>' imported successfully` ×6, each listed with `confluent_ksqldb` |
| Knowledge base | `cd orchestrate/knowledge && orchestrate knowledge-bases import -f fraud_policies_kb.yaml` | `✓ Successfully imported knowledge base 'fraud_response_policies': Index refreshed.`, Ready = True, 7 documents |
| Agents | `orchestrate agents import -f <build>/customer_outreach_agent.yaml`, then `.../fraud_analyst_agent.yaml` | `Agent '...' imported successfully` ×2 |

The agent YAMLs keep `llm: __WXO_LLM__` in git. The script substitutes
`WXO_LLM` into temporary copies, so the model is never hard-coded.

Script options (environment variables):

| Var | Default | Use |
|---|---|---|
| `WXO_ENV` | `nomos` | ADK environment name |
| `WXO_URL` | (unset) | (re)add the env as `--type cpd` |
| `WXO_LLM` | (unset → list models and stop) | model id for both agents |
| `KSQL_URLS` | in-cluster service, then the Control Center relay | value written to the connection's `ksql_url` |
| `TLS_VERIFY` | `true` | `true`, `false` or a CA-bundle path |
| `DEPLOY=1` | off | also `orchestrate agents deploy` both agents to live |
| `SKIP_KB=1` | off | skip the KB and strip `knowledge_base` from the agents |

### 6.3 What gets created in Orchestrate

**Connection `confluent_ksqldb`** (key-value, team credentials, draft + live)
- `ksql_url`: comma list, tried in order; the first that answers `/info` is used.
- `tls_verify`: `true` / `false` / CA-bundle path.

**Tools** (`orchestrate/tools/confluent_tools.py`, all bound to the connection)

| Tool | Permission | Does |
|---|---|---|
| `check_confluent_connection` | read | `/info` on the first reachable URL; reports which one worked or why each failed |
| `get_fraud_summary` | read | open/actioned counts by rule and severity, top 5 customers by open alerts |
| `list_fraud_alerts` | read | newest alerts across the 5 alert streams; filters for rule, severity, open only |
| `get_alert` | read | one alert by id, with its evidence |
| `get_customer_context` | read | profile/baseline, trusted devices, last 15 txns and logins, alerts, case actions |
| `record_case_action` | read-write | `INSERT INTO case_actions` → `fraud-copilot.case-actions`; status `recommended`/`approved`/`rejected` |

If the connection has no values, the tools fall back to the same two URLs
hard-coded as `KSQL_URLS` in the file.

**Knowledge base `fraud_response_policies`**: 7 .docx files in
`orchestrate/knowledge/`: escalation and human approval (overrides all
others), one policy per rule, and customer contact.

**Agents**
- `fraud_analyst_agent`: entry point, with the 6 tools, the KB and the
  collaborator `customer_outreach_agent`. Human in the loop: it records
  "recommended" and records "approved"/"rejected" only on the analyst's
  explicit word. It has welcome text and 3 starter prompts for the UI.
- `customer_outreach_agent`: no tools; uses the KB to draft the customer
  SMS/email after `contact_customer` is approved. Drafts only.

### 6.4 Editing the policies

The source of truth is `data-gen/fixtures/policies/*.md`. After editing:

```bash
cd data-gen/fixtures/policies
for f in *.md; do pandoc "$f" -o "../../../orchestrate/knowledge/${f%.md}.docx"; done
cd - && ./orchestrate/setup_orchestrate.sh     # with WXO_LLM set; re-import updates the KB
```

A new file also has to be added to `orchestrate/knowledge/fraud_policies_kb.yaml`.

### 6.5 Changing the Confluent endpoint (no code change)

```bash
for e in draft live; do
  orchestrate connections set-credentials -a confluent_ksqldb --env $e \
    -e ksql_url=<url1>[,<url2>] -e tls_verify=true|false|<ca-path>
done
```

---

## 7. Verify (no UI needed)

```bash
orchestrate chat ask --agent-name fraud_analyst_agent "Is the Confluent connection working?"
```

`chat ask` opens an **interactive** session; type `q` to leave. Keep it open
for multi-turn tests (for example answering "Approved"). Add
`--include-reasoning` to see the tool calls, and `--capture-logs` for tool logs.

`./orchestrate/test_cli.sh` opens this session with the connection question
and prints the other demo prompts to paste.

Pass criteria:
1. The connection question answers "Connected via <url> -> HTTP 200 ...". **Blocked as
   of 2026-12-01: Nomos model backends are down** (see §9). Fallback:
   Developer Edition on the Mac (`WXO_ENV=local KSQL_URLS=$KSQL ./orchestrate/setup_orchestrate.sh`),
   which can reach the Control Center relay over the VPN.
2. "What needs attention right now?" calls `get_fraud_summary` and lists alerts.
3. After `python3 -m demo.trigger_account_takeover`, "Investigate <customer>"
   cites the evidence and the policy, then records a recommendation;
   "Approved" records the approval, and both show in
   `fraud-copilot.case-actions` in Control Center.

---

## 8. Reset / teardown

Confluent (only our objects):

```bash
python3 streaming/ksqldb/apply_ksql.py --url $KSQL --drop
# then delete the fraud-copilot.* topics in Control Center if you want empty topics
```

Orchestrate (reverse order of creation):

```bash
orchestrate agents remove -n fraud_analyst_agent -k native
orchestrate agents remove -n customer_outreach_agent -k native
orchestrate knowledge-bases remove -n fraud_response_policies
for t in check_confluent_connection get_fraud_summary list_fraud_alerts get_alert get_customer_context record_case_action; do
  orchestrate tools remove -n $t; done
orchestrate connections remove --app-id confluent_ksqldb
```

(Check flags with `--help` if the ADK version differs.)

Then rebuild with §5 and §6. Old smoke-test data (`cust_smoketest_01`,
`smoke*` event ids) stays in the topics until you delete them.

---

## 9. Troubleshooting and known gotchas

| Symptom | Cause / fix |
|---|---|
| `No module named 'jsonschema'` / `'common'` | Producer requirements aren't installed (§3). |
| `--sink ksql needs KSQL_URL` | `KSQL_URL` missing from `infra/.env` (§4). |
| `curl` / scripts can't reach Control Center | Not on the IBM VPN; or running from the Cowork VM (blocked, `403 from proxy`). |
| `env add` asks to update `nomos` | The env already exists; answer Y, or leave out `WXO_URL`. |
| `check_confluent_connection` lists errors for every URL | TLS: set `tls_verify` to a CA bundle or `false` (§6.5). Timeouts on every URL: the tool runtime has no network route to Confluent. |
| **`chat ask` stuck at "Waiting for response..."** or `I have encountered an error` | **Diagnosed 2026-12-01: the platform's model backends are down, not our setup.** A bare agent (no tools, KB or collaborators, `orchestrate/diagnose_agent.sh`) hung 4+ min on `watsonx/openai/gpt-oss-120b`; Orchestrate's internal `ibm/granite-3-2-8b-instruct` returned a 500; `virtual-model/openai/qwen38-flash-next` returned an OpenShift "Application is not available" 503 (route up, pods down). Same root cause as the Orchestrate UI not loading. Ask the Nomos admin to check the watsonx.ai inference / model gateway pods. Quick re-test: `time orchestrate chat ask --agent-name diag_bare "Say hello."` |
| Windowed alerts (failed logins, velocity) don't appear | They emit when the window closes and stream time advances, so keep traffic flowing. The trigger script trickles events for 4 min for this reason. |
| A burst splits into two smaller alerts | Tumbling-window boundary; expected, and the same as the Flink version. |
| impossible_travel fires twice | One alert per earlier qualifying login; expected. |
| Failed-login windows never close | Fixed bug (Nov 20): the rule must count over **all** logins (`SUM(CASE ...)`), not pre-filter `success = FALSE`. |

---

## 10. History (how we got here)

| When | What |
|---|---|
| Aug 2026 (Days 1–6) | First build: Confluent Cloud + Flink SQL rules, data generators/producers, FastAPI `alert-api` (SQLite), Orchestrate Developer Edition with `alert_api_tools.py` and `fraud_investigation_agent`; alert-api deployed to Red Hat Developer Sandbox. Branch `local-version-a` (commit `8221418`, Nov 12 snapshot). The Confluent Cloud environment is gone. |
| Nov 18 | Nomos assessed: self-managed CP with ksqlDB (no Flink), internal-only brokers, Software Hub Orchestrate. |
| Nov 20 (Day 7) | Found the Control Center ksqlDB relay; ported the 5 rules to ksqlDB, deployed and smoke-tested all 5; added `--sink ksql` and `reference_loader`. |
| Nov 24 (Day 8) | Dropped alert-api/OpenShift: direct ksqlDB tools (`confluent_tools.py`), human-in-the-loop agent, `case_actions`, account-takeover trigger, `DEMO.md`. |
| Dec 1 (Day 9) | Committed it all on branch `nomos` (`e3a59cb`). The Orchestrate UI is down, so we went CLI-only: key-value connection, 6th tool, policy KB, outreach collaborator agent, starter prompts, `setup_orchestrate.sh`, `test_cli.sh` (`657d46d`). Applied `case_actions` and loaded reference data on Nomos; imported the connection, tools, KB and agents successfully. `chat ask` failed even for a bare agent: Nomos LLM backends down (reported to the admin). |

Older, unused in this version: `services/alert-api`, `infra/openshift`,
`orchestrate/tools/alert_api_tools.py`, `orchestrate/agents/fraud_investigation_agent.yaml`,
`streaming/flink-sql`, `infra/nomos-local` (a local CP stand-in), `docs/nomos-runbook.md`.
