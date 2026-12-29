#!/usr/bin/env bash
# Rebuild the whole watsonx Orchestrate side of the demo from the CLI.
# Idempotent: re-running updates everything in place.
#
# Run from your Mac, on the IBM network, with the ADK installed:
#   WXO_LLM=<model from `orchestrate models list`> ./orchestrate/setup_orchestrate.sh
#
# Optional env vars:
#   WXO_ENV      ADK environment name (default: nomos)
#   WXO_URL      instance URL; if set, the env is (re)added as --type cpd
#   KSQL_URLS    comma list the tools try in order (default: in-cluster, then relay)
#   TLS_VERIFY   true | false | <CA bundle path> (default: true)
#   DEPLOY=1     also deploy both agents to live
#   SKIP_KB=1    skip the knowledge base (if KB import isn't available)
set -euo pipefail
cd "$(dirname "$0")"

WXO_ENV=${WXO_ENV:-nomos}
KSQL_URLS=${KSQL_URLS:-http://ksqldb.confluent.svc.cluster.local:8088,https://controlcenter-confluent.apps.sc-fin-cp4d.pok-lb.techzone.ibm.com/api/ksql/ksqldb}
TLS_VERIFY=${TLS_VERIFY:-true}
step() { printf '\n\033[1m== %s\033[0m\n' "$*"; }

command -v orchestrate >/dev/null || { echo "ADK not found: pip install ibm-watsonx-orchestrate"; exit 1; }
orchestrate --version 2>/dev/null || pip show ibm-watsonx-orchestrate 2>/dev/null | grep -i '^version' || true

step "Environment: $WXO_ENV"
if [[ -n "${WXO_URL:-}" ]]; then
  orchestrate env add -n "$WXO_ENV" -u "$WXO_URL" --type cpd || echo "(env exists; continuing)"
fi
orchestrate env activate "$WXO_ENV"
orchestrate env list

if [[ -z "${WXO_LLM:-}" ]]; then
  step "Available models (set WXO_LLM to one of these and re-run)"
  orchestrate models list
  exit 2
fi

step "Connection confluent_ksqldb (key-value: ksql_url, tls_verify)"
orchestrate connections import -f connections/confluent_ksqldb.yaml || echo "(connection exists; continuing)"
for e in draft live; do
  orchestrate connections set-credentials -a confluent_ksqldb --env "$e" \
    -e "ksql_url=$KSQL_URLS" -e "tls_verify=$TLS_VERIFY"
done

step "Python tools (9) bound to the connection"
orchestrate tools import -k python -f tools/confluent_tools.py \
  -r tools/confluent_requirements.txt -a confluent_ksqldb
orchestrate tools list | grep -E 'confluent|fraud|alert|customer|case_action' || true

BUILD=$(mktemp -d)
cp agents/fraud_analyst_agent.yaml agents/customer_outreach_agent.yaml "$BUILD/"
sed -i.bak "s#__WXO_LLM__#${WXO_LLM}#" "$BUILD"/*.yaml && rm -f "$BUILD"/*.bak

if [[ "${SKIP_KB:-0}" != 1 ]]; then
  step "Knowledge base fraud_response_policies (8 policy docs)"
  # Re-import updates the KB in place on ADK versions that support it. If it
  # fails (e.g. "already exists" on older ADKs) don't abort before the agents
  # are re-imported below; say how to force a refresh instead.
  if ! (cd knowledge && orchestrate knowledge-bases import -f fraud_policies_kb.yaml); then
    echo "!! KB import failed (it may already exist and this ADK can't update it)."
    echo "!! To load the new policy_risky_transfer (\$1,000 threshold): "
    echo "!!   orchestrate knowledge-bases remove -n fraud_response_policies && (cd orchestrate/knowledge && orchestrate knowledge-bases import -f fraud_policies_kb.yaml)"
    echo "!! then re-run this script. Continuing with tools/agents..."
  fi
  orchestrate knowledge-bases status --name fraud_response_policies || true
  echo "Verify: in the agent chat ask 'Per the Risky Transfer policy, what amount does a transfer need to exceed?' -> expect \$1,000."
else
  step "Skipping knowledge base; removing it from the agent specs"
  for f in "$BUILD"/*.yaml; do
    python3 - "$f" <<'PY'
import sys, yaml
p = sys.argv[1]; d = yaml.safe_load(open(p)); d.pop("knowledge_base", None)
yaml.safe_dump(d, open(p, "w"), sort_keys=False)
PY
  done
fi

step "Agents (collaborator first, then the analyst agent)"
orchestrate agents import -f "$BUILD/customer_outreach_agent.yaml"
orchestrate agents import -f "$BUILD/fraud_analyst_agent.yaml"
orchestrate agents list | grep -E 'fraud_analyst_agent|customer_outreach_agent' || true

if [[ "${DEPLOY:-0}" == 1 ]]; then
  step "Deploying agents to live"
  orchestrate agents deploy --name customer_outreach_agent
  orchestrate agents deploy --name fraud_analyst_agent
fi

step "Done. Smoke test from the CLI:"
echo "  ./orchestrate/test_cli.sh"
