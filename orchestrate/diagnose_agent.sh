#!/usr/bin/env bash
# Find which agent feature triggers a call to a model that isn't available.
# Imports 4 throwaway agents with the same LLM, each adding one feature,
# and asks each the connection question once.
#   WXO_LLM=watsonx/openai/gpt-oss-120b ./orchestrate/diagnose_agent.sh
#   ./orchestrate/diagnose_agent.sh cleanup      # remove the diag agents
set -uo pipefail
cd "$(dirname "$0")"
VARIANTS="diag_bare diag_tool diag_kb diag_collab"
if [[ "${1:-}" == cleanup ]]; then
  for a in $VARIANTS; do orchestrate agents remove -n "$a" -k native; done; exit 0
fi
: "${WXO_LLM:?set WXO_LLM, e.g. watsonx/openai/gpt-oss-120b}"
D=$(mktemp -d)
mk() { # name, extra yaml
  cat > "$D/$1.yaml" <<Y
spec_version: v1
kind: native
name: $1
llm: $WXO_LLM
style: default
description: Diagnostic agent ($1). Safe to delete.
instructions: Answer briefly. If asked about the Confluent connection and you have check_confluent_connection, call it.
$2
Y
}
mk diag_bare   "tools: []"
mk diag_tool   "tools: [check_confluent_connection]"
mk diag_kb     $'tools: [check_confluent_connection]\nknowledge_base: [fraud_response_policies]'
mk diag_collab $'tools: [check_confluent_connection]\ncollaborators: [customer_outreach_agent]'
for a in $VARIANTS; do orchestrate agents import -f "$D/$a.yaml" >/dev/null && echo "imported $a"; done
for a in $VARIANTS; do
  printf '\n\033[1m===== %s\033[0m\n' "$a"
    # Streams output live. If it doesn't exit after the answer, type q (or Ctrl-C).
  SECONDS=0
  orchestrate chat ask --agent-name "$a" "Is the Confluent connection working?" --include-reasoning
  echo "($a took ${SECONDS}s)"
done
