#!/usr/bin/env bash
# Exercise the agent end to end with `orchestrate chat ask` (no UI needed).
#   ./orchestrate/test_cli.sh            connection check only
#   ./orchestrate/test_cli.sh full       full demo conversation (records
#                                        case actions to Kafka!)
set -uo pipefail
AGENT=${AGENT:-fraud_analyst_agent}
ask() { printf '\n\033[1m>>> %s\033[0m\n' "$1"; orchestrate chat ask --agent-name "$AGENT" "$1" --include-reasoning; }

ask "Is the Confluent connection working?"
[[ "${1:-}" == full ]] || exit 0

ask "What needs attention right now?"
ask "Investigate the customer with the most open alerts and recommend what to do."
echo
echo "Multi-turn approval needs the same thread. Re-run the last question"
echo "interactively and answer 'Approved' yourself:"
echo "  orchestrate chat ask --agent-name $AGENT"
