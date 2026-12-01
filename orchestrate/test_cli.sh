#!/usr/bin/env bash
# Talk to the agent from the CLI (no UI needed). `orchestrate chat ask`
# opens an interactive session: it asks the first question, then waits for
# more input in the same thread. Type q to leave.
set -uo pipefail
AGENT=${AGENT:-fraud_analyst_agent}
cat <<TXT
Opening an interactive chat with $AGENT. After the first answer, try:
  What needs attention right now?
  Investigate the customer with the most open alerts and recommend what to do.
  Approved
  Draft the customer message.
Type q to quit. Stuck at "Waiting for response..." for 3+ minutes? Ctrl-C and run:
  orchestrate chat ask --agent-name $AGENT "Is the Confluent connection working?" --include-reasoning --capture-logs
TXT
orchestrate chat ask --agent-name "$AGENT" "Is the Confluent connection working?" --include-reasoning "$@"
