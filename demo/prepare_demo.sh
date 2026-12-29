#!/usr/bin/env bash
# Reset Nomos to a clean, known state for the Dec 18 live account-takeover
# demo (Jessica Lopez). Run 20-30 minutes before going on. Takes ~4 minutes.
#
#   ./demo/prepare_demo.sh            # full reset (asks before deleting)
#   ./demo/prepare_demo.sh --yes      # same, no prompt
#   ./demo/prepare_demo.sh --no-reset # keep data: re-apply rules (idempotent) + ready check
#
# What it does:
#   1. Deletes ALL fraud-copilot.* streams, tables and topics on Nomos
#      (our objects only; the shared cluster is untouched otherwise).
#   2. Recreates the rules (00-06), automatic containment (07) and the
#      risky-transfer rule with transfer hold + account lock (08).
#   3. Reloads the 200 customer profiles (with names) and trusted devices.
#   4. Sends 60 s of normal background traffic (never Jessica), which fires
#      no rules: the topics have data, the alert queue stays empty.
#   5. Prints a ready check. Nothing is staged: the whole story runs live.
set -euo pipefail
cd "$(dirname "$0")/.."

LIVE=cust_e43ae54d66b4   # Jessica Lopez, New York (must stay clean until the live trigger)

KSQL="${KSQL_URL:-$(grep -E '^KSQL_URL=' infra/.env | cut -d= -f2-)}"
[ -n "$KSQL" ] || { echo "KSQL_URL missing from infra/.env"; exit 1; }
curl -sf -m 15 "$KSQL/info" >/dev/null || { echo "Can't reach ksqlDB at $KSQL"; exit 1; }

if [ "${1:-}" != "--no-reset" ]; then
  if [ "${1:-}" != "--yes" ]; then
    read -r -p "This permanently deletes all fraud-copilot.* data on Nomos. Type RESET to continue: " ok
    [ "$ok" = "RESET" ] || { echo "Cancelled."; exit 1; }
  fi
  echo "== 1/5 Reset: dropping our objects and topics"
  python3 streaming/ksqldb/apply_ksql.py --url "$KSQL" --drop --delete-topics
  echo "   waiting 30s for Kafka to finish deleting the topics..."
  sleep 30
fi

echo "== 2/5 Rules, containment (07), risky transfer (08), audit stream"
for i in 1 2 3 4; do
  if python3 streaming/ksqldb/apply_ksql.py --url "$KSQL"; then break; fi
  [ "$i" = 4 ] && { echo "apply_ksql kept failing; see above"; exit 1; }
  echo "   retrying in 20s (topics may still be deleting)..."; sleep 20
done

if [ "${1:-}" != "--no-reset" ]; then
  echo "== 3/5 Reference data"
  python3 -m streaming.producers.reference_loader --sink ksql
  sleep 5

  echo "== 4/5 Normal background traffic (60 s, Jessica excluded)"
  python3 -m demo.background_traffic --seconds 60
  sleep 5
fi

echo "== 5/5 Ready check"
python3 -m demo.check_demo_state

cat <<'EOF2'

Pre-stage the case (~5 min before going on, all off-screen):
  A. python3 -m demo.trigger_live_takeover
  B. Control Center ksqlDB editor (auto.offset.reset = Earliest): run the
     audit query, refresh until the case_opened + transfer_hold + account_lock rows show:
       SELECT RECORDED_AT, ACTION_TYPE, STATUS, ACTOR, NOTES FROM case_actions WHERE ACTION_TYPE IN ('case_opened','transfer_hold','account_lock','keep_account_locked','cancel_transfer','contact_customer','reset_credentials','customer_notified') EMIT CHANGES;
  C. Orchestrate web chat, NEW chat with fraud_analyst_agent: ask
       What needs my attention right now?
     then
       Show me Jessica Lopez's case
     and leave the case brief waiting for approval.
  D. python3 -m demo.check_demo_state   (confirm: held + locked)
  E. On stage the only live step: type "Approved", then refresh Control
     Center to show the approvals + customer_notified in the audit trail.
Do NOT run anything else against Nomos before the demo. For another
rehearsal, run this script again first (it resets Jessica).
EOF2
