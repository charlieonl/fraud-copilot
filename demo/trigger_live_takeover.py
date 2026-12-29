"""
LIVE demo trigger (Dec 18 trade-show flow): account takeover stopped by a
cross-system IBM Confluent rule before the money leaves.

Jessica Lopez (New York, cust_e43ae54d66b4, acct_2403246a2aec):

  1. The attacker signs in to Jessica's online banking SUCCESSFULLY (stolen
     password + intercepted one-time code) from an "Unrecognized Samsung
     Galaxy S24" (not one of her trusted devices), from the New York area.
        -> new_or_unusual_device (severity low; nothing automatic)
        (same country as her home, so no impossible_travel; no failed logins;
         no card transaction, so no amount_anomaly / high_velocity)
  2. After --pause seconds (default 20), from the same device: an instant
     RTP transfer of $2,450 to a brand-new payee, "Andrei Popescu"
     (rule 08 only fires above $1,000).
        -> rule 08 risky_transfer joins it to step 1 on customer + device
           -> transfer_hold + account_lock written to
              fraud-copilot.case-actions by realtime_policy (~1 s)
  3. Waits for the containment rows and prints how long IBM Confluent took
     (measured on the ksqlDB server's clock, not this laptop's).

Run from the repo root:
    python3 -m demo.trigger_live_takeover               # the live run
    python3 -m demo.trigger_live_takeover --dry-run     # print the statements, send nothing
    python3 -m demo.trigger_live_takeover --pause 10 --no-wait

Uses KSQL_URL from infra/.env (the Control Center ksqlDB relay), like the
other demo scripts. Each run uses a fresh attacker device id, so re-runs
never match an earlier run's login.
"""

from __future__ import annotations

import argparse
import datetime as dt
import os
import sys
import time
import uuid

from streaming.producers.common import _ksql_insert, _ksql_post, load_fixture

CUSTOMER = "cust_e43ae54d66b4"       # Jessica Lopez, New York
ACCOUNT = "acct_2403246a2aec"
AMOUNT = 2450.0
PAYEE_NAME = "Andrei Popescu"
ATTACKER_LOCATION = {"city": "New York", "country": "US"}
ATTACKER_IP = "172.58.114.23"
DEVICE_NAME = "Unrecognized Samsung Galaxy S24"   # friendly name the app reports; flows into the alert evidence
L, P = "fraud-copilot.login-events", "fraud-copilot.payments"


def say(msg: str) -> None:
    print(f"[{dt.datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def _ts(s: str | None) -> dt.datetime | None:
    try:
        return dt.datetime.strptime(s or "", "%Y-%m-%dT%H:%M:%S.%fZ")
    except ValueError:
        return None


def wait_for_containment(url: str, payment_id: str, timeout: float) -> None:
    from demo.check_demo_state import pull  # same pull-query helper as the ready check

    say("Waiting for IBM Confluent's verdict (each check is one round trip through the relay, ~3 s)...")
    end = time.time() + timeout
    while time.time() < end:
        alerts = [a for a in pull(url, f"SELECT * FROM alerts_risky_transfer WHERE `customer_id` = '{CUSTOMER}';")
                  if (a.get("evidence") or {}).get("payment_id") == payment_id]
        if alerts:
            a = alerts[0]
            acts = pull(url, f"SELECT * FROM case_actions WHERE ALERT_ID = '{a['alert_id']}';")
            kinds = {r.get("ACTION_TYPE"): r for r in acts}
            if {"transfer_hold", "account_lock"} <= set(kinds):
                t0 = _ts(a.get("generated_at"))
                t1 = max(filter(None, (_ts(kinds[k].get("RECORDED_AT")) for k in ("transfer_hold", "account_lock"))),
                         default=None)
                took = f" {(t1 - t0).total_seconds():.1f} s after the transfer arrived" if t0 and t1 else ""
                say(f"CONTAINED{took}: transfer HELD + account LOCKED by realtime_policy.")
                say(f"   alert {a['alert_id']} (risky_transfer, high) -> fraud-copilot.case-actions")
                say(f"   ${AMOUNT:,.0f} never left the bank.")
                return
        time.sleep(1)
    say("No containment rows seen yet. Check Control Center: fraud-copilot.alerts.risky-transfer and "
        "fraud-copilot.case-actions; or run python3 -m demo.check_demo_state")


def main() -> None:
    p = argparse.ArgumentParser(description="Live account-takeover trigger (Jessica Lopez).")
    p.add_argument("--pause", type=float, default=20, help="seconds between the login and the transfer (default 20)")
    p.add_argument("--dry-run", action="store_true", help="print the ksqlDB statements, send nothing")
    p.add_argument("--no-wait", action="store_true", help="don't poll for the hold/lock after the transfer")
    p.add_argument("--wait-timeout", type=float, default=45)
    a = p.parse_args()

    url = os.environ.get("KSQL_URL", "")
    if not url and not a.dry_run:
        raise SystemExit("Set KSQL_URL in infra/.env (the Control Center ksqlDB relay).")

    c = next(x for x in load_fixture("customers.json") if x["customer_id"] == CUSTOMER)
    trusted = [d for d in load_fixture("devices.json") if d["customer_id"] == CUSTOMER and d["trusted"]]
    device = "dev_galaxy_s24_" + uuid.uuid4().hex[:6]  # fresh id each run: never trusted, never matches an old run
    assert device not in {d["device_id"] for d in trusted}

    login = {"event_id": str(uuid.uuid4()), "customer_id": CUSTOMER, "device_id": device,
             "ip_address": ATTACKER_IP, "location": ATTACKER_LOCATION,
             "auth_method": "otp", "success": True, "failure_reason": None, "device_name": DEVICE_NAME}
    payment = {"payment_id": "pay_" + uuid.uuid4().hex[:12], "customer_id": CUSTOMER, "account_id": ACCOUNT,
               "amount": AMOUNT, "currency": "USD", "rail": "RTP",
               "payee_id": "payee_" + uuid.uuid4().hex[:8], "payee_name": PAYEE_NAME, "payee_is_new": True,
               "device_id": device, "location": ATTACKER_LOCATION}
    s_login, s_pay = _ksql_insert(L, login, None), _ksql_insert(P, payment, None)

    if a.dry_run:
        print(f"-- {c['name']} ({CUSTOMER}); trusted devices: "
              + ", ".join(f"{d['device_id']} ({d['os']})" for d in trusted))
        print(f"-- step 1: successful login from untrusted device {DEVICE_NAME} ({device})")
        print(s_login)
        print(f"-- step 2 (after {a.pause:g} s): RTP transfer to a new payee")
        print(s_pay)
        return

    say(f"Step 1  Attacker signs in to {c['name']}'s online banking: SUCCESS "
        f"(password + one-time code), {DEVICE_NAME}, {ATTACKER_LOCATION['city']}.")
    _ksql_post(url, [s_login])
    say("        IBM Confluent: new_or_unusual_device (low). Login allowed; nothing automatic.")
    if a.pause > 0:
        say(f"        Attacker adds a payee and sets up a transfer... ({a.pause:g} s)")
        try:
            time.sleep(a.pause)
        except KeyboardInterrupt:
            say("        (pause skipped)")
    say(f"Step 2  Instant (RTP) transfer: ${AMOUNT:,.0f} to NEW payee {PAYEE_NAME}, same device.")
    _ksql_post(url, [s_pay])
    say(f"        Sent payment {payment['payment_id']} -> fraud-copilot.payments")
    if not a.no_wait:
        wait_for_containment(url.rstrip("/"), payment["payment_id"], a.wait_timeout)
    say("Next: ask the fraud agent \"What needs my attention right now?\"")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(130)
