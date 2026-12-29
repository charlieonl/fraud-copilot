"""
Normal background traffic for the demo: logins on each customer's own
trusted device in their home city, and small everyday card purchases.
Nothing here should fire a rule, so the alert queue stays clean while the
topics in Control Center visibly keep moving.

Jessica Lopez (the live takeover victim) is always excluded, so she stays
clean for demo/trigger_live_takeover.py.

    python3 -m demo.background_traffic                    # 2 minutes
    python3 -m demo.background_traffic --seconds 900      # during the demo, in a spare terminal
"""

from __future__ import annotations

import argparse
import os
import random
import time
import uuid

from streaming.producers.common import _ksql_insert, _ksql_post, load_fixture

ALWAYS_EXCLUDE = {"cust_e43ae54d66b4"}  # Jessica Lopez


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--seconds", type=int, default=120)
    p.add_argument("--interval", type=float, default=5, help="seconds between batches")
    p.add_argument("--exclude", nargs="*", default=[], help="more customers to keep out")
    a = p.parse_args()
    url = os.environ.get("KSQL_URL")
    if not url:
        raise SystemExit("Set KSQL_URL in infra/.env (the Control Center ksqlDB relay).")

    customers = {c["customer_id"]: c for c in load_fixture("customers.json")}
    profiles = {b["customer_id"]: b for b in load_fixture("customer_behavior.json")}
    trusted: dict = {}
    for d in load_fixture("devices.json"):
        if d["trusted"]:
            trusted.setdefault(d["customer_id"], d["device_id"])
    excluded = ALWAYS_EXCLUDE | set(a.exclude)
    pool = [c for c in profiles if c in trusted and c in customers and c not in excluded]
    L, T = "fraud-copilot.login-events", "fraud-copilot.transactions"

    sent, end = 0, time.time() + a.seconds
    print(f"Background traffic for {a.seconds}s across {len(pool)} customers (excluding {sorted(excluded)})")
    while time.time() < end:
        o = customers[random.choice(pool)]
        h = o["home_location"]
        loc = {"city": h["city"], "country": h["country"]}
        acct = o["accounts"][0]
        # well under 5x the customer's average, so amount_anomaly stays quiet
        amt = round(min(random.uniform(10, 80), profiles[o["customer_id"]]["avg_transaction_amount"]), 2)
        _ksql_post(url, [
            _ksql_insert(L, {"event_id": str(uuid.uuid4()), "customer_id": o["customer_id"],
                             "device_id": trusted[o["customer_id"]], "ip_address": "10.0.0.2", "location": loc,
                             "auth_method": "otp", "success": True, "failure_reason": None}, None),
            _ksql_insert(T, {"event_id": str(uuid.uuid4()), "customer_id": o["customer_id"],
                             "account_id": acct["account_id"], "card_id": acct["cards"][0]["card_id"],
                             "amount": amt, "currency": "USD", "merchant_id": "merch_bg",
                             "merchant_category": "grocery", "channel": "card_present", "device_id": None,
                             "location": {**loc, "lat": h["lat"], "lon": h["lon"]}}, None),
        ])
        sent += 2
        time.sleep(a.interval)
    print(f"Done: {sent} normal events sent.")


if __name__ == "__main__":
    main()
