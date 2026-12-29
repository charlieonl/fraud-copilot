"""
Scripted demo trigger: a FALSE POSITIVE, for the live part of the demo.

Sofia Chen (Chicago) is at home. She taps her debit card at her usual
grocery store, then opens the banking app on her own trusted iPhone, which
has a VPN switched on with a Toronto exit. To the rules, that is two
successful logins in two countries within minutes:

    impossible_travel (high)  ->  Confluent places an automatic temporary hold

Everything else is normal: same trusted device on both logins, strong
authentication (OTP), no failed logins, a small purchase in her home city at
a merchant category she always uses. The agent should spot that and
recommend release_hold (policy_impossible_travel: "same trusted device with
strong authentication and nothing else unusual").

Only instant rules are involved, so the hold lands within a second or two;
no trickle traffic is needed.

Run from the repo root:  python3 -m demo.trigger_false_positive [--customer cust_xxx]
"""

from __future__ import annotations

import argparse
import os
import time
import uuid

from streaming.producers.common import _ksql_insert, _ksql_post, load_fixture

DEFAULT_CUSTOMER = "cust_49c870f959dd"  # Sofia Chen, Chicago, trusted iPhone


def ev(**kw):
    return {"event_id": str(uuid.uuid4()), **kw}


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--customer", default=DEFAULT_CUSTOMER)
    a = p.parse_args()
    url = os.environ.get("KSQL_URL")
    if not url:
        raise SystemExit("Set KSQL_URL in infra/.env (the Control Center ksqlDB relay).")

    c = next(x for x in load_fixture("customers.json") if x["customer_id"] == a.customer)
    prof = next(x for x in load_fixture("customer_behavior.json") if x["customer_id"] == a.customer)
    dev = next(d["device_id"] for d in load_fixture("devices.json")
               if d["customer_id"] == a.customer and d["trusted"])
    home, acct = c["home_location"], c["accounts"][0]
    card = acct["cards"][0]["card_id"]
    category = prof["typical_merchant_categories"][0] if "grocery" not in prof["typical_merchant_categories"] else "grocery"
    amount = round(prof["avg_transaction_amount"] * 0.85, 2)
    vpn = {"city": "Toronto", "country": "CA"} if home["country"] != "CA" else {"city": "Chicago", "country": "US"}

    L, T = "fraud-copilot.login-events", "fraud-copilot.transactions"
    home_l = {"city": home["city"], "country": home["country"]}
    _ksql_post(url, [
        _ksql_insert(T, ev(customer_id=a.customer, account_id=acct["account_id"], card_id=card,
                           amount=amount, currency="USD", merchant_id="merch_corner_" + category,
                           merchant_category=category, channel="card_present", device_id=None,
                           location={**home_l, "lat": home["lat"], "lon": home["lon"]}), None),
        _ksql_insert(L, ev(customer_id=a.customer, device_id=dev, ip_address="73.44.18.201",
                           location=home_l, auth_method="otp", success=True, failure_reason=None), None),
    ])
    time.sleep(2)  # keep the two logins in order
    _ksql_post(url, [
        _ksql_insert(L, ev(customer_id=a.customer, device_id=dev, ip_address="149.88.20.67",
                           location=vpn, auth_method="otp", success=True, failure_reason=None), None),
    ])
    print(f"{c['name']} ({home['city']}): ${amount} {category} purchase at home, then her own trusted "
          f"phone logged in via {vpn['city']}, {vpn['country']}. Hold should land within seconds.")


if __name__ == "__main__":
    main()
