"""
Print the demo's state on Nomos for the Dec 18 live takeover: Jessica Lopez's
alerts, payments and case actions, whether rule 08 (risky_transfer) and its
containment queries are running, and anything else in the queue. Use it after
prepare_demo.sh, right before going on, and after the live trigger to confirm
the transfer was held and the account locked.

    python3 -m demo.check_demo_state
"""

from __future__ import annotations

import json
import os
import sys
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
LIVE = "cust_e43ae54d66b4"     # Jessica Lopez, live account takeover (demo/trigger_live_takeover.py)
STREAMS = ["alerts_amount_anomaly", "alerts_high_velocity", "alerts_multiple_failed_logins",
           "alerts_new_or_unusual_device", "alerts_impossible_travel", "alerts_risky_transfer"]
NEEDED_QUERIES = ("FC_AUTO_RISKY_TRANSFER_HOLD", "FC_AUTO_RISKY_TRANSFER_LOCK", "FC_AUTO_RISKY_TRANSFER_CASE")


def ksql_url() -> str:
    url = os.environ.get("KSQL_URL", "")
    env = REPO_ROOT / "infra" / ".env"
    if not url and env.exists():
        for line in env.read_text().splitlines():
            if line.startswith("KSQL_URL="):
                url = line.split("=", 1)[1].strip()
    if not url:
        sys.exit("KSQL_URL not set (infra/.env)")
    return url.rstrip("/")


def _cols(schema: str) -> list[str]:
    cols, depth, buf = [], 0, ""
    for ch in schema + ",":  # split on top-level commas only (STRUCT<...>, MAP<...>)
        depth += (ch == "<") - (ch == ">")
        if ch == "," and depth == 0:
            cols.append(buf.strip().split(" ")[0].strip("`")); buf = ""
        else:
            buf += ch
    return cols


def pull(url: str, sql: str) -> list[dict]:
    """ksqlDB pull query -> rows as dicts. Handles both response shapes: a JSON
    array of {"header"}/{"row"} objects, or newline-delimited
    {"columnNames": [...]} followed by one bare array per row."""
    req = urllib.request.Request(f"{url}/query", method="POST",
                                 data=json.dumps({"ksql": sql, "streamsProperties": {}}).encode(),
                                 headers={"Content-Type": "application/vnd.ksql.v1+json"})
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            body = r.read().decode().strip()
    except urllib.error.HTTPError as e:
        raise SystemExit(f"ksqlDB refused: {sql}\n  {e.read().decode()[:300]}")
    try:
        items = json.loads(body)
        items = items if isinstance(items, list) else [items]
    except json.JSONDecodeError:
        items = [json.loads(l.strip().rstrip(",")) for l in body.splitlines()
                 if l.strip().rstrip(",") not in ("", "[", "]")]
    cols, rows = [], []
    for it in items:
        if isinstance(it, dict) and "header" in it:
            cols = _cols(it["header"]["schema"])
        elif isinstance(it, dict) and "columnNames" in it:
            cols = it["columnNames"]
        elif isinstance(it, dict) and "row" in it:
            rows.append(dict(zip(cols, it["row"]["columns"])))
        elif isinstance(it, list):
            rows.append(dict(zip(cols, it)))
    return rows


def running_queries(url: str) -> list[dict]:
    req = urllib.request.Request(f"{url}/ksql", method="POST",
                                 data=json.dumps({"ksql": "SHOW QUERIES;", "streamsProperties": {}}).encode(),
                                 headers={"Content-Type": "application/vnd.ksql.v1+json"})
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            return json.loads(r.read())[0].get("queries", [])
    except Exception as e:  # noqa: BLE001
        print(f"(couldn't list queries: {e})")
        return []


def main() -> None:
    url = ksql_url()
    n = len(STREAMS)
    with ThreadPoolExecutor(10) as ex:
        res = list(ex.map(lambda s: pull(url, s), [f"SELECT * FROM {s};" for s in STREAMS]
                          + ["SELECT * FROM case_actions;", "SELECT CUSTOMER_ID, NAME FROM customer_profiles_q;",
                             f"SELECT * FROM payments WHERE CUSTOMER_ID = '{LIVE}';"]))
        queries = running_queries(url)
    alerts = [a for rows in res[:n] for a in rows]
    actions, names, payments = res[n], {r["CUSTOMER_ID"]: r["NAME"] for r in res[n + 1]}, res[n + 2]
    by_alert = {}
    for r in actions:
        by_alert.setdefault(r["ALERT_ID"], []).append(f"{r['ACTION_TYPE']}:{r['STATUS']}")

    mine = [a for a in alerts if a.get("customer_id") == LIVE]
    print(f"\n== LIVE CASE: {names.get(LIVE, '?')} ({LIVE}) - {len(mine)} alerts, {len(payments)} payments")
    for a in sorted(mine, key=lambda a: a.get("generated_at") or ""):
        print(f"   {a['generated_at']}  {a['severity']:<6} {a['rule_triggered']:<24} "
              f"{', '.join(by_alert.get(a['alert_id'], [])) or '-'}")
    for pmt in payments:
        print(f"   payment {pmt.get('PAYMENT_ID')}: {pmt.get('CURRENCY')} {pmt.get('AMOUNT')} {pmt.get('RAIL')} "
              f"to {pmt.get('PAYEE_NAME')} (new payee: {pmt.get('PAYEE_IS_NEW')})")
    others = [a for a in alerts if a.get("customer_id") != LIVE]
    print(f"\n== Other alerts in the queue: {len(others)}"
          + ("" if not others else "  (" + ", ".join(sorted({f"{a['rule_triggered']}/{a['severity']}" for a in others})) + ")"))

    qids = {str(q.get("id", "")).upper() for q in queries}
    sinks = {s.upper() for q in queries for s in q.get("sinks", [])}
    rule_ok = "ALERTS_RISKY_TRANSFER" in sinks and all(q in qids for q in NEEDED_QUERIES)
    print("\nReady check (before staging the case):")
    print(f"   [{'x' if rule_ok else ' '}] rule 08 risky_transfer + hold/lock/case queries running")
    print(f"   [{'x' if not mine and not payments else ' '}] {names.get(LIVE, 'Jessica Lopez')} is clean (no alerts, no payments)")
    print(f"   [{'x' if not others else ' '}] nothing else in the queue")

    risky = [a for a in mine if a["rule_triggered"] == "risky_transfer"]
    if mine:
        acts = {x for a in risky for x in by_alert.get(a["alert_id"], [])}
        extra = sorted({a["rule_triggered"] for a in mine} - {"new_or_unusual_device", "risky_transfer"})
        print("\nAfter the live run:")
        print(f"   [{'x' if risky else ' '}] risky_transfer alert raised ({len(risky)})")
        print(f"   [{'x' if 'transfer_hold:executed' in acts else ' '}] transfer held by realtime_policy")
        print(f"   [{'x' if 'account_lock:executed' in acts else ' '}] account locked by realtime_policy")
        print(f"   [{'x' if 'case_opened:executed' in acts else ' '}] high-priority case opened in the analyst queue")
        print(f"   [{'x' if not extra else ' '}] no other rules fired for her" + (f" (also: {', '.join(extra)})" if extra else ""))
        approved = {x for a in mine for x in by_alert.get(a["alert_id"], []) if x.endswith(":approved")}
        if approved or 'customer_notified:executed' in acts:
            print(f"   [{'x' if approved else ' '}] analyst approved ({len(approved)} actions)")
            print(f"   [{'x' if 'customer_notified:executed' in acts else ' '}] verification text logged (customer_notified, simulated SMS)")
        if len(risky) > 1:
            print("   NOTE: more than one risky_transfer alert: reset (prepare_demo.sh) before going on.")


if __name__ == "__main__":
    main()
