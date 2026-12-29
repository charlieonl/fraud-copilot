"""
Bridge Nomos fraud alerts into Confluent Cloud, so the watsonx Orchestrate
Confluent trigger (which only supports Confluent Cloud) can run the
fraud_analyst_agent on every new alert.

    Nomos ksqlDB (6 alert streams) --poll via Control Center relay-->
        this script --produce--> Confluent Cloud topic (default fraud-alerts)
            --> Orchestrate Confluent trigger --> fraud_analyst_agent (auto-triage)

Run from the repo root, on a machine that can reach both (your Mac):

    pip install confluent-kafka            # once
    python3 -m demo.alert_bridge           # Ctrl-C to stop
    python3 -m demo.alert_bridge --dry-run # print alerts, produce nothing

Settings (env vars, or lines in infra/.env):
    KSQL_URL              Nomos ksqlDB via the Control Center relay (already set)
    CC_BOOTSTRAP_SERVERS  Confluent Cloud bootstrap, e.g. pkc-xxxx.us-east-1.aws.confluent.cloud:9092
    CC_API_KEY            Confluent Cloud *Kafka* (cluster) API key
    CC_API_SECRET         ...and its secret
    CC_TOPIC              topic to write (default fraud-alerts; created if missing)

By default only alerts that appear after startup are forwarded, so old test
alerts don't flood the agent. --replay forwards everything already there.
--cooldown N forwards at most one alert per customer every N seconds (the
agent investigates the whole customer anyway, so this cuts duplicate runs).
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
ENV_FILE = REPO_ROOT / "infra" / ".env"

ALERT_STREAMS = [
    "alerts_amount_anomaly",
    "alerts_high_velocity",
    "alerts_multiple_failed_logins",
    "alerts_new_or_unusual_device",
    "alerts_impossible_travel",
    "alerts_risky_transfer",
]
KEEP = ("alert_id", "generated_at", "customer_id", "account_id",
        "rule_triggered", "severity", "related_event_ids", "evidence")


def load_env() -> None:
    try:
        from dotenv import load_dotenv
    except ImportError:
        return
    if ENV_FILE.exists():
        load_dotenv(ENV_FILE)


def pull(ksql_url: str, sql: str) -> list[dict]:
    """ksqlDB pull query -> rows as dicts (handles both response formats)."""
    req = urllib.request.Request(
        f"{ksql_url}/query",
        data=json.dumps({"ksql": sql, "streamsProperties": {}}).encode(),
        headers={"Content-Type": "application/vnd.ksql.v1+json; charset=utf-8"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=30) as r:
        body = r.read().decode().strip()
    try:
        items = json.loads(body)
        if not isinstance(items, list):
            items = [items]
    except json.JSONDecodeError:
        items = [json.loads(line) for line in body.splitlines() if line.strip()]
    cols, rows = None, []
    for it in items:
        if isinstance(it, dict) and "header" in it:
            schema = it["header"].get("schema", "")
            cols = [c.strip().split(" ")[0].strip("`") for c in schema.split(",") if c.strip()]
        elif isinstance(it, dict) and "columnNames" in it:
            cols = it["columnNames"]
        elif isinstance(it, dict) and "row" in it:
            rows.append(it["row"]["columns"])
        elif isinstance(it, list):
            rows.append(it)
        elif isinstance(it, dict) and str(it.get("@type", "")).endswith("error"):
            raise RuntimeError(it.get("message", str(it)))
    cols = cols or []
    return [dict(zip(cols, row)) for row in rows]


def all_alerts(ksql_url: str) -> list[dict]:
    out = []
    for s in ALERT_STREAMS:
        out += [{k: a.get(k) for k in KEEP} for a in pull(ksql_url, f"SELECT * FROM {s};")]
    out.sort(key=lambda a: a.get("generated_at") or "")
    return out


def make_producer(topic: str):
    try:
        from confluent_kafka import Producer
        from confluent_kafka.admin import AdminClient, NewTopic
    except ImportError:
        sys.exit("confluent-kafka is not installed: pip install confluent-kafka")
    missing = [v for v in ("CC_BOOTSTRAP_SERVERS", "CC_API_KEY", "CC_API_SECRET") if not os.environ.get(v)]
    if missing:
        sys.exit(f"Missing {', '.join(missing)} (set them in infra/.env). Or use --dry-run.")
    conf = {
        "bootstrap.servers": os.environ["CC_BOOTSTRAP_SERVERS"],
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": os.environ["CC_API_KEY"],
        "sasl.password": os.environ["CC_API_SECRET"],
    }
    admin = AdminClient(conf)
    if topic not in admin.list_topics(timeout=15).topics:
        print(f"[bridge] creating topic {topic}")
        for f in admin.create_topics([NewTopic(topic, num_partitions=1)]).values():
            try:
                f.result()
            except Exception as e:  # noqa: BLE001 - already exists / no permission: report and go on
                print(f"[bridge] create_topics: {e}")
    return Producer(conf)


def main() -> None:
    load_env()
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--interval", type=float, default=5, help="seconds between polls (default 5)")
    p.add_argument("--replay", action="store_true", help="also forward alerts that existed at startup")
    p.add_argument("--cooldown", type=float, default=0, help="min seconds between alerts forwarded per customer")
    p.add_argument("--dry-run", action="store_true", help="print alerts instead of producing")
    p.add_argument("--topic", default=os.environ.get("CC_TOPIC", "fraud-alerts"))
    args = p.parse_args()

    ksql_url = os.environ.get("KSQL_URL", "").rstrip("/")
    if not ksql_url:
        sys.exit("KSQL_URL is not set (infra/.env).")
    producer = None if args.dry_run else make_producer(args.topic)

    seen: set[str] = set()
    if not args.replay:
        seen = {a["alert_id"] for a in all_alerts(ksql_url)}
        print(f"[bridge] skipping {len(seen)} existing alerts (use --replay to send them)")
    last_sent: dict[str, float] = {}
    sent = 0
    print(f"[bridge] polling {ksql_url} every {args.interval}s -> "
          f"{'stdout (dry run)' if args.dry_run else args.topic}. Ctrl-C to stop.")

    try:
        while True:
            try:
                new = [a for a in all_alerts(ksql_url) if a["alert_id"] not in seen]
            except (urllib.error.URLError, RuntimeError, TimeoutError) as e:
                print(f"[bridge] ksqlDB poll failed, retrying: {e}")
                time.sleep(args.interval)
                continue
            for a in new:
                seen.add(a["alert_id"])
                cust = a.get("customer_id") or ""
                now = time.time()
                if args.cooldown and now - last_sent.get(cust, 0) < args.cooldown:
                    print(f"[bridge] cooldown, not forwarded: {a['rule_triggered']} {cust} {a['alert_id']}")
                    continue
                last_sent[cust] = now
                line = f"{a['generated_at']} {a['severity']:<6} {a['rule_triggered']:<24} {cust} {a['alert_id']}"
                if producer is None:
                    print(f"[dry-run] {line}")
                else:
                    producer.produce(args.topic, key=cust, value=json.dumps(a))
                    producer.poll(0)
                    print(f"[bridge] -> {args.topic}: {line}")
                sent += 1
            if producer is not None:
                producer.flush(10)
            time.sleep(args.interval)
    except KeyboardInterrupt:
        pass
    finally:
        if producer is not None:
            producer.flush(10)
        print(f"\n[bridge] stopped; forwarded {sent} alerts.")


if __name__ == "__main__":
    main()
