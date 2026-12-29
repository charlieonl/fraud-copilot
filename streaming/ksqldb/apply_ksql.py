#!/usr/bin/env python3
"""
Apply (or tear down) the Fraud-Copilot ksqlDB rules against any ksqlDB
server through its REST API. Standard library only, so it runs on a
laptop, in a throwaway pod on OpenShift, or anywhere with Python 3.

Usage:
  # local stack (infra/nomos-local)
  python3 streaming/ksqldb/apply_ksql.py --url http://localhost:8088

  # just the sources, or a single rule
  python3 streaming/ksqldb/apply_ksql.py --url http://localhost:8088 --files 00_sources.sql

  # Nomos, from inside the cluster (see docs/nomos-runbook.md for finding the URL)
  python3 apply_ksql.py --url http://<ksqldb-service>.confluent.svc.cluster.local:8088

  # tear down: stop our queries and drop our streams/tables (topics are kept)
  python3 streaming/ksqldb/apply_ksql.py --url http://localhost:8088 --drop

  # full reset: also delete our fraud-copilot.* topics (data is gone)
  python3 streaming/ksqldb/apply_ksql.py --url http://localhost:8088 --drop --delete-topics

--drop only touches objects defined in these .sql files. It never runs
TERMINATE ALL, because the Nomos ksqlDB cluster is shared.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import urllib.error
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
DEFAULT_FILES = [
    "00_sources.sql",
    "01_amount_anomaly.sql",
    "02_high_velocity.sql",
    "03_multiple_failed_logins.sql",
    "04_new_or_unusual_device.sql",
    "05_impossible_travel.sql",
    "06_case_actions.sql",
    "07_auto_containment.sql",
    "08_risky_transfer.sql",
]
STREAMS_PROPERTIES = {"ksql.streams.auto.offset.reset": "earliest"}
OBJECT_RE = re.compile(
    r"CREATE\s+(STREAM|TABLE)\s+(?:IF\s+NOT\s+EXISTS\s+)?([A-Za-z_][A-Za-z0-9_]*)", re.I
)


def split_statements(sql: str) -> list[str]:
    """Drop full-line `--` comments, then split on semicolons outside quotes."""
    lines = [ln for ln in sql.splitlines() if not ln.strip().startswith("--")]
    text = "\n".join(lines)
    out, buf, in_quote = [], [], False
    for ch in text:
        if ch == "'":
            in_quote = not in_quote
        if ch == ";" and not in_quote:
            stmt = "".join(buf).strip()
            if stmt:
                out.append(stmt + ";")
            buf = []
        else:
            buf.append(ch)
    tail = "".join(buf).strip()
    if tail:
        out.append(tail + ";")
    return out


def post(url: str, statement: str) -> list | dict:
    body = json.dumps({"ksql": statement, "streamsProperties": STREAMS_PROPERTIES}).encode()
    req = urllib.request.Request(
        url.rstrip("/") + "/ksql",
        data=body,
        headers={"Content-Type": "application/vnd.ksql.v1+json; charset=utf-8"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            return json.loads(resp.read())
    except urllib.error.HTTPError as e:
        detail = e.read().decode(errors="replace")
        try:
            detail = json.loads(detail).get("message", detail)
        except Exception:
            pass
        raise RuntimeError(detail) from None


def apply(url: str, files: list[str]) -> None:
    for name in files:
        for stmt in split_statements((HERE / name).read_text()):
            first_line = stmt.splitlines()[0]
            try:
                result = post(url, stmt)
            except RuntimeError as e:
                # INSERT INTO has no IF NOT EXISTS; each one has a fixed
                # QUERY_ID, so "already exists" on a re-run means it's running.
                if first_line.upper().startswith("INSERT INTO") and "already" in str(e).lower():
                    print(f"[skip] {name}: {first_line}  (query already running)")
                    continue
                print(f"[FAIL] {name}: {first_line}\n       {e}", file=sys.stderr)
                sys.exit(1)
            status = ""
            if isinstance(result, list) and result:
                status = (result[0].get("commandStatus") or {}).get("message", "")
            print(f"[ok]   {name}: {first_line}  {status}")


TOPIC_RE = re.compile(r"KAFKA_TOPIC\s*=\s*'([^']+)'", re.I)
QUERY_ID_RE = re.compile(r"QUERY_ID\s*=\s*'([^']+)'", re.I)


def drop(url: str, files: list[str], delete_topics: bool = False) -> None:
    objects = []  # (kind, NAME, topic) in creation order
    for name in files:
        for stmt in split_statements((HERE / name).read_text()):
            m = OBJECT_RE.search(stmt)
            if m:
                t = TOPIC_RE.search(stmt)
                objects.append((m.group(1).upper(), m.group(2).upper(), t.group(1) if t else m.group(2).upper()))
    ours = {obj for _, obj, _ in objects}
    # INSERT INTO queries with a fixed QUERY_ID (07, 08) are terminated by id
    # too: with --files 08_risky_transfer.sql alone, their sink
    # (CASE_ACTIONS_KEYED) isn't in `ours`, but their source is about to be dropped.
    our_query_ids = {m.group(1).upper() for name in files
                     for m in QUERY_ID_RE.finditer((HERE / name).read_text())}

    queries = post(url, "SHOW QUERIES;")[0].get("queries", [])
    for q in queries:
        sinks = {s.upper() for s in q.get("sinks", [])}
        if sinks & ours or str(q.get("id", "")).upper() in our_query_ids:
            post(url, f"TERMINATE {q['id']};")
            print(f"[term] {q['id']} -> {', '.join(sorted(sinks))}")

    # Several objects can share a topic (login_stream/login_stream_b,
    # hv_windows/hv_windows_stream, the 07 views). With --delete-topics, only
    # the LAST object dropped for a topic (the first one created) deletes it.
    first_for_topic = {}
    for kind, obj, topic in objects:
        first_for_topic.setdefault(topic, obj)
    for kind, obj, topic in reversed(objects):
        delete = delete_topics and first_for_topic[topic] == obj and topic.startswith("fraud-copilot.")
        try:
            post(url, f"DROP {kind} IF EXISTS {obj}{' DELETE TOPIC' if delete else ''};")
            print(f"[drop] {kind} {obj}" + (f"  (deleted topic {topic})" if delete else ""))
        except RuntimeError as e:
            print(f"[warn] DROP {kind} {obj}: {e}", file=sys.stderr)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--url", default="http://localhost:8088", help="ksqlDB server URL")
    p.add_argument("--files", nargs="*", default=DEFAULT_FILES, help="which .sql files, in order")
    p.add_argument("--drop", action="store_true", help="terminate our queries and drop our objects")
    p.add_argument("--delete-topics", action="store_true",
                   help="with --drop: also delete our fraud-copilot.* topics (all demo data is lost)")
    args = p.parse_args()

    if args.drop:
        drop(args.url, args.files, args.delete_topics)
    else:
        apply(args.url, args.files)


if __name__ == "__main__":
    main()
