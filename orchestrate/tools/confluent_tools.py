"""
watsonx Orchestrate tools that talk to Confluent (ksqlDB on Nomos) directly.

No alert API, no database: the agent reads fraud alerts and customer
context straight out of Kafka via ksqlDB pull queries, and writes its
recommended / approved actions back into a Kafka topic
(fraud-copilot.case-actions) with ksqlDB INSERT. That topic is the audit
trail you can show in Control Center.

Endpoint settings come from the Orchestrate key-value connection
`confluent_ksqldb` (keys: ksql_url, tls_verify), so switching endpoints is a
CLI command, not a code change:

    orchestrate connections set-credentials -a confluent_ksqldb --env draft \
      -e ksql_url=<url>[,<url2>] -e tls_verify=true|false|<ca-bundle-path>

If the connection has no values, the defaults below are used: the in-cluster
ksqlDB service first, then the Control Center relay (no login).
"""

from __future__ import annotations

import datetime as dt
import json
from concurrent.futures import ThreadPoolExecutor

import requests
from ibm_watsonx_orchestrate.agent_builder.connections import ConnectionType
from ibm_watsonx_orchestrate.agent_builder.tools import ToolPermission, tool

try:  # only available inside the Orchestrate tool runtime
    from ibm_watsonx_orchestrate.run import connections
except Exception:  # noqa: BLE001
    connections = None

APP_ID = "confluent_ksqldb"
_CREDS = [{"app_id": APP_ID, "type": ConnectionType.KEY_VALUE}]

# Defaults, tried in order; the first one that answers is used for the run.
# 1. In-cluster ksqlDB service (as listed in Software Hub): direct, plain HTTP.
# 2. Control Center relay (no login): works wherever the route is reachable.
KSQL_URLS = [
    "http://ksqldb.confluent.svc.cluster.local:8088",
    "https://controlcenter-confluent.apps.sc-fin-cp4d.pok-lb.techzone.ibm.com/api/ksql/ksqldb",
]
_ksql_url: str | None = None
# TechZone routes use a cluster-internal CA. True = verify against the
# system CA bundle; set to a CA-bundle path if verification fails, or to
# False only as a last resort in this demo environment.
TLS_VERIFY = True
TIMEOUT = 30

ALERT_STREAMS = {
    "amount_anomaly": "alerts_amount_anomaly",
    "high_velocity": "alerts_high_velocity",
    "multiple_failed_logins": "alerts_multiple_failed_logins",
    "new_or_unusual_device": "alerts_new_or_unusual_device",
    "impossible_travel": "alerts_impossible_travel",
    "risky_transfer": "alerts_risky_transfer",
}
# Case-resolution actions the agent may recommend and the analyst approves.
# Containment (temporary_hold, verification_text) happens automatically in
# ksqlDB (streaming/ksqldb/07_auto_containment.sql) with status "executed";
# temporary_hold is also listed here so an analyst can hold a low-severity case.
# risky_transfer (08_risky_transfer.sql) contains automatically with
# transfer_hold + account_lock + case_opened (all status "executed", so they
# count as automatic actions, never as recommendations or decisions); its
# resolutions are the last five below.
ACTION_TYPES = {
    "keep_hold", "release_hold", "temporary_hold", "reissue_card",
    "reverse_transactions", "trust_device", "contact_customer",
    "escalate", "no_action",
    "keep_account_locked", "cancel_transfer", "reset_credentials",
    "release_transfer", "unlock_account",
}
RISKY_TRANSFER_RESOLUTION = ("keep_account_locked", "cancel_transfer", "contact_customer", "reset_credentials")
STATUSES = {"recommended", "approved", "rejected"}  # "executed" is reserved for realtime_policy
_HEADERS = {"Content-Type": "application/vnd.ksql.v1+json; charset=utf-8"}


def _settings() -> tuple[list[str], bool | str]:
    """ksqlDB URLs and TLS setting, from the connection if it has values."""
    urls, verify = KSQL_URLS, TLS_VERIFY
    try:
        kv = connections.key_value(APP_ID) if connections else {}
    except Exception:  # noqa: BLE001 - connection not bound/set: use defaults
        kv = {}
    kv = kv or {}
    if kv.get("ksql_url"):
        urls = [u.strip().rstrip("/") for u in str(kv["ksql_url"]).split(",") if u.strip()]
    tv = str(kv.get("tls_verify", "")).strip()
    if tv.lower() in ("false", "0", "no"):
        verify = False
    elif tv.lower() in ("true", "1", "yes"):
        verify = True
    elif tv:
        verify = tv  # path to a CA bundle
    return urls, verify


def _verify() -> bool | str:
    return _settings()[1]


def _base() -> str:
    """Return the first reachable ksqlDB URL (cached)."""
    global _ksql_url
    if _ksql_url:
        return _ksql_url
    errors = []
    urls, verify = _settings()
    for url in urls:
        try:
            r = requests.get(f"{url}/info", timeout=8, verify=verify)
            if r.status_code == 200:
                _ksql_url = url
                return url
            errors.append(f"{url}: HTTP {r.status_code}")
        except Exception as e:  # noqa: BLE001
            errors.append(f"{url}: {type(e).__name__}: {e}")
    raise RuntimeError("No ksqlDB endpoint reachable. " + " | ".join(errors))


def _q(s: str) -> str:
    return "'" + str(s).replace("'", "''") + "'"


def _schema_columns(schema: str) -> list[str]:
    """Column names from a ksqlDB header schema. Splits only on top-level
    commas: STRUCT<...> and MAP<...> types contain commas of their own."""
    cols, depth, buf = [], 0, ""
    for ch in schema + ",":
        if ch == "<":
            depth += 1
        elif ch == ">":
            depth -= 1
        if ch == "," and depth == 0:
            if buf.strip():
                cols.append(buf.strip().split(" ")[0].strip("`"))
            buf = ""
        else:
            buf += ch
    return cols


def _pull(sql: str) -> list[dict]:
    """Run a ksqlDB pull query and return rows as dicts keyed by column name."""
    r = requests.post(f"{_base()}/query", headers=_HEADERS,
                      data=json.dumps({"ksql": sql, "streamsProperties": {}}),
                      timeout=TIMEOUT, verify=_verify())
    if r.status_code != 200:
        raise RuntimeError(f"ksqlDB {r.status_code}: {r.text[:300]}")
    body = r.text.strip()
    cols, rows = None, []
    try:  # format A: one JSON array of {"header":...}/{"row":...} objects
        items = json.loads(body)
        if not isinstance(items, list):
            items = [items]
    except json.JSONDecodeError:  # format B: newline-delimited
        items = [json.loads(line) for line in body.splitlines() if line.strip()]
    for it in items:
        if isinstance(it, dict) and "header" in it:
            cols = _schema_columns(it["header"].get("schema", ""))
        elif isinstance(it, dict) and "columnNames" in it:
            cols = it["columnNames"]
        elif isinstance(it, dict) and "row" in it:
            rows.append(it["row"]["columns"])
        elif isinstance(it, list):
            rows.append(it)
        elif isinstance(it, dict) and it.get("@type", "").endswith("error"):
            raise RuntimeError(it.get("message", str(it)))
    cols = cols or [f"col{i}" for i in range(len(rows[0]) if rows else 0)]
    return [dict(zip(cols, row)) for row in rows]


def _pull_many(sqls: list[str]) -> list[list[dict]]:
    """Run several pull queries in parallel (each is a round trip through the
    Control Center relay, so doing them one by one is what makes tools slow)."""
    _base()  # resolve and cache the endpoint once, before the threads start
    with ThreadPoolExecutor(max_workers=min(10, len(sqls) or 1)) as ex:
        return list(ex.map(_pull, sqls))


def _exec(sql: str) -> None:
    r = requests.post(f"{_base()}/ksql", headers=_HEADERS,
                      data=json.dumps({"ksql": sql, "streamsProperties": {}}),
                      timeout=TIMEOUT, verify=_verify())
    if r.status_code != 200:
        raise RuntimeError(f"ksqlDB {r.status_code}: {r.text[:300]}")


def _clean_alert(a: dict) -> dict:
    keep = ("alert_id", "generated_at", "customer_id", "account_id",
            "rule_triggered", "severity", "related_event_ids", "evidence")
    return {k: a.get(k) for k in keep}


def _all_alerts(where: str = "", streams: list[str] | None = None) -> list[dict]:
    out = []
    for rows in _pull_many([f"SELECT * FROM {s}{where};" for s in (streams or ALERT_STREAMS.values())]):
        out += [_clean_alert(a) for a in rows]
    out.sort(key=lambda a: a.get("generated_at") or "", reverse=True)
    return out


def _case_actions() -> list[dict]:
    try:
        return _pull("SELECT * FROM case_actions;")
    except RuntimeError:
        return []


def _case_states(actions: list[dict]) -> dict[str, dict]:
    """alert_id -> {"case_status", "auto_actions"}.

    case_status: "resolved" (analyst approved or rejected something),
    "awaiting_approval" (agent recommendation pending), "contained" (only
    the automatic real-time step so far), or "new" (no action at all).
    """
    out: dict[str, dict] = {}
    for r in actions:
        st = out.setdefault(r.get("ALERT_ID"), {"statuses": set(), "auto_actions": []})
        status = (r.get("STATUS") or "").lower()
        st["statuses"].add(status)
        if status == "executed":
            st["auto_actions"].append(r.get("ACTION_TYPE"))
    for st in out.values():
        s_ = st.pop("statuses")
        st["case_status"] = ("resolved" if s_ & {"approved", "rejected"} else
                             "awaiting_approval" if "recommended" in s_ else
                             "contained" if "executed" in s_ else "new")
    return out


def _with_state(alerts: list[dict], states: dict[str, dict], actions: list[dict] | None = None) -> list[dict]:
    for a in alerts:
        st = states.get(a.get("alert_id"), {})
        a["case_status"] = st.get("case_status", "new")
        a["auto_actions"] = st.get("auto_actions", [])
    if actions:
        # The analyst decides a customer's case as a whole: once any of their
        # alerts has an approved/rejected decision, every alert of theirs
        # raised before that decision is resolved too.
        cust_of = {a.get("alert_id"): a.get("customer_id") for a in alerts}
        decided_at: dict[str, str] = {}
        for r in actions:
            if (r.get("STATUS") or "").lower() in ("approved", "rejected") and r.get("ALERT_ID") in cust_of:
                c = cust_of[r["ALERT_ID"]]
                decided_at[c] = max(decided_at.get(c, ""), r.get("RECORDED_AT") or "")
        for a in alerts:
            t = decided_at.get(a.get("customer_id"))
            if t and (a.get("generated_at") or "") <= t:
                a["case_status"] = "resolved"
    return alerts


def _last(actions: list[dict], types: tuple[str, ...], statuses: tuple[str, ...]) -> str:
    """Latest RECORDED_AT of matching actions, or "" if none."""
    return max((r.get("RECORDED_AT") or "" for r in actions if r.get("ACTION_TYPE") in types
                and (r.get("STATUS") or "").lower() in statuses), default="")


def _hold_status(actions: list[dict]) -> str:
    """Whether a customer's account is locked / on hold, from their case actions.
    Starts with "LOCKED" or "ON HOLD" while either is in effect."""
    parts = []
    locked = _last(actions, ("account_lock",), ("executed", "approved"))
    if locked and _last(actions, ("unlock_account", "release_hold"), ("approved",)) <= locked:
        since = min(r.get("RECORDED_AT") or "" for r in actions if r.get("ACTION_TYPE") == "account_lock")
        parts.append(f"LOCKED since {since} (online banking locked, sessions signed out)")
    held = _last(actions, ("temporary_hold",), ("executed", "approved"))
    if held and _last(actions, ("release_hold",), ("approved",)) <= held:
        since = min(r.get("RECORDED_AT") or "" for r in actions if r.get("ACTION_TYPE") == "temporary_hold")
        parts.append(f"ON HOLD since {since} (card and online banking)")
    if parts:
        return "; ".join(parts)
    if locked or held:
        return "hold released"
    return "not on hold"


def _held_transfers(alerts: list[dict], actions: list[dict]) -> list[dict]:
    """Payments stopped by risky_transfer, with their current state:
    held (automatic), cancelled or released (analyst-approved)."""
    out = []
    for a in alerts:
        if a.get("rule_triggered") != "risky_transfer":
            continue
        ev = a.get("evidence") or {}
        mine = [r for r in actions if r.get("ALERT_ID") == a.get("alert_id")]
        held_at = _last(mine, ("transfer_hold",), ("executed",))
        state = ("cancelled" if _last(mine, ("cancel_transfer",), ("approved",)) else
                 "released to payee" if _last(mine, ("release_transfer",), ("approved",)) else
                 "HELD (funds have not left the bank)" if held_at else "flagged")
        out.append({"alert_id": a.get("alert_id"), "customer_id": a.get("customer_id"),
                    "payment_id": ev.get("payment_id"), "amount": ev.get("amount"),
                    "currency": ev.get("currency"), "rail": ev.get("rail"),
                    "payee_name": ev.get("payee_name"), "payee_is_new": ev.get("payee_is_new"),
                    "device_id": ev.get("device_id"), "device_name": ev.get("device_name"),
                    "submitted_at": a.get("generated_at"),
                    "held_at": held_at or None, "state": state})
    return out


@tool(expected_credentials=_CREDS, permission=ToolPermission.READ_ONLY)
def check_confluent_connection() -> str:
    """Check that the agent can reach Confluent ksqlDB. Use when another tool fails
    or when the user asks whether the Confluent connection is working.

    Returns:
        The ksqlDB server version and status, or the error encountered.
    """
    try:
        url = _base()
        r = requests.get(f"{url}/info", timeout=TIMEOUT, verify=_verify())
        return f"Connected via {url} -> HTTP {r.status_code}: {r.text[:300]}"
    except Exception as e:  # noqa: BLE001 - surface any network/TLS error to the user
        return str(e)


@tool(expected_credentials=_CREDS, permission=ToolPermission.READ_ONLY)
def get_fraud_summary() -> dict:
    """Get a dashboard-style summary of fraud alerts from Confluent: totals by
    detection rule and severity, case status counts, which customers were
    automatically put on hold or locked by the real-time rules, which
    payments were automatically held before leaving the bank, and the
    customers with the most unresolved alerts.

    Returns:
        A dictionary with total_alerts, by_case_status (new, contained,
        awaiting_approval, resolved), held_transfers (payments stopped by the
        risky_transfer rule, with customer name, amount, payee and state),
        customers_on_hold (held or locked), by_rule and by_severity
        (unresolved alerts), and top_customers (with customer names).
    """
    *alert_rows, actions, profiles = _pull_many([f"SELECT * FROM {s};" for s in ALERT_STREAMS.values()]
                                                + ["SELECT * FROM case_actions;",
                                                   "SELECT CUSTOMER_ID, NAME, CARD_LAST4 FROM customer_profiles_q;"])
    names = {r.get("CUSTOMER_ID"): r.get("NAME") for r in profiles}
    last4 = {r.get("CUSTOMER_ID"): r.get("CARD_LAST4") for r in profiles}
    alerts = [_clean_alert(a) for rows in alert_rows for a in rows]
    alerts.sort(key=lambda a: a.get("generated_at") or "", reverse=True)
    alerts = _with_state(alerts, _case_states(actions), actions)
    open_ = [a for a in alerts if a["case_status"] != "resolved"]
    by_rule: dict[str, int] = {}
    by_sev: dict[str, int] = {}
    by_cust: dict[str, int] = {}
    for a in open_:
        by_rule[a.get("rule_triggered") or "unknown"] = by_rule.get(a.get("rule_triggered") or "unknown", 0) + 1
        by_sev[a.get("severity") or "unknown"] = by_sev.get(a.get("severity") or "unknown", 0) + 1
        by_cust[a.get("customer_id") or "unknown"] = by_cust.get(a.get("customer_id") or "unknown", 0) + 1
    top = sorted(by_cust.items(), key=lambda kv: kv[1], reverse=True)[:5]
    by_status: dict[str, int] = {}
    for a in alerts:
        by_status[a["case_status"]] = by_status.get(a["case_status"], 0) + 1
    ids_by_cust: dict[str, set] = {}
    for a in alerts:
        ids_by_cust.setdefault(a.get("customer_id"), set()).add(a.get("alert_id"))
    unresolved_custs = {a.get("customer_id") for a in open_}
    on_hold = []
    for c, ids in ids_by_cust.items():
        if c not in unresolved_custs:
            continue  # case decided; any remaining hold is the analyst's choice
        hs = _hold_status([r for r in actions if r.get("ALERT_ID") in ids])
        if hs.startswith(("ON HOLD", "LOCKED")):
            on_hold.append({"customer_id": c, "name": names.get(c), "card_last4": last4.get(c), "hold": hs})
    held = _held_transfers(open_, actions)
    for t in held:
        t["name"] = names.get(t.get("customer_id"))
    return {
        "total_alerts": len(alerts),
        "by_case_status": by_status,
        "held_transfers": held,
        "customers_on_hold": on_hold,
        "by_rule": by_rule,
        "by_severity": by_sev,
        "top_customers": [{"customer_id": c, "name": names.get(c), "unresolved_alerts": n} for c, n in top],
    }


@tool(expected_credentials=_CREDS, permission=ToolPermission.READ_ONLY)
def list_fraud_alerts(rule: str = "", severity: str = "", only_open: bool = True, limit: int = 10) -> list[dict]:
    """List the most recent fraud alerts raised by the real-time detection rules
    running in Confluent (ksqlDB), newest first.

    Args:
        rule: Optional rule filter: amount_anomaly, high_velocity,
            multiple_failed_logins, new_or_unusual_device, impossible_travel
            or risky_transfer (a payment to a new payee from an untrusted
            device that just logged in; automatically held + account locked).
        severity: Optional severity filter: low, medium or high.
        only_open: If true, hide alerts whose case the analyst has resolved.
        limit: Maximum number of alerts to return.

    Returns:
        A list of alerts with alert_id, generated_at, customer_id, rule_triggered,
        severity, evidence, case_status (new, contained, awaiting_approval or
        resolved) and auto_actions (what the real-time rules already did).
    """
    streams = {rule: ALERT_STREAMS[rule]} if rule in ALERT_STREAMS else ALERT_STREAMS
    alerts = _all_alerts(streams=list(streams.values()))
    if severity:
        alerts = [a for a in alerts if a.get("severity") == severity]
    acts = _case_actions()
    _with_state(alerts, _case_states(acts), acts)
    if only_open:
        alerts = [a for a in alerts if a["case_status"] != "resolved"]
    alerts.sort(key=lambda a: a.get("generated_at") or "", reverse=True)
    return alerts[: max(1, limit)]


@tool(expected_credentials=_CREDS, permission=ToolPermission.READ_ONLY)
def get_alert(alert_id: str) -> dict:
    """Get one fraud alert with its full evidence.

    Args:
        alert_id: The alert's id (a UUID).

    Returns:
        The alert, or {"error": ...} if no alert has that id.
    """
    hits = _all_alerts(f" WHERE `alert_id` = {_q(alert_id)}")
    return hits[0] if hits else {"error": f"no alert with id {alert_id}"}


@tool(expected_credentials=_CREDS, permission=ToolPermission.READ_ONLY)
def get_customer_context(customer_id: str) -> dict:
    """Get everything Confluent knows about a customer, for investigating an alert:
    their normal spending baseline, trusted devices, recent card transactions,
    logins (each marked trusted or not, with the device's friendly
    DEVICE_NAME when the app reported one) and outgoing payments, any payments
    held by the real-time rules, all their alerts, every case action recorded
    (including the automatic real-time containment), and whether their
    account is currently on hold or locked.

    Args:
        customer_id: The customer's id, e.g. cust_5f560c49f19d.

    Returns:
        A dictionary of the customer's hold_status, held_transfers, profile,
        trusted_devices, recent_logins (with device_trusted), recent_payments,
        recent_transactions, alerts and case_actions.
    """
    cid = _q(customer_id)
    res = _pull_many(
        [f"SELECT * FROM {s} WHERE `customer_id` = {cid};" for s in ALERT_STREAMS.values()]
        + [f"SELECT * FROM txn_stream WHERE CUSTOMER_ID = {cid};",
           f"SELECT * FROM login_stream WHERE CUSTOMER_ID = {cid};",
           "SELECT * FROM case_actions;",
           f"SELECT * FROM customer_profiles_q WHERE CUSTOMER_ID = {cid};",
           f"SELECT * FROM trusted_devices_q WHERE CUSTOMER_ID = {cid};",
           f"SELECT * FROM payments WHERE CUSTOMER_ID = {cid};"])
    n = len(ALERT_STREAMS)
    alerts = sorted((_clean_alert(a) for rows in res[:n] for a in rows),
                    key=lambda a: a.get("generated_at") or "", reverse=True)
    txns, logins, all_actions, profile, devices, payments = res[n:]
    trusted_ids = {d.get("DEVICE_ID") for d in devices}
    for row in logins:
        row["device_trusted"] = row.get("DEVICE_ID") in trusted_ids
    alert_ids = {a["alert_id"] for a in alerts}
    actions = [a for a in all_actions if a.get("ALERT_ID") in alert_ids]
    _with_state(alerts, _case_states(actions), actions)
    actions.sort(key=lambda r: r.get("RECORDED_AT") or "")
    held = _held_transfers(alerts, actions)
    avg = ((profile or [{}])[0] or {}).get("AVG_TRANSACTION_AMOUNT")
    for t in held:  # computed here so the agent never does the arithmetic
        try:
            t["customer_avg_transaction"] = round(float(avg), 2)
            t["multiple_of_avg_transaction"] = round(float(t.get("amount")) / float(avg), 1)
        except (TypeError, ValueError, ZeroDivisionError):
            pass
    return {
        "hold_status": _hold_status(actions),
        "held_transfers": held,
        "profile": (profile or [None])[0],
        "trusted_devices": devices,
        "recent_logins": logins[-15:],
        "recent_payments": payments[-10:],
        "recent_transactions": txns[-15:],
        "alerts": alerts,
        "case_actions": actions,
    }


def _now() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def _insert_actions(rows: list[tuple[str, str, str, str, str]]) -> str:
    """Write (alert_id, action_type, status, actor, notes) rows in ONE request."""
    now = _now()
    _exec(" ".join(
        "INSERT INTO case_actions (ALERT_ID, ACTION_TYPE, STATUS, ACTOR, NOTES, RECORDED_AT) VALUES ("
        f"{_q(a)}, {_q(t)}, {_q(st)}, {_q(actor)}, {_q(n)}, {_q(now)});"
        for a, t, st, actor, n in rows))
    return now


@tool(expected_credentials=_CREDS, permission=ToolPermission.READ_WRITE)
def record_recommendations(alert_id: str, action_types: list[str], notes: str = "") -> str:
    """Record ALL of your recommended resolution actions for a case in one call,
    as status "recommended", on the case's most relevant alert. They are written
    to the Kafka topic fraud-copilot.case-actions (the audit trail) and wait for
    the analyst's decision. Call this once per case, not once per action.

    Args:
        alert_id: The case's most relevant alert (usually the highest-severity one).
        action_types: Every action you recommend, from: keep_hold, release_hold,
            temporary_hold, reissue_card, reverse_transactions, trust_device,
            contact_customer, escalate, no_action, and for a held transfer
            (risky_transfer): keep_account_locked, cancel_transfer,
            reset_credentials, release_transfer, unlock_account.
        notes: Short justification citing the evidence and the policy applied.

    Returns:
        Confirmation of what was written to Kafka.
    """
    bad = [t for t in action_types if t not in ACTION_TYPES]
    if bad or not action_types:
        return f"Invalid or empty action_types {bad or action_types}; use {sorted(ACTION_TYPES)}"
    now = _insert_actions([(alert_id, t, "recommended", "fraud_analyst_agent", notes) for t in action_types])
    return (f"Recorded {len(action_types)} recommended actions ({', '.join(action_types)}) on alert "
            f"{alert_id} in Kafka topic fraud-copilot.case-actions at {now}. Awaiting the analyst's decision.")


# --- Simulated SMS gateway ---------------------------------------------------
# DEMO STUB: in production this calls the bank's SMS provider (e.g. via an
# Orchestrate connection to the provider's API). Here nothing is sent: the
# exact message text is written to the audit topic as a `customer_notified`
# case action (status executed, actor sms_gateway_sim), so the demo can show
# what the customer would receive. Triggered by decide_case when the analyst
# approves contact_customer.
SMS_ACTOR = "sms_gateway_sim"
BANK_NAME = "Beacon Financial"


def _money(amount: str | None) -> str:
    try:
        v = float(amount or "")
    except ValueError:
        return ""
    return f"${v:,.0f}" if v == int(v) else f"${v:,.2f}"


def _verification_text(transfer: dict | None) -> str:
    if transfer and _money(transfer.get("amount")):
        return (f"{BANK_NAME}: we stopped a {_money(transfer.get('amount'))} transfer from your account and "
                "locked it to keep you safe. Please call us at the number on the back of your card. "
                "We will never ask for your password.")
    return (f"{BANK_NAME}: we noticed unusual activity and paused your account to keep you safe. Please call "
            "us at the number on the back of your card. We will never ask for your password.")


def _send_verification_sms(customer_id: str, alert_ids: set, actions: list[dict]) -> dict:
    """Stub SMS send to the verified phone on file; logs customer_notified."""
    cid = _q(customer_id)
    alerts_rows, profile = _pull_many([f"SELECT * FROM alerts_risky_transfer WHERE `customer_id` = {cid};",
                                       f"SELECT * FROM customer_profiles_q WHERE CUSTOMER_ID = {cid};"])
    transfers = _held_transfers([_clean_alert(a) for a in alerts_rows], actions)
    transfers.sort(key=lambda t: t.get("submitted_at") or "")
    transfer = transfers[-1] if transfers else None
    last4 = ((profile or [{}])[0] or {}).get("PHONE_LAST4")
    to = f"verified phone ending {last4}" if last4 else "verified phone on file"
    text = _verification_text(transfer)
    target = (transfer or {}).get("alert_id") or sorted(alert_ids)[0]
    _insert_actions([(target, "customer_notified", "executed", SMS_ACTOR,
                      f"Verification SMS sent to {to} (simulated gateway): \"{text}\"")])
    return {"summary": f"Verification text sent to the {to} and logged (customer_notified): \"{text}\"",
            "phone_last4": last4, "transfer": transfer, "text": text}


@tool(expected_credentials=_CREDS, permission=ToolPermission.READ_WRITE)
def decide_case(customer_id: str, decision: str, action_types: list[str] | None = None, notes: str = "") -> dict:
    """Record the human analyst's decision on a customer's pending recommendations,
    in one call. Use ONLY after the analyst has explicitly approved or rejected
    them in this conversation; never on your own.

    Args:
        customer_id: The customer whose case is being decided.
        decision: "approved" or "rejected".
        action_types: Which pending actions the decision applies to. Leave empty
            to apply it to every pending recommendation for this customer. For a
            split decision, call once with "approved" and the approved actions,
            and once with "rejected" and the rest.
        notes: Optional note from the analyst.

    Returns:
        {"reply": the exact text to show the analyst (relay it verbatim),
         "details": what was written}. If contact_customer was approved, the
        verification text is also sent to the customer's verified phone
        (simulated SMS gateway) and logged as customer_notified.
    """
    if decision not in ("approved", "rejected"):
        return {"reply": 'decision must be "approved" or "rejected"', "details": ""}
    customer_id = _resolve_customer(customer_id)
    cid = _q(customer_id)
    *alert_rows, actions = _pull_many([f"SELECT `alert_id`, `generated_at` FROM {s} WHERE `customer_id` = {cid};"
                                        for s in ALERT_STREAMS.values()] + ["SELECT * FROM case_actions;"])
    ids = {r.get("alert_id") for rows in alert_rows for r in rows}
    mine = [r for r in actions if r.get("ALERT_ID") in ids]
    decided = {(r.get("ALERT_ID"), r.get("ACTION_TYPE")) for r in mine
               if (r.get("STATUS") or "").lower() in ("approved", "rejected")}
    pending = {(r.get("ALERT_ID"), r.get("ACTION_TYPE")) for r in mine
               if (r.get("STATUS") or "").lower() == "recommended"} - decided
    if not pending and decision == "approved":
        # Stage safety net: "Approved" on a held-transfer case whose
        # recommendations were never recorded (agent skipped the step, or a
        # new chat). Record the Risky Transfer policy's four standard
        # recommendations on the newest undecided risky_transfer alert, then
        # approve them below. The normal path (pending exists) is unchanged.
        risky = sorted((r for r in alert_rows[list(ALERT_STREAMS).index("risky_transfer")]
                        if r.get("alert_id") not in {a for a, _ in decided}),
                       key=lambda r: r.get("generated_at") or "")
        if risky:
            rid = risky[-1].get("alert_id")
            rows = [(rid, t, "recommended", "fraud_analyst_agent",
                     "Risky Transfer policy: account takeover; standard resolution.")
                    for t in RISKY_TRANSFER_RESOLUTION]
            _insert_actions(rows)
            mine += [{"ALERT_ID": rid, "ACTION_TYPE": t, "STATUS": "recommended"} for t in RISKY_TRANSFER_RESOLUTION]
            pending = {(rid, t) for t in RISKY_TRANSFER_RESOLUTION}
    if action_types:
        pending = {p for p in pending if p[1] in action_types}
    if not pending:
        msg = f"No pending recommendations for {customer_id}" + (f" matching {action_types}" if action_types else "") + "."
        return {"reply": msg, "details": msg}
    now = _insert_actions([(a, t, decision, "analyst", notes) for a, t in sorted(pending)])
    types = {t for _, t in pending}
    out = (f"Recorded {decision} for {len(pending)} actions ({', '.join(sorted(types))}) "
           f"for {customer_id} in Kafka topic fraud-copilot.case-actions at {now}.")
    sms = None
    if decision == "approved" and "contact_customer" in types:
        try:
            sms = _send_verification_sms(customer_id, ids, mine)
            out += " " + sms["summary"]
        except Exception as e:  # noqa: BLE001 - the decision is recorded either way
            out += f" (Verification text NOT sent: {e})"
    return {"reply": _decision_reply(customer_id, decision, types, sms), "details": out}


def _decision_reply(customer_id: str, decision: str, types: set, sms: dict | None) -> str:
    """Fixed post-decision text, identical every run."""
    foot = "> Every action is recorded in the IBM Confluent audit trail (`fraud-copilot.case-actions`)."
    if decision == "rejected":
        return ("### Recorded: recommendations rejected\n"
                f"No action was taken; {len(types)} recommended action{'s' if len(types) != 1 else ''} marked rejected.\n"
                + foot)
    if set(RISKY_TRANSFER_RESOLUTION) <= types:
        prof = (_pull(f"SELECT NAME, PHONE_LAST4 FROM customer_profiles_q WHERE CUSTOMER_ID = {_q(customer_id)};") or [{}])[0]
        first = (prof.get("NAME") or "the customer").split()[0]
        transfer = (sms or {}).get("transfer") or {}
        amount, payee = _money(transfer.get("amount")) or "The held transfer", transfer.get("payee_name") or "the new payee"
        last4 = (sms or {}).get("phone_last4") or prof.get("PHONE_LAST4")
        text_row = (f"| Text {first} | Verification text sent to phone ending {last4} | Sent |" if sms
                    else f"| Text {first} | Could not be sent; contact {first} manually | Failed |")
        return "\n".join([
            "### Done: acting on your approval",
            "| Action | Result | Status |",
            "|---|---|---|",
            f"| Cancel transfer | {amount} to {payee} cancelled | Completed |",
            f"| Keep account locked | {first}'s account stays locked | Completed |",
            "| Reset credentials | Credential reset queued | Queued |",
            text_row,
            "",
            foot])
    rows = [f"| {ACTION_LABELS.get(t, t.replace('_', ' '))} | Approved | Completed |" for t in sorted(types)]
    return "\n".join(["### Done: acting on your approval", "| Action | Result | Status |", "|---|---|---|"]
                     + rows + ["", foot])


# --- Fixed-format replies ------------------------------------------------------
# The three demo moments (queue, case brief, approval) are rendered here, in
# code, so the agent relays the same text every run instead of composing it.

ACTION_LABELS = {
    "keep_account_locked": "Kept the account locked", "cancel_transfer": "Cancelled the transfer",
    "contact_customer": "Contacted the customer", "reset_credentials": "Queued a credential reset",
    "keep_hold": "Kept the hold in place", "release_hold": "Released the hold",
    "temporary_hold": "Placed a temporary hold", "reissue_card": "Reissued the card",
    "reverse_transactions": "Reversed the fraudulent charges", "trust_device": "Trusted the device",
    "escalate": "Escalated to fraud operations", "no_action": "Closed with no further action",
    "release_transfer": "Released the transfer", "unlock_account": "Unlocked the account",
}
# Times in replies are shown in this zone (the presenter's clock), as HH:MM:SS.
DISPLAY_TZ = "America/Chicago"
_SEV_RANK = {"high": 3, "medium": 2, "low": 1}


def _ts(s: str | None) -> dt.datetime | None:
    try:
        return dt.datetime.strptime(s or "", "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=dt.timezone.utc)
    except ValueError:
        return None


def _clock(s: str | None) -> str:
    t = _ts(s)
    if not t:
        return "--:--:--"
    try:
        from zoneinfo import ZoneInfo
        t = t.astimezone(ZoneInfo(DISPLAY_TZ))
    except Exception:  # noqa: BLE001 - no tz database in the runtime: US Central standard time
        t = t.astimezone(dt.timezone(dt.timedelta(hours=-6)))
    return t.strftime("%H:%M:%S")


def _device_label(d: dict) -> str:
    os_ = (d.get("OS") or "").strip()
    low = os_.lower()
    if low.startswith("ios"):
        return "iPhone"
    if low.startswith("ipados"):
        return "iPad"
    if low.startswith("macos"):
        return "Mac"
    if low.startswith("windows"):
        return "Windows PC"
    return os_ or (d.get("DEVICE_TYPE") or "device")


def _resolve_customer(customer: str) -> str:
    """Accept a customer id or a (partial) name; return the customer id."""
    c = (customer or "").strip()
    if not c or c.startswith("cust_"):
        return c
    rows = _pull("SELECT CUSTOMER_ID, NAME FROM customer_profiles_q;")
    exact = [r for r in rows if (r.get("NAME") or "").lower() == c.lower()]
    part = exact or [r for r in rows if c.lower() in (r.get("NAME") or "").lower()]
    return part[0]["CUSTOMER_ID"] if part else c


_AUTO_LABELS = (("transfer_hold", "Transfer held"), ("account_lock", "account locked"),
                ("case_opened", "case opened"), ("temporary_hold", "card and online banking on hold"),
                ("verification_text", "verification text sent"))


def _auto_summary(actions: list[dict], alert_id: str) -> tuple[str, str]:
    """('Transfer held, account locked, case opened', '0.3 s') for one alert."""
    mine = [r for r in actions if r.get("ALERT_ID") == alert_id and (r.get("STATUS") or "").lower() == "executed"
            and (r.get("ACTOR") in (None, "", "realtime_policy"))]
    kinds = {r.get("ACTION_TYPE") for r in mine}
    parts = [lbl for k, lbl in _AUTO_LABELS if k in kinds]
    text = ", ".join(parts)
    return (text[:1].upper() + text[1:]) if text else "", ""


def _took(alert: dict, actions: list[dict]) -> str:
    t0 = _ts(alert.get("generated_at"))
    ts = [_ts(r.get("RECORDED_AT")) for r in actions if r.get("ALERT_ID") == alert.get("alert_id")
          and r.get("ACTION_TYPE") in ("transfer_hold", "account_lock") and (r.get("STATUS") or "").lower() == "executed"]
    ts = [x for x in ts if x]
    return f"{(max(ts) - t0).total_seconds():.1f} s" if t0 and ts else ""


@tool(expected_credentials=_CREDS, permission=ToolPermission.READ_ONLY)
def get_attention_queue() -> dict:
    """What needs the analyst's attention right now, as ready-to-show text.
    Use for "What needs my attention right now?" and similar.

    Returns:
        {"reply": exact text to show the analyst (relay it verbatim),
         "cases": the open cases behind it, with customer_id and name}.
    """
    *alert_rows, actions, profiles = _pull_many([f"SELECT * FROM {s};" for s in ALERT_STREAMS.values()]
                                                + ["SELECT * FROM case_actions;",
                                                   "SELECT CUSTOMER_ID, NAME FROM customer_profiles_q;"])
    names = {r.get("CUSTOMER_ID"): r.get("NAME") for r in profiles}
    alerts = [_clean_alert(a) for rows in alert_rows for a in rows]
    alerts = _with_state(alerts, _case_states(actions), actions)
    open_ = [a for a in alerts if a["case_status"] != "resolved"]
    by_cust: dict[str, list[dict]] = {}
    for a in open_:
        by_cust.setdefault(a.get("customer_id"), []).append(a)
    cases, low_only = [], 0
    for c, al in by_cust.items():
        sev = max((a.get("severity") or "low" for a in al), key=lambda x: _SEV_RANK.get(x, 0))
        ids = {a.get("alert_id") for a in al}
        hold = _hold_status([r for r in actions if r.get("ALERT_ID") in ids])
        if sev == "low" and not hold.startswith(("ON HOLD", "LOCKED")):
            low_only += 1
            continue
        risky = sorted((a for a in al if a.get("rule_triggered") == "risky_transfer"),
                       key=lambda a: a.get("generated_at") or "")
        if risky:
            ev = risky[-1].get("evidence") or {}
            what = f"{_money(ev.get('amount'))} instant transfer to a new payee from an unrecognized device"
            auto, _ = _auto_summary(actions, risky[-1].get("alert_id"))
            took = _took(risky[-1], actions)
            auto = f"{auto} ({took})" if auto and took else (auto or "None")
        else:
            what = ", ".join(sorted({(a.get("rule_triggered") or "alert").replace("_", " ") for a in al}))
            what = what[:1].upper() + what[1:]
            auto = ("Account locked" if "LOCKED" in hold else
                    "Card and online banking on hold" if hold.startswith("ON HOLD") else "None")
        status = "Awaiting your decision" if any(a["case_status"] == "awaiting_approval" for a in al) or risky else "New"
        if risky:
            status = "Awaiting your decision"
        name = names.get(c) or c
        cases.append({"customer_id": c, "name": name, "severity": sev,
                      "row": f"| **{sev.upper()}** | {name} | {what} | {auto} | {status} |",
                      "latest": max(a.get("generated_at") or "" for a in al)})
    cases.sort(key=lambda x: (-_SEV_RANK.get(x["severity"], 0), x["latest"]))
    if not cases:
        reply = "### Fraud queue: nothing needs your decision right now"
        if low_only:
            reply += f"\n{low_only} low-severity alert{'s' if low_only != 1 else ''} in the queue; no action needed."
    else:
        n = len(cases)
        reply = "\n".join(
            [f"### Fraud queue: {n} case{'s need' if n != 1 else ' needs'} your decision",
             "| Priority | Customer | What happened | Automatic response | Status |",
             "|---|---|---|---|---|"] + [x["row"] for x in cases])
        if low_only:
            reply += f"\n\n{low_only} low-severity alert{'s' if low_only != 1 else ''} also in the queue; no action needed."
        reply += f"\n\nAsk **Show me {cases[0]['name']}'s case** to review it."
    for x in cases:
        x.pop("row"), x.pop("latest")
    return {"reply": reply, "cases": cases}


@tool(expected_credentials=_CREDS, permission=ToolPermission.READ_WRITE)
def get_case_brief(customer: str = "") -> dict:
    """The case brief for a held transfer (rule risky_transfer), as ready-to-show
    text, and records the four standard recommendations so the analyst can
    simply reply "Approved". Use for "Show me <name>'s case", "What happened
    with <name>'s held transfer?", "work the case for <name>" and similar.

    Args:
        customer: The customer's name (e.g. "Jessica Lopez") or id. Leave empty
            for the most recent held transfer.

    Returns:
        {"reply": exact text to show the analyst (relay it verbatim),
         "customer_id": the customer, for decide_case}. If the customer has
        no held transfer, reply is empty and you should use get_customer_context.
    """
    cid_ = _resolve_customer(customer)
    if not cid_:
        risky = _pull("SELECT * FROM alerts_risky_transfer;")
        risky.sort(key=lambda a: a.get("generated_at") or "")
        if not risky:
            return {"reply": "", "customer_id": "", "note": "No held transfers found."}
        cid_ = risky[-1].get("customer_id")
    cid = _q(cid_)
    res = _pull_many([f"SELECT * FROM {s} WHERE `customer_id` = {cid};" for s in ALERT_STREAMS.values()]
                     + ["SELECT * FROM case_actions;",
                        f"SELECT * FROM customer_profiles_q WHERE CUSTOMER_ID = {cid};",
                        f"SELECT * FROM trusted_devices_q WHERE CUSTOMER_ID = {cid};"])
    n = len(ALERT_STREAMS)
    alerts = [_clean_alert(a) for rows in res[:n] for a in rows]
    all_actions, profile, devices = res[n:]
    prof = (profile or [{}])[0] or {}
    ids = {a["alert_id"] for a in alerts}
    actions = [r for r in all_actions if r.get("ALERT_ID") in ids]
    risky = sorted((a for a in alerts if a.get("rule_triggered") == "risky_transfer"),
                   key=lambda a: a.get("generated_at") or "")
    if not risky:
        return {"reply": "", "customer_id": cid_, "note": "No held transfer for this customer; use get_customer_context."}
    r = risky[-1]
    ev = r.get("evidence") or {}
    t = _held_transfers([r], actions)[0]
    login = next((a for a in alerts if a.get("alert_id") == ev.get("new_device_alert_id")), None) or next(
        (a for a in sorted(alerts, key=lambda a: a.get("generated_at") or "", reverse=True)
         if a.get("rule_triggered") == "new_or_unusual_device"), {})
    lev = login.get("evidence") or {}
    name = prof.get("NAME") or cid_
    first = name.split()[0]
    t_login, t_pay = _ts(login.get("generated_at")), _ts(r.get("generated_at"))
    took = _took(r, actions) or "about 1 s"
    apart = (f"{round((t_pay - t_login).total_seconds())} s" if t_pay and t_login
             else f"{ev.get('seconds_since_new_device_login', '?')} s")
    amount, payee, rail = _money(ev.get("amount")), ev.get("payee_name") or "a new payee", ev.get("rail") or "RTP"
    avg = prof.get("AVG_TRANSACTION_AMOUNT")
    try:
        normal_amt, this_amt = f"${float(avg):,.2f} average", f"{amount} (**{float(ev.get('amount')) / float(avg):.1f}×**)"
    except (TypeError, ValueError, ZeroDivisionError):
        normal_amt, this_amt = "Not available", amount
    auth = {"otp": "password + one-time code", "biometric": "biometric",
            "password": "password only"}.get(lev.get("auth_method") or "", lev.get("auth_method") or "unknown method")
    device = lev.get("device_name") or ev.get("device_name") or ev.get("device_id") or "an unrecognized device"
    city = lev.get("city") or "unknown location"
    trusted = ", ".join(_device_label(d) for d in devices) or "none on file"
    last4 = prof.get("PHONE_LAST4")
    phone = f"her verified phone (ending {last4})" if last4 else "her verified phone on file"
    auto, _ = _auto_summary(actions, r["alert_id"])
    auto = (auto.replace("case opened", "high-priority case opened") if auto else "Transfer flagged")
    reply = "\n".join([
        f"### Case: {name} · account takeover (high confidence)",
        f"> Contained automatically by IBM Confluent **{took}** after the transfer arrived. "
        f"The {amount} has not left the bank." if t["held_at"] else
        "> Flagged by IBM Confluent; the transfer is not yet confirmed as held.",
        "",
        "#### Timeline",
        "| Time | Event | Source |",
        "|---|---|---|",
        f"| {_clock(login.get('generated_at'))} | Sign-in from {device}, {city} ({auth}) | Digital banking |",
        f"| {_clock(r.get('generated_at'))} | {amount} instant transfer ({rail}) to new payee {payee} | Payments |",
        f"| {_clock(t['held_at'] or r.get('generated_at'))} | {auto} | IBM Confluent |",
        "",
        "#### Evidence",
        f"| Signal | {first}'s normal | This session |",
        "|---|---|---|",
        f"| Device | Trusted {trusted} | {device} |",
        f"| Payee | Existing payees | New payee: {payee} |",
        f"| Amount | {normal_amt} | {this_amt} |",
        f"| Timing | – | Transfer {apart} after the new-device sign-in |",
        "",
        "#### Recommended actions",
        "| # | Action | What it does | System |",
        "|---|---|---|---|",
        f"| 1 | Keep account locked | Blocks sign-ins and ends sessions until {first} is verified | Digital banking |",
        f"| 2 | Cancel transfer | Stops the held {amount}; nothing is sent to {payee} | Payment hub |",
        f"| 3 | Text {first} | Verification text to {phone} | SMS gateway |",
        "| 4 | Reset credentials | Forces a new password and one-time-code enrollment | Identity |",
        "",
        "Policy: Risky transfer (new device + new payee + over $1,000 within 15 minutes).",
        "",
        "Reply **Approved** to carry out all four.",
    ])
    # Record the four recommendations once, so "Approved" always has pending items.
    have = {(x.get("ACTION_TYPE"), (x.get("STATUS") or "").lower()) for x in actions if x.get("ALERT_ID") == r["alert_id"]}
    decided = any(s_ in ("approved", "rejected") for _, s_ in have)
    if not decided and not all((a_, "recommended") in have for a_ in RISKY_TRANSFER_RESOLUTION):
        missing = [a_ for a_ in RISKY_TRANSFER_RESOLUTION if (a_, "recommended") not in have]
        _insert_actions([(r["alert_id"], a_, "recommended", "fraud_analyst_agent",
                          "Risky Transfer policy: account takeover (new device + new payee + instant payment); "
                          "standard resolution.") for a_ in missing])
    if decided:
        reply = reply.replace("Reply **Approved** to carry out all four.", "This case has already been decided.")
    return {"reply": reply, "customer_id": cid_}
