"""Reserve half-open activation windows and pin routes for every retained overlap."""

import json

from . import bridges, contracts, projection
from .engine import digest, encode, integer, one, require, rows
from .types import name


DDL = """
CREATE TABLE IF NOT EXISTS windows (
    window TEXT PRIMARY KEY, subject TEXT NOT NULL, role TEXT NOT NULL, principal TEXT NOT NULL,
    rev INTEGER NOT NULL, start INTEGER NOT NULL, stop INTEGER NOT NULL, retain INTEGER NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('reserved','active','cancelled')), activated INTEGER,
    receipt TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS window_edges (
    producer_window TEXT REFERENCES windows(window), consumer_window TEXT REFERENCES windows(window),
    p_hash TEXT NOT NULL, c_hash TEXT NOT NULL, plan TEXT NOT NULL, bridge TEXT REFERENCES bridges(bridge),
    approval TEXT, receipt TEXT NOT NULL, PRIMARY KEY(producer_window,consumer_window)
);
CREATE TABLE IF NOT EXISTS deliveries (
    consumer_window TEXT REFERENCES windows(window), sample TEXT REFERENCES wire_samples(sample),
    producer_window TEXT REFERENCES windows(window), tick INTEGER NOT NULL, plan_digest TEXT NOT NULL,
    payload TEXT NOT NULL, origins TEXT NOT NULL, receipt TEXT NOT NULL,
    PRIMARY KEY(consumer_window,sample)
);
CREATE INDEX IF NOT EXISTS window_timeline ON windows(subject,role,state,start,retain);
"""


def get(db, window):
    return one(db, "SELECT * FROM windows WHERE window=?", (name(window),), "unknown_window")


def reserve(db, body, receipt):
    window, role = name(body["window"]), body["role"]
    subject, principal, rev = contracts.identity(body)
    require(role in ("producer", "consumer"), "invalid_role")
    start, stop = integer(body["start"]), integer(body["stop"])
    retain = integer(body.get("retain", stop))
    require(start < stop <= retain and (role == "producer" or stop == retain), "invalid_window")
    require(db.execute("SELECT 1 FROM windows WHERE window=?", (window,)).fetchone() is None, "window_exists")
    overlapping = db.execute("SELECT window FROM windows WHERE subject=? AND role=? AND principal=? "
                             "AND state!='cancelled' AND start<? AND stop>? AND rev=? ORDER BY window",
                             (subject, role, principal, stop, start, rev)).fetchone()
    require(overlapping is None, "duplicate_window_overlap", other=overlapping[0] if overlapping else None)
    db.execute("INSERT INTO windows VALUES (?,?,?,?,?,?,?,?,'reserved',NULL,?)",
               (window, subject, role, principal, rev, start, stop, retain, receipt))
    return {"status": "window_reserved", "window": window}


def cancel(db, body, receipt):
    window = get(db, body["window"])
    require(window["state"] == "reserved", "window_not_reserved")
    db.execute("UPDATE windows SET state='cancelled' WHERE window=?", (window["window"],))
    return {"status": "window_cancelled", "window": window["window"]}


def counterpart_candidates(db, window, now):
    producer = window["role"] == "producer"
    role = "consumer" if producer else "producer"
    return rows(db, "SELECT * FROM windows WHERE subject=? AND role=? AND state='active' "
                "AND start<? AND retain>? AND retain>? ORDER BY start,principal,rev,window",
                (window["subject"], role, window["retain"], window["start"], now))


def build_edge(db, p, c):
    producer, consumer = contracts.lookup(db, "producer", dict(p)), contracts.lookup(db, "consumer", dict(c))
    p_hash, c_hash = producer["fingerprint"], consumer["fingerprint"]
    plan, issues = projection.direct(json.loads(producer["shape"]), json.loads(consumer["shape"]))
    if not issues:
        return (p["window"], c["window"], p_hash, c_hash, encode(plan), None, None), []
    bridge = bridges.route(db, {"subject": p["subject"], "producer": p["principal"], "p_rev": p["rev"],
                               "consumer": c["principal"], "c_rev": c["rev"]})
    if bridge is not None and (bridge["p_hash"], bridge["c_hash"]) == (p_hash, c_hash):
        return (p["window"], c["window"], p_hash, c_hash, bridge["plan"], bridge["bridge"], bridge["approval"]), []
    return None, [{"producer_window": p["window"], "consumer_window": c["window"],
                   "reason": "bridge_shapes_differ" if bridge else "no_compatible_route", "fields": issues}]


def activate(db, body, receipt):
    window = get(db, body["window"])
    tick = integer(body["tick"])
    require(window["state"] == "reserved", "window_not_reserved")
    require(window["start"] <= tick < window["stop"], "outside_activation_window")
    latest = db.execute("SELECT MAX(activated) FROM windows WHERE subject=?", (window["subject"],)).fetchone()[0]
    require(latest is None or latest <= tick, "activation_time_regressed")
    contracts.lookup(db, window["role"], dict(window))
    edges, problems = [], []
    for other in counterpart_candidates(db, window, tick):
        p, c = (window, other) if window["role"] == "producer" else (other, window)
        edge, issues = build_edge(db, p, c)
        if edge is not None:
            edges.append(edge)
        problems.extend(issues)
    require(not problems, "transitive_coverage_gap", blocked_pairs=problems)
    for edge in edges:
        db.execute("INSERT INTO window_edges VALUES (?,?,?,?,?,?,?,?)", (*edge, receipt))
    db.execute("UPDATE windows SET state='active',activated=? WHERE window=?", (tick, window["window"]))
    return {"status": "window_activated", "window": window["window"],
            "routes": [{"producer": edge[0], "consumer": edge[1], "bridge": edge[5]} for edge in edges]}


def deliver(db, body, receipt):
    p, c = get(db, body["producer_window"]), get(db, body["consumer_window"])
    tick = integer(body["tick"])
    require(p["role"] == "producer" and c["role"] == "consumer", "wrong_window_roles")
    require(p["state"] == c["state"] == "active", "inactive_window")
    require(c["activated"] <= tick < c["stop"] and p["activated"] <= tick < p["retain"], "outside_delivery_window")
    sample = one(db, "SELECT * FROM wire_samples WHERE sample=?", (name(body["sample"]),), "unknown_sample")
    require((sample["subject"], sample["producer"], sample["rev"]) == (p["subject"], p["principal"], p["rev"]),
            "wrong_wire_revision")
    require(p["activated"] <= sample["tick"] < p["stop"] and sample["tick"] <= tick, "outside_emission_window")
    edge = one(db, "SELECT * FROM window_edges WHERE producer_window=? AND consumer_window=?",
               (p["window"], c["window"]), "unproven_route")
    if edge["bridge"]:
        bridge = bridges.get(db, edge["bridge"])
        require(bridge["state"] == "approved" and bridge["approval"] == edge["approval"], "pinned_bridge_revoked")
    require(db.execute("SELECT 1 FROM deliveries WHERE consumer_window=? AND sample=?",
                       (c["window"], sample["sample"])).fetchone() is None, "already_delivered")
    plan = json.loads(edge["plan"])
    payload, origins = projection.render(plan, json.loads(sample["payload"]))
    db.execute("INSERT INTO deliveries VALUES (?,?,?,?,?,?,?,?)",
               (c["window"], sample["sample"], p["window"], tick, digest(plan), encode(payload), encode(origins), receipt))
    return {"status": "delivered", "payload": payload, "origins": origins, "bridge": edge["bridge"]}


ACTIONS = {"reserve": reserve, "cancel": cancel, "activate": activate, "deliver": deliver}
