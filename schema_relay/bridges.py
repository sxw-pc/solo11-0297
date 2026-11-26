"""Approve explicit reconstruction against immutable shape and witness evidence."""

import json

from . import contracts, projection
from .engine import digest, encode, one, require, rows
from .types import name


DDL = """
CREATE TABLE IF NOT EXISTS bridges (
    bridge TEXT PRIMARY KEY, subject TEXT NOT NULL, producer TEXT NOT NULL, p_rev INTEGER NOT NULL,
    consumer TEXT NOT NULL, c_rev INTEGER NOT NULL, p_hash TEXT NOT NULL, c_hash TEXT NOT NULL,
    p_shape TEXT NOT NULL, c_shape TEXT NOT NULL, plan TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('draft','approved','revoked')), approval TEXT,
    receipt TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS bridge_witnesses (
    bridge TEXT REFERENCES bridges(bridge), witness TEXT NOT NULL, payload TEXT NOT NULL,
    expected TEXT NOT NULL, origins TEXT NOT NULL, receipt TEXT NOT NULL, PRIMARY KEY(bridge,witness)
);
CREATE UNIQUE INDEX IF NOT EXISTS bridge_route_approved
    ON bridges(subject,producer,p_rev,consumer,c_rev) WHERE state='approved';
"""


def get(db, bridge):
    return one(db, "SELECT * FROM bridges WHERE bridge=?", (name(bridge),), "unknown_bridge")


def draft(db, body, receipt):
    bridge = name(body["bridge"])
    require(db.execute("SELECT 1 FROM bridges WHERE bridge=?", (bridge,)).fetchone() is None, "bridge_exists")
    subject, producer, p_rev = contracts.identity(body["producer"])
    c_subject, consumer, c_rev = contracts.identity(body["consumer"])
    require(subject == c_subject, "cross_subject_bridge")
    p_shape = contracts.shape(body["source_shape"], "producer")
    c_shape = contracts.shape(body["reader_shape"], "consumer")
    plan = projection.recipe(p_shape, c_shape, body["assignments"])
    db.execute("INSERT INTO bridges VALUES (?,?,?,?,?,?,?,?,?,?,?,'draft',NULL,?)",
               (bridge, subject, producer, p_rev, consumer, c_rev, digest(p_shape), digest(c_shape),
                encode(p_shape), encode(c_shape), encode(plan), receipt))
    return {"status": "bridge_drafted", "bridge": bridge, "plan": plan}


def attest(db, body, receipt):
    bridge = get(db, body["bridge"])
    witness = name(body["witness"])
    require(bridge["state"] == "draft", "bridge_not_draft")
    require(db.execute("SELECT 1 FROM bridge_witnesses WHERE bridge=? AND witness=?",
                       (bridge["bridge"], witness)).fetchone() is None, "witness_exists")
    payload = contracts.wire(json.loads(bridge["p_shape"]), body["payload"])
    output, origins = projection.render(json.loads(bridge["plan"]), payload)
    require(encode(output) == encode(body["expected"]), "witness_output_mismatch", witness=witness)
    db.execute("INSERT INTO bridge_witnesses VALUES (?,?,?,?,?,?)",
               (bridge["bridge"], witness, encode(payload), encode(output), encode(origins), receipt))
    return {"status": "witness_matched", "witness": witness, "origins": origins}


def approve(db, body, receipt):
    bridge = get(db, body["bridge"])
    require(bridge["state"] == "draft", "bridge_not_draft")
    witnesses = rows(db, "SELECT * FROM bridge_witnesses WHERE bridge=? ORDER BY witness", (bridge["bridge"],))
    require(bool(witnesses), "no_bridge_witnesses")
    shape = json.loads(bridge["p_shape"])["fields"]
    plan = json.loads(bridge["plan"])
    payloads = [json.loads(witness["payload"]) for witness in witnesses]
    for source in sorted({rule["source"] for rule in plan.values() if "source" in rule}):
        if not shape[source]["required"]:
            require({source in p for p in payloads} == {True, False},
                    "witness_presence_gap", field=source)
    require(route(db, bridge) is None, "approved_bridge_exists")
    approval = digest({"plan": plan, "witnesses": [dict(row) for row in witnesses]})
    db.execute("UPDATE bridges SET state='approved', approval=? WHERE bridge=?", (approval, bridge["bridge"]))
    return {"status": "bridge_approved", "approval": approval}


def route(db, edge):
    return db.execute("SELECT * FROM bridges WHERE state='approved' AND subject=? AND producer=? "
                      "AND p_rev=? AND consumer=? AND c_rev=?",
                      tuple(edge[k] for k in ("subject", "producer", "p_rev", "consumer", "c_rev"))).fetchone()


def revoke(db, body, receipt):
    bridge = get(db, body["bridge"])
    require(bridge["state"] == "approved", "bridge_not_approved")
    db.execute("UPDATE bridges SET state='revoked' WHERE bridge=?", (bridge["bridge"],))
    return {"status": "bridge_revoked", "bridge": bridge["bridge"]}


ACTIONS = {"draft_bridge": draft, "attest_bridge": attest, "approve_bridge": approve, "revoke_bridge": revoke}
