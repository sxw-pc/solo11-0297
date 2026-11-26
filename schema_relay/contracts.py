"""Declare immutable producer and consumer contracts and validate wire payloads."""

import json

from .engine import digest, encode, integer, one, require, rows
from .types import accepts, name, type_spec


DDL = """
CREATE TABLE IF NOT EXISTS contracts (
    subject TEXT NOT NULL, role TEXT NOT NULL, principal TEXT NOT NULL, rev INTEGER NOT NULL,
    shape TEXT NOT NULL, fingerprint TEXT NOT NULL, receipt TEXT NOT NULL,
    PRIMARY KEY(subject, role, principal, rev)
);
CREATE TABLE IF NOT EXISTS wire_samples (
    sample TEXT PRIMARY KEY, subject TEXT NOT NULL, producer TEXT NOT NULL, rev INTEGER NOT NULL,
    tick INTEGER NOT NULL, payload TEXT NOT NULL, fingerprint TEXT NOT NULL, receipt TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS wire_timeline ON wire_samples(subject, producer, rev, tick);
"""


def shape(value, role):
    require(role in ("producer", "consumer"), "invalid_role")
    require(isinstance(value, dict), "invalid_shape")
    require(set(value) <= {"fields", "audience"}, "unknown_shape_property")
    fields = value["fields"]
    require(isinstance(fields, dict) and bool(fields), "invalid_fields")
    normalized = {"fields": {}}
    if role == "consumer":
        audience = value.get("audience", "public")
        normalized["audience"] = name(audience)
    else:
        require("audience" not in value, "unexpected_audience")
    claimed = set()
    for key, field in sorted(fields.items()):
        key = name(key)
        require(isinstance(field, dict), "invalid_field", field=key)
        allowed = {"type", "required", "aliases", "owner" if role == "producer" else "default"}
        require(set(field) <= allowed, "unknown_field_property", field=key)
        required = field.get("required", True)
        aliases = field.get("aliases", [])
        require(type(required) is bool and isinstance(aliases, list), "invalid_field", field=key)
        spellings = [key, *(name(alias) for alias in aliases)]
        require(len(set(spellings)) == len(spellings) and not claimed.intersection(spellings),
                "alias_collision", field=key)
        claimed.update(spellings)
        spec = {"type": type_spec(field["type"]), "required": required, "aliases": sorted(aliases)}
        if "owner" in field:
            owner = name(field["owner"])
            require(owner != "public", "invalid_private_owner")
            spec["owner"] = owner
        if "default" in field:
            require(accepts(spec["type"], field["default"]), "typed_default_mismatch", field=key)
            spec["default"] = field["default"]
        normalized["fields"][key] = spec
    return normalized


def identity(reference):
    require(isinstance(reference, dict), "invalid_contract_ref")
    return (name(reference["subject"]), name(reference["principal"]), integer(reference["rev"], 1))


def lookup(db, role, reference):
    subject, principal, rev = identity(reference)
    return one(db, "SELECT * FROM contracts WHERE subject=? AND role=? AND principal=? AND rev=?",
               (subject, role, principal, rev), "unknown_contract")


def describe(row):
    return {key: row[key] for key in ("subject", "principal", "rev")}


def check_privacy_history(db, subject, principal, new_shape):
    previous = rows(db, "SELECT shape FROM contracts WHERE subject=? AND role='producer' AND principal=?",
                    (subject, principal))
    # Preserve the union of historical aliases in each lineage, even through removal.
    groups = []
    for contract_shape in [*(json.loads(row["shape"]) for row in previous), new_shape]:
        for key, spec in contract_shape["fields"].items():
            labels = {key, *spec["aliases"]}
            owners = {spec["owner"]} if "owner" in spec else set()
            for other in groups[:]:
                if labels & other[0]:
                    labels |= other[0]
                    owners |= other[1]
                    groups.remove(other)
            groups.append((labels, owners))
    for key, spec in new_shape["fields"].items():
        labels = {key, *spec["aliases"]}
        for group, owners in groups:
            if group & labels and owners:
                require(owners == {spec.get("owner")}, "private_lineage_downgrade", field=key)


def register(db, body, receipt):
    subject, principal, rev = identity(body)
    role = body["role"]
    new_shape = shape(body["shape"], role)
    fingerprint = digest(new_shape)
    previous = db.execute("SELECT rev,shape FROM contracts WHERE subject=? AND role=? AND principal=? "
                          "ORDER BY rev DESC LIMIT 1", (subject, role, principal)).fetchone()
    if previous:
        require(rev > previous["rev"], "non_increasing_revision", current=previous["rev"])
        if role == "consumer":
            require(new_shape["audience"] == json.loads(previous["shape"])["audience"],
                    "audience_identity_change")
    if role == "producer":
        check_privacy_history(db, subject, principal, new_shape)
    db.execute("INSERT INTO contracts VALUES (?,?,?,?,?,?,?)",
               (subject, role, principal, rev, encode(new_shape), fingerprint, receipt))
    return {"status": "declared", "fingerprint": fingerprint}


def wire(contract_shape, payload):
    require(isinstance(payload, dict), "invalid_payload")
    fields = contract_shape["fields"]
    unknown = sorted(payload.keys() - fields.keys())
    require(not unknown, "undeclared_wire_fields", fields=unknown)
    for key, spec in fields.items():
        require(key in payload or not spec["required"], "required_wire_field", field=key)
        if key in payload:
            require(accepts(spec["type"], payload[key]), "wire_type_mismatch", field=key)
    return payload


def record_sample(db, body, receipt):
    contract = lookup(db, "producer", body)
    sample, tick = name(body["sample"]), integer(body["tick"])
    payload = wire(json.loads(contract["shape"]), body["payload"])
    require(db.execute("SELECT 1 FROM wire_samples WHERE sample=?", (sample,)).fetchone() is None,
            "sample_exists", sample=sample)
    fingerprint = digest(payload)
    db.execute("INSERT INTO wire_samples VALUES (?,?,?,?,?,?,?,?)",
               (sample, contract["subject"], contract["principal"], contract["rev"], tick,
                encode(payload), fingerprint, receipt))
    return {"status": "wire_accepted", "sample": sample, "payload_digest": fingerprint}


ACTIONS = {"declare": register, "sample": record_sample}
