"""Restricted JSON type algebra with exact booleans and finite numbers."""

import math
import re

from .engine import require


NAME = re.compile(r"[A-Za-z][A-Za-z0-9_]{0,63}\Z")
SCALARS = {"boolean", "integer", "number", "string"}


def name(value):
    require(isinstance(value, str) and NAME.fullmatch(value), "invalid_name")
    return value


def type_spec(spec, depth=0):
    require(depth <= 4, "type_too_deep")
    if isinstance(spec, str):
        require(spec in SCALARS, "unknown_type", type=spec)
        return spec
    require(isinstance(spec, dict) and len(spec) == 1, "invalid_type")
    if "list" in spec:
        return {"list": type_spec(spec["list"], depth + 1)}
    members = spec.get("enum")
    require(isinstance(members, list) and bool(members)
            and all(isinstance(x, str) for x in members), "invalid_enum")
    require(len(set(members)) == len(members), "duplicate_enum")
    return {"enum": sorted(members)}


def accepts(spec, value):
    if spec == "boolean":
        return type(value) is bool
    if spec == "integer":
        return type(value) is int
    if spec == "number":
        return type(value) is int or (type(value) is float and math.isfinite(value))
    if spec == "string":
        return isinstance(value, str)
    if "enum" in spec:
        return isinstance(value, str) and value in spec["enum"]
    return isinstance(value, list) and all(accepts(spec["list"], item) for item in value)


def covers(target, source):
    if target == source:
        return True
    if target == "number":
        return source == "integer"
    if isinstance(source, dict) and "enum" in source:
        return target == "string" or (isinstance(target, dict) and "enum" in target
                                       and set(source["enum"]) <= set(target["enum"]))
    if isinstance(source, dict) and "list" in source:
        return isinstance(target, dict) and "list" in target and covers(target["list"], source["list"])
    return False
