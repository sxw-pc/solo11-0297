"""Compile total reader projections and render payloads with field provenance."""

from .engine import require
from .types import accepts, covers


def visible(source, target):
    return "owner" not in source or source["owner"] == target["audience"]


def direct(producer, consumer):
    plan, issues = {}, []
    for output, target in consumer["fields"].items():
        labels = {output, *target["aliases"]}
        matches = [(key, source) for key, source in producer["fields"].items()
                   if labels.intersection({key, *source["aliases"]})]
        if not matches:
            issues.extend(bind(plan, output, target))
        elif any(not visible(source, consumer) for _, source in matches):
            # A matching private name shadows even a public alias and cannot become a fallback.
            issues.append({"field": output, "code": "private_match"})
        elif len(matches) != 1:
            issues.append({"field": output, "code": "ambiguous_alias"})
        else:
            key, source = matches[0]
            issues.extend(bind(plan, output, target, key, source))
    return plan, issues


def bind(plan, output, target, key=None, source=None, *, fallback=None):
    instruction = {}
    if source is not None:
        if not covers(target["type"], source["type"]):
            return [{"field": output, "code": "incompatible_type"}]
        instruction["source"] = key
    if source is None or not source["required"]:
        if fallback is not None:
            instruction["value"], instruction["origin"] = fallback, "bridge_fallback"
        elif "default" in target:
            instruction["value"], instruction["origin"] = target["default"], "reader_default"
        elif target["required"]:
            return [{"field": output, "code": "required_value_unproven"}]
    plan[output] = instruction
    return []


def recipe(producer, consumer, assignments):
    require(isinstance(assignments, dict) and assignments.keys() <= consumer["fields"].keys(),
            "unknown_assignment_target")
    result, issues = {}, []
    for output, target in consumer["fields"].items():
        assignment = assignments.get(output, {})
        require(isinstance(assignment, dict), "invalid_assignment", field=output)
        keys = set(assignment)
        if keys == {"literal"}:
            value = assignment["literal"]
            require(accepts(target["type"], value), "bridge_literal_type", field=output)
            result[output] = {"value": value, "origin": "bridge_literal"}
        elif keys in ({"from"}, {"from", "fallback"}, {"from", "enum_map"}, {"from", "enum_map", "fallback"}):
            key = assignment["from"]
            source = producer["fields"].get(key)
            require(source is not None, "unknown_bridge_source", field=output)
            require(visible(source, consumer), "bridge_visibility_violation", field=output)
            fallback = assignment.get("fallback")
            if "fallback" in assignment:
                require(not source["required"] and accepts(target["type"], fallback),
                        "invalid_bridge_fallback", field=output)
            if "enum_map" in assignment:
                mapping = assignment["enum_map"]
                spec = source["type"]
                require(isinstance(mapping, dict) and isinstance(spec, dict) and "enum" in spec
                        and set(mapping) == set(spec["enum"]), "non_total_enum_mapping", field=output)
                require(all(accepts(target["type"], item) for item in mapping.values()),
                        "enum_mapping_target_type", field=output)
                projected = {**source, "type": target["type"]}
                problems = bind(result, output, target, key, projected, fallback=fallback)
                if not problems:
                    result[output]["enum_map"] = mapping
                issues.extend(problems)
            else:
                issues.extend(bind(result, output, target, key, source, fallback=fallback))
        else:
            require(not keys, "invalid_assignment", field=output)
            issues.extend(bind(result, output, target))
    require(not issues, "incomplete_bridge", issues=issues)
    return result


def render(plan, payload):
    result, origins = {}, {}
    for output, instruction in plan.items():
        source = instruction.get("source")
        if source in payload:
            if "enum_map" in instruction:
                result[output] = instruction["enum_map"][payload[source]]
                origins[output] = {"kind": "bridge_enum", "field": source}
            else:
                result[output] = payload[source]
                origins[output] = {"kind": "wire", "field": source}
        elif "value" in instruction:
            result[output] = instruction["value"]
            origins[output] = {"kind": instruction["origin"]}
    return result, origins
