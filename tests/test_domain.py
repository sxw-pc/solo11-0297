from copy import deepcopy

from schema_relay import contracts, projection
from schema_relay.types import accepts, covers

from tests.test_engine import Scenario, fixture


def shape(fields, **extra):
    return {"fields": fields, **extra}


class ContractTests(Scenario):
    def declare(self, receipt, role, principal, rev, fields, **extra):
        return self.command(receipt, "declare", subject="arrival", role=role, principal=principal, rev=rev,
                            shape=shape(fields, **extra))

    def test_exact_types_and_width_subtyping(self):
        integer = {"list": {"list": "integer"}}
        number = {"list": {"list": "number"}}
        self.assertTrue(covers(number, integer))
        self.assertFalse(covers(integer, number))
        self.assertFalse(accepts(integer, [[True]]))
        self.assertTrue(accepts(number, [[3.4, 2], []]))
        self.assertFalse(accepts("number", float("inf")))
        self.assertTrue(covers("string", {"enum": ["folded"]}))
        self.assertFalse(covers({"enum": ["folded"]}, "string"))
        self.assertFalse(covers({"enum": ["up"]}, {"enum": ["up", "down"]}))

    def test_typed_default_is_checked_even_on_optional_field(self):
        bad = self.declare("bad", "consumer", "reader", 1,
                           {"frequencies": {"type": {"list": "integer"}, "required": False, "default": [False]}})
        self.assertEqual(bad["code"], "typed_default_mismatch")
        good = self.declare("good", "consumer", "reader", 1,
                            {"frequencies": {"type": {"list": "integer"}, "required": False, "default": []}})
        self.assertTrue(good["ok"])
        self.assertEqual(len(self.engine.snapshot()["contracts"]), 1)

    def test_declared_alias_is_not_a_wire_spelling(self):
        self.assertTrue(self.declare("v1", "producer", "yard", 1,
                                    {"state": {"type": "string", "aliases": ["phase"]}})["ok"])
        fields = dict(subject="arrival", principal="yard", rev=1, sample="log", tick=1)
        self.refused("undeclared_wire_fields", "alias_wire", "sample", payload={"phase": "held"}, **fields)
        self.put("canonical_wire", "sample", payload={"state": "held"}, **fields)

    def test_declared_alias_collisions_and_revision_rewrites_are_refused(self):
        result = self.declare("collision", "producer", "yard", 1,
                              {"zone": {"type": "string"}, "area": {"type": "string", "aliases": ["zone"]}})
        self.assertEqual(result["code"], "alias_collision")
        self.assertTrue(self.declare("canonical", "producer", "yard", 1, {"zone": {"type": "string"}})["ok"])
        result = self.declare("rewrite", "producer", "yard", 1, {"zone": {"type": "integer"}})
        self.assertEqual(result["code"], "non_increasing_revision")

    def test_privacy_floor_persists_across_rename_removal_and_reintroduction(self):
        self.assertTrue(self.declare("v1", "producer", "yard", 1,
                                    {"token": {"type": "string", "owner": "staff"}})["ok"])
        self.assertTrue(self.declare("v2", "producer", "yard", 2,
                                    {"serial": {"type": "string", "owner": "staff", "aliases": ["token"]}})["ok"])
        self.assertTrue(self.declare("v3", "producer", "yard", 3, {"region": {"type": "string"}})["ok"])
        result = self.declare("v4", "producer", "yard", 4, {"serial": {"type": "string", "aliases": ["stamp"]}})
        self.assertEqual(result["code"], "private_lineage_downgrade")
        self.reopen()
        result = self.declare("v4_internal", "producer", "yard", 4,
                              {"stamp": {"type": "string", "aliases": ["serial"], "owner": "staff"}})
        self.assertTrue(result["ok"])
        self.assertTrue(self.engine.audit()["verified"])

    def test_consumer_audience_is_bound_to_the_principal_lineage(self):
        fields = {"token": {"type": "string"}}
        self.assertTrue(self.declare("old", "consumer", "screen", 1, fields)["ok"])
        result = self.declare("escalation", "consumer", "screen", 2, fields, audience="staff")
        self.assertEqual(result["code"], "audience_identity_change")
        self.assertTrue(self.declare("control", "consumer", "staff_screen", 1, fields, audience="staff")["ok"])

    def test_alias_ambiguity_and_unavailable_optional_values_are_distinct(self):
        writer = contracts.shape(shape({"code": {"type": "string"}, "tag": {"type": "string"},
                                        "priority": {"type": "integer", "required": False}}), "producer")
        reader = contracts.shape(shape({"id": {"type": "string", "aliases": ["code", "tag"]},
                                        "priority": {"type": "number"}}), "consumer")
        _, issues = projection.direct(writer, reader)
        self.assertEqual(issues, [{"field": "id", "code": "ambiguous_alias"},
                                  {"field": "priority", "code": "required_value_unproven"}])

    def test_private_alias_cannot_be_silently_defaulted_for_public_reader(self):
        producer = contracts.shape(shape({"key": {"type": "string", "aliases": ["secret"], "owner": "staff"}}), "producer")
        fields = {"secret": {"type": "string", "default": "missing"}}
        public = contracts.shape(shape(fields), "consumer")
        staff = contracts.shape(shape(fields, audience="staff"), "consumer")
        self.assertEqual(projection.direct(producer, public)[1], [{"code": "private_match", "field": "secret"}])
        plan, issues = projection.direct(producer, staff)
        self.assertFalse(issues)
        self.assertEqual(projection.render(plan, {"key": "control"}),
                         ({"secret": "control"}, {"secret": {"kind": "wire", "field": "key"}}))

    def test_render_distinguishes_false_default_absence_and_wire_value(self):
        writer = contracts.shape(shape({"ready": {"type": "boolean", "required": False}}), "producer")
        reader = contracts.shape(shape({"ready": {"type": "boolean", "default": False},
                                        "note": {"type": "string", "required": False}}), "consumer")
        plan, issues = projection.direct(writer, reader)
        self.assertFalse(issues)
        self.assertEqual(projection.render(plan, {}), ({"ready": False}, {"ready": {"kind": "reader_default"}}))
        self.assertEqual(projection.render(plan, {"ready": False})[1]["ready"]["kind"], "wire")


class BridgeTests(Scenario):
    def template(self):
        return deepcopy(fixture("bridge_normal")[0]["data"])

    def test_private_source_cannot_be_reconstructed_for_another_audience(self):
        data = self.template()
        data["reader_shape"]["fields"]["identifier"] = {"type": "string"}
        data["assignments"]["identifier"] = {"from": "station_token"}
        self.refused("bridge_visibility_violation", "leak", "draft_bridge", **data)
        self.assertEqual(self.engine.snapshot()["bridges"], [])

    def test_mapping_has_total_domain_and_typed_image(self):
        data = self.template()
        data["assignments"]["state"]["enum_map"].pop("held")
        self.refused("non_total_enum_mapping", "partial", "draft_bridge", **data)
        data["assignments"]["state"]["enum_map"]["held"] = 7
        self.refused("enum_mapping_target_type", "wrong_image", "draft_bridge", **data)
        data["assignments"]["state"]["enum_map"]["held"] = "paused"
        self.put("total", "draft_bridge", **data)

    def test_witnesses_require_exact_render_and_both_presence_branches(self):
        draft, absent, present, approve = fixture("bridge_normal")
        self.run_events([draft, absent])
        altered = {**present["data"], "expected": {"state": "queued", "priority": 2}}
        self.refused("witness_output_mismatch", "wrong_witness", "attest_bridge", **altered)
        self.refused("witness_presence_gap", "premature", "approve_bridge", bridge="remap")
        self.reopen()
        outcome = self.run_events([present, approve])
        self.assertEqual(outcome[present["id"]]["origins"]["priority"], {"kind": "wire", "field": "priority"})
        self.assertEqual(outcome[approve["id"]]["status"], "bridge_approved")
        self.assertEqual(len(self.engine.snapshot()["bridge_witnesses"]), 2)

    def test_only_one_approved_route_but_a_revocation_releases_the_slot(self):
        self.run_events(fixture("bridge_normal"))
        draft, absent, present, _ = fixture("bridge_normal")
        for entry in (draft, absent, present):
            self.put("second_" + entry["id"], entry["op"], **{**entry["data"], "bridge": "second"})
        self.refused("approved_bridge_exists", "duplicate", "approve_bridge", bridge="second")
        self.put("withdraw", "revoke_bridge", bridge="remap")
        self.put("activate_second", "approve_bridge", bridge="second")


class WindowTests(Scenario):
    def test_retained_predecessor_blocks_activation_until_reconstructed(self):
        self.before("transitive_block")
        failed = self.refused("transitive_coverage_gap", "certify_first", "activate", window="board2", tick=12)
        self.assertEqual([(pair["producer_window"], pair["consumer_window"]) for pair in failed["blocked_pairs"]],
                         [("yard1", "board2")])
        self.assertFalse(any(row["consumer_window"] == "board2" for row in self.engine.snapshot()["window_edges"]))
        self.reopen()
        self.run_events(fixture("bridge_normal"))
        active = self.put("certify_again", "activate", window="board2", tick=12)
        self.assertEqual([route["bridge"] for route in active["routes"]], ["remap", None])
        result = self.put("late_arrival", "deliver", producer_window="yard1", consumer_window="board2", sample="held", tick=14)
        self.assertEqual(result["payload"], {"state": "paused", "priority": 2})
        self.assertEqual(result["origins"]["state"], {"kind": "bridge_enum", "field": "phase"})

    def test_new_writer_must_satisfy_preexisting_reader_even_with_no_sample(self):
        self.before("reserve_yard2")
        self.put("empty_v3", "declare", role="producer", subject="arrival", principal="yard", rev=3,
                 shape=shape({"duration": {"type": "integer"}}))
        self.put("w3", "reserve", window="yard3", role="producer", subject="arrival", principal="yard", rev=3,
                 start=10, stop=20)
        result = self.refused("transitive_coverage_gap", "new_writer", "activate", window="yard3", tick=10)
        self.assertEqual(result["blocked_pairs"][0]["fields"], [{"code": "required_value_unproven", "field": "state"}])
        self.put("reader_ends", "activate", window="yard3", tick=13)

    def test_revoked_bridge_never_silently_switches_pinned_route(self):
        self.before("blocked_delivery")
        attempt = dict(producer_window="yard1", consumer_window="board2", tick=15, sample="queued")
        self.refused("pinned_bridge_revoked", "try_revoked", "deliver", **attempt)
        self.reopen()
        results = self.run_events(fixture("demo")[next(i for i, e in enumerate(fixture("demo")) if e["id"] == "remap2"):])
        self.assertEqual(results["recovered_delivery"]["bridge"], "remap2")
        self.refused("pinned_bridge_revoked", "replacement_is_not_a_repin", "deliver", **attempt)
        self.assertEqual(len(self.engine.snapshot()["deliveries"]), 3)

    def test_replay_delivery_uses_emission_and_receiver_boundaries(self):
        self.before("historical_delivery")
        pair = dict(producer_window="yard1", consumer_window="board2", sample="held")
        self.refused("outside_delivery_window", "too_early", "deliver", tick=11, **pair)
        self.refused("outside_delivery_window", "at_stop", "deliver", tick=20, **pair)
        self.refused("wrong_wire_revision", "different_writer", "deliver", tick=14, **{**pair, "sample": "modern"})
        self.put("inside", "deliver", tick=12, **pair)
        self.refused("already_delivered", "duplicate", "deliver", tick=13, **pair)

    def test_approval_with_different_manifest_fingerprint_cannot_activate(self):
        self.before("transitive_block")
        bridge = deepcopy(fixture("bridge_normal"))
        bridge[0]["data"]["reader_shape"]["fields"]["priority"]["default"] = 9
        self.assertTrue(all(result["ok"] for result in self.run_events(bridge).values()))
        outcome = self.refused("transitive_coverage_gap", "bad_pin", "activate", window="board2", tick=12)
        self.assertEqual(outcome["blocked_pairs"][0]["reason"], "bridge_shapes_differ")

    def test_reservations_cancel_without_freezing_a_slot_or_rewinding_time(self):
        self.before("transitive_block")
        self.put("cancel", "cancel", window="board2")
        self.refused("window_not_reserved", "old_reservation", "activate", window="board2", tick=12)
        self.put("replacement", "reserve", window="retry", role="consumer", subject="arrival", principal="platform",
                 rev=2, start=2, stop=17)
        self.refused("activation_time_regressed", "retroactivate", "activate", window="retry", tick=9)
