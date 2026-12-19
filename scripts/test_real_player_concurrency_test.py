#!/usr/bin/env python3
import importlib.util
from pathlib import Path
import sys
import unittest
from unittest import mock

SCRIPT = Path(__file__).resolve().with_name("test_real_player_concurrency.py")
SPEC = importlib.util.spec_from_file_location("concurrency_under_test", SCRIPT)
MODULE = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = MODULE
SPEC.loader.exec_module(MODULE)


class ConcurrencyPlanTest(unittest.TestCase):
    def test_players_have_distinct_targets_and_offline_names(self):
        plans = [MODULE.player_plan(i, name) for i, name in enumerate(("LoomSoakA", "LoomSoakB", "LoomSoakC"))]
        self.assertEqual(len({p["source_spawn"] for p in plans}), 1)
        self.assertEqual(len({p["target_spawn"] for p in plans}), 3)
        self.assertEqual(len({p["second_target"] for p in plans}), 3)
        self.assertEqual(plans[1]["second_target"], (13322, 101, 12806))
        self.assertEqual(plans[2]["first_target"], (12812, 101, 12804))
        spawns = {(int(p["target_spawn"][0]), int(p["target_spawn"][2])) for p in plans}
        targets = {(p["second_target"][0], p["second_target"][2]) for p in plans}
        self.assertTrue(spawns.isdisjoint(targets), "a player target block must not be another player's spawn")
        for bad in ("", "bad name", "x" * 17, "bad-name"):
            with self.subTest(bad=bad), self.assertRaises(MODULE.MigrationError):
                MODULE.player_plan(0, bad)

    def test_cycles_alternate_and_spawns_match_direction(self):
        plan = MODULE.player_plan(1, "LoomSoakB")
        self.assertEqual([MODULE.cycle_direction(c) for c in range(1, 5)], ["A->B", "B->A", "A->B", "B->A"])
        self.assertEqual(MODULE.cycle_spawn(plan, 1), plan["target_spawn"])
        self.assertEqual(MODULE.cycle_spawn(plan, 2), plan["source_spawn"])
        with self.assertRaises(MODULE.MigrationError):
            MODULE.cycle_direction(0)
        with self.assertRaises(MODULE.MigrationError):
            MODULE.cycle_direction(5)

    def test_single_cycle_client_preserves_legacy_args(self):
        plan = MODULE.player_plan(0, "LoomSoakA")
        args = MODULE.client_arguments(["gradle"], 25565, plan, 1)[-1]
        self.assertIn("--expect-transfer-pos", args)
        self.assertNotIn("--transfer-cycles", args)
        self.assertNotIn("--soak-crash-b", args)

    def test_multi_cycle_client_has_exact_spawns_and_no_legacy_expect(self):
        plan = MODULE.player_plan(1, "LoomSoakB")
        args = MODULE.client_arguments(["gradle"], 25565, plan, 3)[-1]
        self.assertNotIn("--expect-transfer-pos", args)
        self.assertIn("--transfer-cycles 3", args)
        self.assertEqual(args.count("--cycle-spawn"), 3)
        self.assertIn("--cycle-spawn 13320.5 101 12804.5", args)
        self.assertIn("--cycle-spawn 12806.5 101 12804.5", args)
        self.assertNotIn("--recovery-login", args)

    def test_crash_participant_gets_only_explicit_recovery_flags(self):
        normal = MODULE.client_arguments(["gradle"], 25565, MODULE.player_plan(0, "LoomSoakA"), 2)[-1]
        self.assertNotIn("--recovery-login", normal)
        crash = MODULE.client_arguments(["gradle"], 25565, MODULE.player_plan(0, "LoomSoakA", True), 2)[-1]
        self.assertIn("--pause-before-transfer", crash)
        self.assertIn("--recovery-login", crash)
        self.assertIn("--soak-crash-b", crash)
        self.assertEqual(crash.count("--cycle-spawn"), 2)

    def test_parser_binds_uuid_session_cycle_intent_and_spawn(self):
        plan = MODULE.player_plan(0, "LoomSoakA")
        plan["uuid"] = "333126e9-7d55-3df5-bdc9-317937ed5bb8"
        parser = MODULE.client_parser(plan, 2, "transferred_ready", "LOOM_REAL_PLAYER TRANSFERRED_READY", expect_spawn=True)
        good = ("LOOM_REAL_PLAYER TRANSFERRED_READY name=LoomSoakA uuid=" + plan["uuid"]
                + " session=3 cycle=2 x=12806.5 y=101.0 z=12804.5")
        record = parser("C", good)
        self.assertEqual(record.kind, "transferred_ready")
        self.assertEqual(record.fields["cycle"], "2")
        for bad in (
                good.replace("session=3", "session=2"),
                good.replace("cycle=2", "cycle=1"),
                good.replace("12806.5", "13318.5"),
                good.replace(plan["uuid"], "00000000-0000-0000-0000-000000000000"),
                good.replace("name=LoomSoakA", "name=LoomSoakB")):
            with self.subTest(bad=bad), self.assertRaises(Exception):
                parser("C", bad)

    def test_initial_placement_without_uuid_is_allowed(self):
        plan = MODULE.player_plan(0, "LoomSoakA")
        parser = MODULE.client_parser(plan, 0, "client_placed", "LOOM_REAL_PLAYER PLACED")
        record = parser("C", "LOOM_REAL_PLAYER PLACED name=LoomSoakA x=12808 y=101 z=12804")
        self.assertEqual(record.kind, "client_placed")

    def test_transfer_request_uses_current_source_session(self):
        plan = MODULE.player_plan(0, "LoomSoakA")
        plan["uuid"] = "333126e9-7d55-3df5-bdc9-317937ed5bb8"
        parser = MODULE.client_parser(plan, 2, "transfer_request", "LOOM_REAL_PLAYER TRANSFER_REQUEST")
        line = ("LOOM_REAL_PLAYER TRANSFER_REQUEST name=LoomSoakA uuid=" + plan["uuid"]
                + " session=2 host=127.0.0.1 port=25565")
        self.assertEqual(parser("C", line).kind, "transfer_request")
        with self.assertRaises(Exception):
            parser("C", line.replace("session=2", "session=1"))

    def test_authority_probe_uses_bounded_retry_and_validates_identity(self):
        host = mock.Mock()
        host.root = "/tmp/loom-multimachine.Test"
        host.text.return_value = "LOOM_AUTHORITY_SNAPSHOT node=node-b player=x epoch=2 owner=node-b state=COMMITTED source=node-a target=node-b transferId=t checksum=c snapshotSize=10 transferSent=true restoreRequired=true snapshotBytes=10"
        expected = {"player": "333126e9-7d55-3df5-bdc9-317937ed5bb8", "transferId": "0123456789abcdef0123456789abcdef", "epoch": 2, "checksum": "a" * 64}
        with mock.patch.object(MODULE.RUNNER, "parse_authority_snapshot", return_value={"state": "COMMITTED"}) as parse, mock.patch.object(MODULE, "validate_cycle_snapshot") as validate:
            result = MODULE.capture_authority(host, "/opt/jdk/bin/java", "127.0.0.1:40001", "node-b", "node-a", expected, "COMMITTED")
        self.assertEqual(result, {"state": "COMMITTED"})
        self.assertEqual(host.text.call_args.kwargs["timeout"], 60)
        self.assertTrue(host.text.call_args.kwargs["retry_on_timeout"])
        validate.assert_called_once_with(expected, {"state": "COMMITTED"}, "COMMITTED", "node-b", "node-a")

    def test_simultaneous_commands_are_player_bound_and_directional(self):
        plans = [MODULE.player_plan(0, "LoomSoakA"), MODULE.player_plan(1, "LoomSoakB")]
        for plan in plans:
            plan["uuid"] = "333126e9-7d55-3df5-bdc9-317937ed5bb8" if plan["index"] == 0 else "27f2178f-9358-3f98-b06b-b26ff5db3a0a"
        first = MODULE.simultaneous_command_plan(plans[0], 1, "node-b", 25566)
        second = MODULE.simultaneous_command_plan(plans[1], 2, "node-a", 25565)
        self.assertEqual(first["start"], "loom-player-migration start LoomSoakA node-b")
        self.assertIn(plans[0]["uuid"], first["prepare"])
        self.assertIn("13318.5", first["prepare"])
        self.assertIn("127.0.0.1 25566", first["commit"])
        self.assertEqual(second["start"], "loom-player-migration start LoomSoakB node-a")
        self.assertIn(plans[1]["uuid"], second["prepare"])
        self.assertIn("12806.5", second["prepare"])
        self.assertNotIn(plans[0]["uuid"], second["commit"])

    def test_simultaneous_and_crash_modes_are_mutually_exclusive(self):
        args = mock.Mock(players=2, cycles=2, simultaneous=True, soak_crash_b=True,
                         fault_window=None, restart_after_transfer_sent=None, fault_after_transfer_sent=False)
        with mock.patch.object(MODULE.RUNNER, "validate_args"):
            with self.assertRaises(MODULE.MigrationError):
                MODULE.validate_concurrency_args(args, mock.Mock())
        args.soak_crash_b = False
        with mock.patch.object(MODULE.RUNNER, "validate_args"):
            MODULE.validate_concurrency_args(args, mock.Mock())
        self.assertFalse(any(plan["crash_participant"] for plan in args.player_plans))

    def test_test_server_avoids_throttle_and_slow_save_watchdog(self):
        import tempfile
        with tempfile.TemporaryDirectory() as directory:
            properties = Path(directory) / "spigot.yml"
            properties.write_text("settings:\n  sample-count: 12\n")
            (Path(directory) / "server.properties").write_text("max-players=2\n")
            MODULE.configure_test_server(directory)
            spigot = properties.read_text()
            self.assertIn("max-players=8", (Path(directory) / "server.properties").read_text())
            self.assertIn("connection-throttle: 0", spigot)
            self.assertIn("timeout-time: 300", spigot)
            self.assertIn("connection-throttle: 0", (Path(directory) / "bukkit.yml").read_text())
            with self.assertRaises(MODULE.MigrationError):
                MODULE.configure_test_server(directory)
        with tempfile.TemporaryDirectory() as directory:
            MODULE.configure_test_server(directory)
            self.assertIn("connection-throttle: 0", (Path(directory) / "spigot.yml").read_text())
            self.assertIn("timeout-time: 300", (Path(directory) / "spigot.yml").read_text())

    def test_concurrency_servers_disable_watchdog_for_slow_test_storage(self):
        script = MODULE.RUNNER.server_script("/opt/java", "/run/paperclip.jar", "/srv", "/proc",
                                             "server-a", heap="1g",
                                             extra_jvm=MODULE.CONCURRENCY_SERVER_JVM)
        self.assertIn("-Ddisable.watchdog=true", script)

    def test_retries_are_bounded_and_preserve_result(self):
        calls = []
        def flaky():
            calls.append(1)
            if len(calls) < 3:
                raise RuntimeError("transient")
            return "ok"
        with mock.patch.object(MODULE.time, "sleep"):
            self.assertEqual(MODULE.with_retries(flaky), "ok")
            self.assertEqual(len(calls), 3)
            with self.assertRaisesRegex(RuntimeError, "transient"):
                MODULE.with_retries(lambda: (_ for _ in ()).throw(RuntimeError("transient")), attempts=2)

    def test_server_event_is_filtered_by_uuid_and_kind(self):
        uuid = "333126e9-7d55-3df5-bdc9-317937ed5bb8"
        parser = MODULE.player_event_parser(uuid, "migration_sealed")
        line = ("LOOM_PLAYER_MIGRATION_SEALED player=" + uuid
                + " transferId=0123456789abcdef0123456789abcdef epoch=2 target=node-b checksum=" + "a" * 64)
        self.assertEqual(parser("A", line).kind, "migration_sealed")
        other = line.replace(uuid, "00000000-0000-0000-0000-000000000000")
        self.assertIsNone(parser("A", other))

    def test_crash_window_requires_first_player_odd_cycle_and_no_admission(self):
        first = MODULE.player_plan(0, "LoomSoakA", True)
        MODULE.require_soak_crash_window(first, 1, "no admission yet")
        for cycle in (2, 4):
            with self.subTest(cycle=cycle), self.assertRaises(MODULE.MigrationError):
                MODULE.require_soak_crash_window(first, cycle, "no admission yet")
        second = MODULE.player_plan(1, "LoomSoakB", False)
        with self.assertRaises(MODULE.MigrationError):
            MODULE.require_soak_crash_window(second, 1, "no admission yet")
        for line in ("LOOM_PLAYER_MIGRATION_ADMITTED player=x", "LOOM_PLAYER_MIGRATION_RECOVERY_ADMITTED player=x"):
            with self.subTest(line=line), self.assertRaises(MODULE.MigrationError):
                MODULE.require_soak_crash_window(first, 1, line)

    def test_cycle_direction_rejects_invalid_cycles(self):
        for value in (-1, 0, 5, "2", 1.5):
            with self.subTest(value=value), self.assertRaises(MODULE.MigrationError):
                MODULE.cycle_direction(value)


if __name__ == "__main__":
    unittest.main(verbosity=2)
