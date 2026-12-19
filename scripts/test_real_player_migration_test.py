#!/usr/bin/env python3
"""Fast, process-free tests for the real-player A->B migration acceptance runner.

These tests never start Minecraft, Gradle, Go, or a Loom control plane. They pin
exactly what the acceptance runner claims before a full run is allowed:
  * strict server/client token parsing and required field shapes,
  * the chronological SEALED -> TARGET_READY -> COMMITTED -> TRANSFER ->
    ADMITTED -> TRANSFERRED_READY -> SOURCE_RELEASED contract,
  * destination mapping, transfer id / UUID / epoch / checksum consistency,
  * stats continuity (no fresh-player reset), source no-write digests,
  * rejection of plain LOGIN, client restarts, early transfer, and duplicate or
    missing stages.
"""

import importlib.util
import sys
import tempfile
import unittest
import uuid
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
PLAYER = "LoomMigrateA"
PLAYER_UUID = "3f2504e0-4f89-11d3-9a0c-0305e82c3301"
TRANSFER_ID = "0123456789abcdef0123456789abcdef"
CHECKSUM = "a" * 64
TARGET_PORT = 25566


def load_runner():
    spec = importlib.util.spec_from_file_location(
        "_loom_migration_runner_under_test", SCRIPT_DIR / "test_real_player_migration.py")
    if spec is None or spec.loader is None:
        raise RuntimeError("cannot load the migration runner")
    module = importlib.util.module_from_spec(spec)
    sys.modules["_loom_migration_runner_under_test"] = module
    previous = sys.dont_write_bytecode
    sys.dont_write_bytecode = True
    try:
        spec.loader.exec_module(module)
    finally:
        sys.dont_write_bytecode = previous
    return module


RUNNER = load_runner()


def event(kind, side="A", **fields):
    return RUNNER.Event(kind, side, fields)


def happy_events():
    return [
        event("client_ready", "C", name=PLAYER, uuid=PLAYER_UUID),
        event("client_placed", "C", name=PLAYER, x="12808", y="101", z="12804"),
        event("migration_sealed", player=PLAYER_UUID, transferId=TRANSFER_ID, epoch="2",
              target="node-b", checksum=CHECKSUM),
        event("migration_target_ready", "B", player=PLAYER_UUID, transferId=TRANSFER_ID,
              epoch="2"),
        event("migration_committed", player=PLAYER_UUID, transferId=TRANSFER_ID, epoch="2"),
        event("migration_transfer_sent", player=PLAYER_UUID, transferId=TRANSFER_ID, epoch="2",
              host="127.0.0.1", port=str(TARGET_PORT)),
        event("transfer_request", "C", name=PLAYER, uuid=PLAYER_UUID, session="1",
              host="127.0.0.1", port=str(TARGET_PORT)),
        event("transfer_connect", "C", name=PLAYER, uuid=PLAYER_UUID, session="2",
              host="127.0.0.1", port=str(TARGET_PORT), intent="transfer"),
        event("migration_admitted", "B", player=PLAYER_UUID, transferId=TRANSFER_ID, epoch="2",
              transferred="true"),
        event("b_player_joined", "B", name=PLAYER),
        event("client_reconnected", "C", name=PLAYER, uuid=PLAYER_UUID, session="2"),
        event("transferred_ready", "C", name=PLAYER, uuid=PLAYER_UUID, session="2",
              x="13318.5", y="101.0", z="12804.5"),
        event("migration_source_released", player=PLAYER_UUID, transferId=TRANSFER_ID),
        event("a_player_left", name=PLAYER),
        event("transferred_placed", "C", name=PLAYER, uuid=PLAYER_UUID, session="2",
              x="13320", y="101", z="12804"),
        event("client_disconnected", "C", name=PLAYER, uuid=PLAYER_UUID, session="2"),
        event("b_player_left", "B", name=PLAYER),
    ]


def expectation(**overrides):
    values = {"player_uuid": PLAYER_UUID, "target_port": TARGET_PORT}
    values.update(overrides)
    return RUNNER.MigrationExpectation(**values)


def replace_event(events, kind, **fields):
    result = []
    replaced = False
    for record in events:
        if record.kind == kind and not replaced:
            merged = dict(record.fields)
            merged.update(fields)
            result.append(RUNNER.Event(kind, record.side, merged))
            replaced = True
        else:
            result.append(RUNNER.Event(record.kind, record.side, dict(record.fields)))
    if not replaced:
        raise AssertionError(f"missing event {kind}")
    return result


def without_event(events, kind):
    return [RUNNER.Event(record.kind, record.side, dict(record.fields))
            for record in events if record.kind != kind]


def move_event(events, kind, index):
    result = [RUNNER.Event(record.kind, record.side, dict(record.fields))
              for record in events]
    record = next(item for item in result if item.kind == kind)
    result.remove(record)
    result.insert(index, record)
    return result


def copy_events(events):
    return [RUNNER.Event(record.kind, record.side, dict(record.fields)) for record in events]


class TokenParsingTest(unittest.TestCase):
    def test_sealed_token(self):
        line = (f"LOOM_PLAYER_MIGRATION_SEALED player={PLAYER_UUID} transferId={TRANSFER_ID} "
                f"epoch=2 target=node-b checksum={CHECKSUM}")
        record = RUNNER.parse_server_event("A", line)
        self.assertEqual(record.kind, "migration_sealed")
        self.assertEqual(record.fields["player"], PLAYER_UUID)
        self.assertEqual(record.fields["checksum"], CHECKSUM)

    def test_all_server_tokens(self):
        lines = (
            ("LOOM_PLAYER_MIGRATION_TARGET_READY", "B", "migration_target_ready"),
            ("LOOM_PLAYER_MIGRATION_COMMITTED", "A", "migration_committed"),
            ("LOOM_PLAYER_MIGRATION_SOURCE_RELEASED", "A", "migration_source_released"),
        )
        for token, side, kind in lines:
            line = f"{token} player={PLAYER_UUID} transferId={TRANSFER_ID} epoch=2"
            self.assertEqual(RUNNER.parse_server_event(side, line).kind, kind)
        admitted = (f"LOOM_PLAYER_MIGRATION_ADMITTED player={PLAYER_UUID} "
                    f"transferId={TRANSFER_ID} epoch=2 transferred=true")
        self.assertEqual(RUNNER.parse_server_event("B", admitted).kind, "migration_admitted")
        sent = (f"LOOM_PLAYER_MIGRATION_TRANSFER_SENT player={PLAYER_UUID} "
                f"transferId={TRANSFER_ID} host=127.0.0.1 port={TARGET_PORT}")
        self.assertEqual(RUNNER.parse_server_event("A", sent).kind, "migration_transfer_sent")
        failed = f"LOOM_PLAYER_MIGRATION_FAILED player={PLAYER_UUID} reason=checksum"
        self.assertEqual(RUNNER.parse_server_event("A", failed).kind, "migration_failed")

    def test_explicitly_awaited_failure_is_not_a_generic_handoff_error(self):
        line = "LOOM_PLAYER_MIGRATION_FAILED operation=commit error=injected"
        class Child:
            log = Path("server-a.log")
            def lines(self, _seconds, _offset):
                yield line
        events = []
        record = RUNNER.wait_event(Child(), "A", RUNNER.parse_server_event,
                                   "migration_failed", 1, 0, events)
        self.assertEqual(record.kind, "migration_failed")
        self.assertEqual(len(events), 1)
        with self.assertRaises(RUNNER.MigrationError):
            RUNNER.wait_event(Child(), "A", RUNNER.parse_server_event,
                              "migration_committed", 1, 0, [])

    def test_malformed_server_tokens(self):
        base = f"player={PLAYER_UUID} transferId={TRANSFER_ID} epoch=2 target=node-b checksum={CHECKSUM}"
        cases = (
            ("LOOM_PLAYER_MIGRATION_SEALED " + base.replace("player=", "playerx="), "missing player"),
            ("LOOM_PLAYER_MIGRATION_SEALED " + base.replace(TRANSFER_ID, "ABC"), "bad transferId"),
            ("LOOM_PLAYER_MIGRATION_SEALED " + base.replace(CHECKSUM, "a" * 63), "bad checksum"),
            ("LOOM_PLAYER_MIGRATION_SEALED " + base.replace("epoch=2", "epoch=two"), "bad epoch"),
            ("LOOM_PLAYER_MIGRATION_SEALED " + base + " player=" + PLAYER_UUID, "duplicate player"),
        )
        for line, label in cases:
            with self.subTest(label=label):
                with self.assertRaises(RUNNER.MigrationError):
                    RUNNER.parse_server_event("A", line)
        admitted = (f"LOOM_PLAYER_MIGRATION_ADMITTED player={PLAYER_UUID} "
                    f"transferId={TRANSFER_ID} epoch=2 transferred=false")
        with self.assertRaises(RUNNER.MigrationError):
            RUNNER.parse_server_event("B", admitted)
        sent = (f"LOOM_PLAYER_MIGRATION_TRANSFER_SENT player={PLAYER_UUID} "
                f"transferId={TRANSFER_ID} host=127.0.0.1 port=70000")
        with self.assertRaises(RUNNER.MigrationError):
            RUNNER.parse_server_event("A", sent)

    def test_client_tokens(self):
        lines = (
            (f"LOOM_REAL_PLAYER READY name={PLAYER} uuid={PLAYER_UUID}", "client_ready"),
            (f"LOOM_REAL_PLAYER PLACED name={PLAYER} x=12808 y=101 z=12804", "client_placed"),
            (f"LOOM_REAL_PLAYER TRANSFER_REQUEST name={PLAYER} uuid={PLAYER_UUID} session=1 "
             f"host=127.0.0.1 port={TARGET_PORT}", "transfer_request"),
            (f"LOOM_REAL_PLAYER TRANSFER_CONNECT name={PLAYER} uuid={PLAYER_UUID} session=2 "
             f"host=127.0.0.1 port={TARGET_PORT} intent=transfer", "transfer_connect"),
            (f"LOOM_REAL_PLAYER RECONNECTED name={PLAYER} uuid={PLAYER_UUID} session=2",
             "client_reconnected"),
            (f"LOOM_REAL_PLAYER TRANSFERRED_READY name={PLAYER} uuid={PLAYER_UUID} session=2 "
             f"x=13318.5 y=101.0 z=12804.5", "transferred_ready"),
            (f"LOOM_REAL_PLAYER TRANSFERRED_PLACED name={PLAYER} uuid={PLAYER_UUID} session=2 "
             f"x=13320 y=101 z=12804", "transferred_placed"),
            (f"LOOM_REAL_PLAYER DISCONNECTED name={PLAYER} uuid={PLAYER_UUID} session=2",
             "client_disconnected"),
            ("LOOM_REAL_PLAYER ERROR name=" + PLAYER + " message=boom", "client_error"),
        )
        for line, kind in lines:
            with self.subTest(kind=kind):
                self.assertEqual(RUNNER.parse_client_event("C", line).kind, kind)

    def test_client_transfer_shape_is_strict(self):
        cases = (
            f"LOOM_REAL_PLAYER TRANSFER_REQUEST name={PLAYER} uuid={PLAYER_UUID} session=2 "
            f"host=127.0.0.1 port={TARGET_PORT}",
            f"LOOM_REAL_PLAYER TRANSFER_CONNECT name={PLAYER} uuid={PLAYER_UUID} session=2 "
            f"host=127.0.0.1 port={TARGET_PORT} intent=login",
            f"LOOM_REAL_PLAYER TRANSFER_CONNECT name={PLAYER} uuid={PLAYER_UUID} session=1 "
            f"host=127.0.0.1 port={TARGET_PORT} intent=transfer",
            f"LOOM_REAL_PLAYER TRANSFERRED_READY name={PLAYER} uuid={PLAYER_UUID} session=1 "
            f"x=1 y=2 z=3",
        )
        for line in cases:
            with self.subTest(line=line):
                with self.assertRaises(RUNNER.MigrationError):
                    RUNNER.parse_client_event("C", line)

    def test_audit_tokens(self):
        good = f"LOOM_GAMEPLAY_DISK_OK uuid={PLAYER_UUID} play_time=123 block=minecraft:gold_block"
        self.assertEqual(RUNNER.parse_audit_event(good).kind, "audit_ok")
        bad_block = good.replace("minecraft:gold_block", "minecraft:stone")
        with self.assertRaises(RUNNER.MigrationError):
            RUNNER.parse_audit_event(bad_block)
        zero = good.replace("play_time=123", "play_time=0")
        with self.assertRaises(RUNNER.MigrationError):
            RUNNER.parse_audit_event(zero)
        error = f"LOOM_GAMEPLAY_DISK_ERROR uuid={PLAYER_UUID} message=missing chunk"
        self.assertEqual(RUNNER.parse_audit_event(error).kind, "audit_error")

    def test_chained_tokens_require_transfer_id(self):
        lines = (
            "LOOM_PLAYER_MIGRATION_TARGET_READY player=" + PLAYER_UUID,
            "LOOM_PLAYER_MIGRATION_COMMITTED player=" + PLAYER_UUID,
            "LOOM_PLAYER_MIGRATION_TRANSFER_SENT player=" + PLAYER_UUID
            + " host=127.0.0.1 port=" + str(TARGET_PORT),
            "LOOM_PLAYER_MIGRATION_SOURCE_RELEASED player=" + PLAYER_UUID,
        )
        for line in lines:
            with self.subTest(line=line):
                with self.assertRaises(RUNNER.MigrationError):
                    RUNNER.parse_server_event("A", line)

    def test_duplicate_disconnect_lines_are_one_witness(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "server-b.log"
            path.write_text(
                PLAYER + " lost connection: Disconnected\n"
                + PLAYER + " left the game\n"
                + f"LOOM_PLAYER_MIGRATION_ADMITTED player={PLAYER_UUID} "
                  f"transferId={TRANSFER_ID} epoch=2 transferred=true\n")
            events = RUNNER.collect_server_log_events(path, "B")
            leaves = [item for item in events if item.kind == "b_player_left"]
            self.assertEqual(len(leaves), 1)

    def test_player_join_leave_tokens(self):
        self.assertEqual(RUNNER.parse_player_event("A", PLAYER + " left the game").kind,
                         "a_player_left")
        self.assertEqual(RUNNER.parse_player_event("A", PLAYER + " lost connection").kind,
                         "a_player_left")
        self.assertEqual(RUNNER.parse_player_event("B", PLAYER + " joined the game").kind,
                         "b_player_joined")
        self.assertEqual(RUNNER.parse_player_event("B", PLAYER + " left the game").kind,
                         "b_player_left")
        self.assertIsNone(RUNNER.parse_player_event("A", PLAYER + " joined the game"))

    def test_parse_fields_rejects_duplicates(self):
        with self.assertRaises(RUNNER.MigrationError):
            RUNNER.parse_fields("epoch=2 epoch=3")


class TimelineValidationTest(unittest.TestCase):
    def test_happy_timeline(self):
        summary = RUNNER.validate_migration_events(happy_events(), expectation())
        self.assertTrue(summary["validated"])
        self.assertEqual(summary["transfer_id"], TRANSFER_ID)
        self.assertEqual(summary["checksum"], CHECKSUM)
        self.assertEqual(summary["epoch"], 2)
        self.assertEqual(summary["target_port"], TARGET_PORT)
        self.assertIn("migration_sealed", summary["timeline"])

    def test_missing_stage_fails(self):
        for kind in RUNNER.REQUIRED_EVENT_KINDS:
            with self.subTest(missing=kind):
                with self.assertRaises(RUNNER.MigrationError):
                    RUNNER.validate_migration_events(without_event(happy_events(), kind),
                                                      expectation())

    def test_stage_order_violations_fail(self):
        for first, second in RUNNER.REQUIRED_ORDER:
            events = copy_events(happy_events())
            first_index = next(i for i, item in enumerate(events) if item.kind == first)
            second_index = next(i for i, item in enumerate(events) if item.kind == second)
            events[first_index], events[second_index] = events[second_index], events[first_index]
            with self.subTest(first=first, second=second):
                with self.assertRaises(RUNNER.MigrationError):
                    RUNNER.validate_migration_events(events, expectation())

    def test_duplicate_stage_fails(self):
        events = happy_events()
        events.append(event("migration_sealed", player=PLAYER_UUID, transferId=TRANSFER_ID,
                            epoch="2", target="node-b", checksum=CHECKSUM))
        with self.assertRaises(RUNNER.MigrationError):
            RUNNER.validate_migration_events(events, expectation())

    def test_wrong_player_uuid_fails(self):
        other = str(uuid.uuid4())
        for kind in ("migration_sealed", "migration_admitted", "transfer_request",
                     "migration_source_released"):
            with self.subTest(kind=kind):
                field = "uuid" if kind == "transfer_request" else "player"
                events = replace_event(happy_events(), kind, **{field: other})
                with self.assertRaises(RUNNER.MigrationError):
                    RUNNER.validate_migration_events(events, expectation())

    def test_transfer_id_mismatch_fails(self):
        events = replace_event(happy_events(), "migration_committed",
                               transferId="f" * 32)
        with self.assertRaises(RUNNER.MigrationError):
            RUNNER.validate_migration_events(events, expectation())

    def test_epoch_mismatch_fails(self):
        cases = (
            ("migration_sealed", "3"),
            ("migration_target_ready", "1"),
            ("migration_committed", "1"),
            ("migration_admitted", "3"),
        )
        for kind, epoch in cases:
            with self.subTest(kind=kind):
                events = replace_event(happy_events(), kind, epoch=epoch)
                with self.assertRaises(RUNNER.MigrationError):
                    RUNNER.validate_migration_events(events, expectation())

    def test_checksum_fails(self):
        invalid = replace_event(happy_events(), "migration_sealed", checksum="a" * 63)
        with self.assertRaises(RUNNER.MigrationError):
            RUNNER.validate_migration_events(invalid, expectation())
        mismatch = replace_event(happy_events(), "migration_target_ready", checksum="b" * 64)
        with self.assertRaises(RUNNER.MigrationError):
            RUNNER.validate_migration_events(mismatch, expectation())

    def test_destination_mapping_fails(self):
        cases = (
            ("migration_transfer_sent", {"host": "127.0.0.2"}),
            ("migration_transfer_sent", {"port": "25565"}),
            ("transfer_request", {"host": "127.0.0.2"}),
            ("transfer_request", {"port": "25565"}),
            ("transfer_connect", {"host": "127.0.0.2"}),
            ("transferred_ready", {"x": "13319.5"}),
            ("transferred_ready", {"y": "102.0"}),
            ("transferred_ready", {"z": "12805.5"}),
        )
        for kind, fields in cases:
            with self.subTest(kind=kind, fields=fields):
                events = replace_event(happy_events(), kind, **fields)
                with self.assertRaises(RUNNER.MigrationError):
                    RUNNER.validate_migration_events(events, expectation())

    def test_transfer_intent_is_required(self):
        events = replace_event(happy_events(), "transfer_connect", intent="login")
        with self.assertRaises(RUNNER.MigrationError):
            RUNNER.validate_migration_events(events, expectation())

    def test_session_numbers_are_enforced(self):
        cases = (
            ("transfer_request", {"session": "2"}),
            ("transfer_connect", {"session": "1"}),
            ("client_reconnected", {"session": "1"}),
            ("transferred_ready", {"session": "1"}),
            ("transferred_placed", {"session": "1"}),
        )
        for kind, fields in cases:
            with self.subTest(kind=kind):
                events = replace_event(happy_events(), kind, **fields)
                with self.assertRaises(RUNNER.MigrationError):
                    RUNNER.validate_migration_events(events, expectation())

    def test_ordinary_rejoin_timeline_is_rejected(self):
        # Same UUID, no migration stage, just the player leaving A and joining B.
        events = [
            event("client_ready", "C", name=PLAYER, uuid=PLAYER_UUID),
            event("client_placed", "C", name=PLAYER, x="12808", y="101", z="12804"),
            event("b_player_joined", "B", name=PLAYER),
            event("a_player_left", name=PLAYER),
            event("b_player_left", "B", name=PLAYER),
        ]
        with self.assertRaises(RUNNER.MigrationError):
            RUNNER.validate_migration_events(events, expectation())

    def test_plain_login_is_rejected(self):
        # A normal rejoin has no TRANSFER_REQUEST/TRANSFER_CONNECT at all.
        for kind in ("transfer_request", "transfer_connect", "client_reconnected"):
            with self.subTest(missing=kind):
                events = without_event(happy_events(), kind)
                with self.assertRaises(RUNNER.MigrationError):
                    RUNNER.validate_migration_events(events, expectation())

    def test_client_restart_is_rejected(self):
        events = happy_events()
        events.insert(1, event("client_ready", "C", name=PLAYER, uuid=PLAYER_UUID))
        with self.assertRaises(RUNNER.MigrationError):
            RUNNER.validate_migration_events(events, expectation())
        self.assertRaises(RUNNER.MigrationError, RUNNER.validate_log_record_counts,
                          events, [], [])

    def test_early_transfer_is_rejected(self):
        events = copy_events(happy_events())
        transfer = next(item for item in events if item.kind == "transfer_request")
        events.remove(transfer)
        events.insert(1, transfer)
        with self.assertRaises(RUNNER.MigrationError):
            RUNNER.validate_migration_events(events, expectation())

    def test_early_client_disconnect_is_rejected(self):
        events = move_event(happy_events(), "client_disconnected", 1)
        with self.assertRaises(RUNNER.MigrationError):
            RUNNER.validate_migration_events(events, expectation())

    def test_a_left_before_transfer_is_rejected(self):
        events = move_event(happy_events(), "a_player_left", 2)
        with self.assertRaises(RUNNER.MigrationError):
            RUNNER.validate_migration_events(events, expectation())

    def test_b_join_without_admitted_is_rejected(self):
        with self.assertRaises(RUNNER.MigrationError):
            RUNNER.validate_migration_events(without_event(happy_events(), "migration_admitted"),
                                              expectation())

    def test_second_session_disconnect_required(self):
        events = replace_event(happy_events(), "client_disconnected", session="1")
        with self.assertRaises(RUNNER.MigrationError):
            RUNNER.validate_migration_events(events, expectation())

    def test_unexpected_failure_records_fail(self):
        for kind in ("migration_failed", "client_error"):
            with self.subTest(kind=kind):
                events = happy_events()
                events.append(event(kind, "A"))
                with self.assertRaises(RUNNER.MigrationError):
                    RUNNER.validate_migration_events(events, expectation())

    def test_log_record_counts(self):
        a_events = [item for item in happy_events() if item.side == "A"]
        b_events = [item for item in happy_events() if item.side == "B"]
        c_events = [item for item in happy_events() if item.side == "C"]
        counts = RUNNER.validate_log_record_counts(a_events, b_events, c_events)
        self.assertEqual(counts["client_ready"], 1)
        # Two ordinary leave lines are the same witness and must not fail.
        RUNNER.validate_log_record_counts(
            a_events, b_events + [event("a_player_left", name=PLAYER)], c_events)
        # A duplicated migration stage is still fatal.
        self.assertRaises(RUNNER.MigrationError, RUNNER.validate_log_record_counts,
                          a_events + [event("migration_sealed", player=PLAYER_UUID,
                                            transferId=TRANSFER_ID, epoch="2",
                                            target="node-b", checksum=CHECKSUM)],
                          b_events, c_events)


def recovery_events():
    normal = happy_events()
    return [
        *normal[:7],
        event("transfer_hold", "C", name=PLAYER, uuid=PLAYER_UUID, session="1",
              host="127.0.0.1", port=str(TARGET_PORT)),
        normal[12], normal[13],
        event("migration_target_ready", "B", player=PLAYER_UUID, transferId=TRANSFER_ID,
              epoch="2", checksum=CHECKSUM),
        event("login_connect", "C", name=PLAYER, uuid=PLAYER_UUID, session="2",
              host="127.0.0.1", port=str(TARGET_PORT), intent="login"),
        normal[8],
        event("recovery_admitted", "B", player=PLAYER_UUID, transferId=TRANSFER_ID,
              epoch="2", checksum=CHECKSUM, resumed="true"),
        normal[9], normal[10], normal[11], normal[14],
        event("login_connect", "C", name=PLAYER, uuid=PLAYER_UUID, session="3",
              host="127.0.0.1", port=str(TARGET_PORT), intent="login"),
        event("client_reconnected", "C", name=PLAYER, uuid=PLAYER_UUID, session="3"),
        event("transferred_ready", "C", name=PLAYER, uuid=PLAYER_UUID, session="3",
              x="13319.5", y="101.0", z="12803.5"),
        event("client_disconnected", "C", name=PLAYER, uuid=PLAYER_UUID, session="3"),
        normal[16],
    ]


class RecoveryTimelineTest(unittest.TestCase):
    def test_explicit_recovery_timeline_passes(self):
        summary = RUNNER.validate_recovery_events(recovery_events(), expectation())
        self.assertTrue(summary["recovery"])
        self.assertEqual(len(summary["timeline"]), 23)
        self.assertEqual(summary["transfer_id"], TRANSFER_ID)

    def test_recovery_rejects_transfer_intent_and_wrong_final_session(self):
        wrong_intent = copy_events(recovery_events())
        wrong_intent[11].fields["intent"] = "transfer"
        with self.assertRaises(RUNNER.MigrationError):
            RUNNER.validate_recovery_events(wrong_intent, expectation())
        wrong_session = copy_events(recovery_events())
        wrong_session[-2].fields["session"] = "2"
        with self.assertRaises(RUNNER.MigrationError):
            RUNNER.validate_recovery_events(wrong_session, expectation())

    def test_recovery_parser_is_separate_from_normal_session_rules(self):
        line = (f"LOOM_REAL_PLAYER TRANSFERRED_READY name={PLAYER} uuid={PLAYER_UUID} "
                "session=3 x=13318.5 y=101.0 z=12804.5")
        with self.assertRaises(RUNNER.MigrationError):
            RUNNER.parse_client_event("C", line)
        self.assertEqual(RUNNER.parse_recovery_client_event("C", line).kind,
                         "transferred_ready")
        login = (f"LOOM_REAL_PLAYER LOGIN_CONNECT name={PLAYER} uuid={PLAYER_UUID} "
                 f"session=2 host=127.0.0.1 port={TARGET_PORT} intent=login")
        self.assertEqual(RUNNER.parse_recovery_client_event("C", login).kind, "login_connect")
        with self.assertRaises(RUNNER.MigrationError):
            RUNNER.parse_recovery_client_event("C", login.replace("intent=login", "intent=transfer"))

    def test_wait_client_event_uses_the_selected_parser(self):
        class StubClient:
            name = "stub"
            def wait_for_text(self, needle, seconds):
                return (f"LOOM_REAL_PLAYER TRANSFER_HOLD name={PLAYER} uuid={PLAYER_UUID} "
                        f"session=1 host=127.0.0.1 port={TARGET_PORT}")
        events = []
        record = RUNNER.wait_client_event(StubClient(), RUNNER.TRANSFER_HOLD_TOKEN,
                                          "transfer_hold", 1, events,
                                          parser=RUNNER.parse_recovery_client_event)
        self.assertEqual(record.kind, "transfer_hold")
        self.assertEqual(len(events), 1)

    def test_normal_log_collector_remains_on_normal_parser(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "client.log"
            path.write_text(f"LOOM_REAL_PLAYER READY name={PLAYER} uuid={PLAYER_UUID}\n")
            records = RUNNER.collect_client_log_events(path)
        self.assertEqual([record.kind for record in records], ["client_ready"])

    def test_recovery_client_options_are_opt_in(self):
        normal = RUNNER.client_command(["gradle"], TARGET_PORT)
        self.assertNotIn("--recovery-login", normal[-1])
        recovery = RUNNER.client_command(["gradle"], TARGET_PORT, recovery=True)
        self.assertIn("--pause-before-transfer", recovery[-1])
        self.assertIn("--recovery-login", recovery[-1])


class LogFileOrderTest(unittest.TestCase):
    def split_logs(self, events):
        return ([item for item in events if item.side == "A"],
                [item for item in events if item.side == "B"],
                [item for item in events if item.side == "C"])

    def test_happy_log_file_order(self):
        a_events, b_events, c_events = self.split_logs(happy_events())
        RUNNER.validate_log_record_order(a_events, b_events, c_events)
        RUNNER.validate_log_record_order([], [], [])

    def test_source_commit_after_transfer_is_rejected(self):
        a_events, b_events, c_events = self.split_logs(happy_events())
        committed = next(i for i, item in enumerate(a_events) if item.kind == "migration_committed")
        sent = next(i for i, item in enumerate(a_events) if item.kind == "migration_transfer_sent")
        a_events[committed], a_events[sent] = a_events[sent], a_events[committed]
        with self.assertRaises(RUNNER.MigrationError):
            RUNNER.validate_log_record_order(a_events, b_events, c_events)

    def test_client_transfer_before_commit_is_rejected(self):
        a_events, b_events, c_events = self.split_logs(happy_events())
        request = next(i for i, item in enumerate(c_events) if item.kind == "transfer_request")
        placed = next(i for i, item in enumerate(c_events) if item.kind == "client_placed")
        c_events[request], c_events[placed] = c_events[placed], c_events[request]
        with self.assertRaises(RUNNER.MigrationError):
            RUNNER.validate_log_record_order(a_events, b_events, c_events)

    def test_target_admitted_before_target_ready_is_rejected(self):
        a_events, b_events, c_events = self.split_logs(happy_events())
        ready = next(i for i, item in enumerate(b_events) if item.kind == "migration_target_ready")
        admitted = next(i for i, item in enumerate(b_events) if item.kind == "migration_admitted")
        b_events[ready], b_events[admitted] = b_events[admitted], b_events[ready]
        with self.assertRaises(RUNNER.MigrationError):
            RUNNER.validate_log_record_order(a_events, b_events, c_events)


class StatsValidationTest(unittest.TestCase):
    def test_valid_growth(self):
        result = RUNNER.validate_stats(100, 120, 140)
        self.assertEqual(result["growth"], 20)

    def test_regression_rejected(self):
        self.assertRaises(RUNNER.MigrationError, RUNNER.validate_stats, 200, 100, 150)

    def test_reset_rejected(self):
        self.assertRaises(RUNNER.MigrationError, RUNNER.validate_stats, 500, 0, 40)

    def test_non_positive_rejected(self):
        self.assertRaises(RUNNER.MigrationError, RUNNER.validate_stats, 0, 10, 20)

    def test_equal_after_stop_is_allowed(self):
        result = RUNNER.validate_stats(100, 120, 120)
        self.assertEqual(result["play_time_target_after_stop"], 120)

    def test_after_stop_regression_rejected(self):
        self.assertRaises(RUNNER.MigrationError, RUNNER.validate_stats, 100, 120, 110)

    def test_non_integer_rejected(self):
        self.assertRaises(RUNNER.MigrationError, RUNNER.validate_stats, "x", 120, 140)


class SourceDigestTest(unittest.TestCase):
    def test_unchanged_and_changed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            data = root / "world" / "players" / "data"
            stats = root / "world" / "players" / "stats"
            advancements = root / "world" / "players" / "advancements"
            for path in (data, stats, advancements):
                path.mkdir(parents=True, exist_ok=True)
            (data / (PLAYER_UUID + ".dat")).write_bytes(b"\x1f\x8bplayer")
            (stats / (PLAYER_UUID + ".json")).write_text('{"stats":{}}')
            baseline = RUNNER.wait_player_files(root, PLAYER_UUID, seconds=1)
            RUNNER.validate_source_unchanged(baseline, RUNNER.snapshot_player_files(root, PLAYER_UUID))
            (stats / (PLAYER_UUID + ".json")).write_text('{"stats":{"late":1}}')
            with self.assertRaises(RUNNER.MigrationError):
                RUNNER.validate_source_unchanged(baseline, RUNNER.snapshot_player_files(root, PLAYER_UUID))

    def test_incomplete_baseline_rejected(self):
        with self.assertRaises(RUNNER.MigrationError):
            RUNNER.validate_source_unchanged({"player_data": None, "stats": "x"},
                                              {"player_data": None, "stats": "x"})

    def test_missing_files_timeout(self):
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises(RUNNER.MigrationError):
                RUNNER.wait_player_files(directory, PLAYER_UUID, seconds=0.2)


class NegativeAuditTest(unittest.TestCase):
    def test_missing_chunk_failure_is_accepted(self):
        text = (f"LOOM_GAMEPLAY_DISK_ERROR uuid={PLAYER_UUID} "
                f"message=missing persisted target chunk 832,800 in srv/world/region")
        self.assertEqual(RUNNER.validate_negative_audit(1, text, "source"), text)

    def test_wrong_block_failure_is_accepted(self):
        text = (f"LOOM_GAMEPLAY_DISK_ERROR uuid={PLAYER_UUID} "
                f"message=target block 13320,101,12804 is minecraft:stone, "
                f"expected minecraft:gold_block")
        self.assertEqual(RUNNER.validate_negative_audit(1, text, "source"), text)

    def test_source_success_is_rejected(self):
        self.assertRaises(RUNNER.MigrationError, RUNNER.validate_negative_audit, 0,
                          "LOOM_GAMEPLAY_DISK_OK uuid=x play_time=1 block=minecraft:gold_block",
                          "source")

    def test_playerdata_mapping_failure_is_rejected(self):
        text = (f"LOOM_GAMEPLAY_DISK_ERROR uuid={PLAYER_UUID} "
                f"message=playerdata Pos Loom Region is 100,100, expected 104,100")
        self.assertRaises(RUNNER.MigrationError, RUNNER.validate_negative_audit, 1, text,
                          "source")

    def test_failure_without_block_evidence_is_rejected(self):
        text = f"LOOM_GAMEPLAY_DISK_ERROR uuid={PLAYER_UUID} message=totally unrelated"
        self.assertRaises(RUNNER.MigrationError, RUNNER.validate_negative_audit, 1, text,
                          "source")


class FixtureValidationTest(unittest.TestCase):
    def test_valid_fixture(self):
        RUNNER.validate_fixture()

    def test_overlapping_regions_rejected(self):
        self.assertRaises(RUNNER.MigrationError, RUNNER.validate_fixture,
                          target_region=(101, 100))

    def test_same_region_rejected(self):
        self.assertRaises(RUNNER.MigrationError, RUNNER.validate_fixture,
                          target_region=(100, 100))

    def test_wrong_spawn_region_rejected(self):
        self.assertRaises(RUNNER.MigrationError, RUNNER.validate_fixture,
                          target_spawn=(12806.5, 101.0, 12804.5))

    def test_wrong_chunk_rejected(self):
        self.assertRaises(RUNNER.MigrationError, RUNNER.validate_fixture,
                          second_chunk=(800, 800))

    def test_target_outside_air_rejected(self):
        self.assertRaises(RUNNER.MigrationError, RUNNER.validate_fixture,
                          second_target=(13320, 200, 12804))


class ConfigurationTest(unittest.TestCase):
    def test_formal_configuration(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "server"
            RUNNER.render_migration_server_files(root, "node-a", 25565, "127.0.0.1:50051",
                                                  ["100,100"])
            RUNNER.assert_migration_configuration(root, "node-a", "100,100")
            text = (root / "shreddedpaper.yml").read_text()
            self.assertIn("player-migration-enabled: true", text)
            self.assertIn("write-player-saves-async: false", text)
            self.assertIn('owned-regions: ["100,100"]', text)
            properties = (root / "server.properties").read_text()
            self.assertIn("accepts-transfers=true", properties)

    def test_missing_migration_flag_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "server"
            RUNNER.render_migration_server_files(root, "node-a", 25565, "127.0.0.1:50051",
                                                  ["100,100"])
            config = root / "shreddedpaper.yml"
            config.write_text(config.read_text().replace("  player-migration-enabled: true\n", ""))
            self.assertRaises(RUNNER.MigrationError, RUNNER.assert_migration_configuration,
                              root, "node-a", "100,100")

    def test_missing_accepts_transfers_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "server"
            RUNNER.render_migration_server_files(root, "node-b", 25565, "127.0.0.1:50052",
                                                  ["104,100"])
            properties = root / "server.properties"
            properties.write_text(properties.read_text().replace("accepts-transfers=true\n", ""))
            self.assertRaises(RUNNER.MigrationError, RUNNER.assert_migration_configuration,
                              root, "node-b", "104,100")


class ForbiddenScanTest(unittest.TestCase):
    def test_clean_log_passes(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "clean.log"
            path.write_text("ordinary gameplay log\n")
            RUNNER.scan_migration_forbidden([path])

    def test_fail_stop_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "bad.log"
            path.write_text("LOOM_GAMEPLAY_FAIL_STOP world=minecraft:overworld\n")
            self.assertRaises(RUNNER.MigrationError, RUNNER.scan_migration_forbidden, [path])

    def test_migration_failure_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "bad.log"
            path.write_text("LOOM_PLAYER_MIGRATION_FAILED player=x reason=y\n")
            self.assertRaises(RUNNER.MigrationError, RUNNER.scan_migration_forbidden, [path])

    def test_movement_rejection_and_correction_rejected(self):
        for literal in ("moved too quickly!", "position correction"):
            with tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / "bad.log"
                path.write_text(literal + "\n")
                with self.subTest(literal=literal):
                    self.assertRaises(RUNNER.MigrationError, RUNNER.scan_migration_forbidden,
                                      [path])


class RunnerConstantsTest(unittest.TestCase):
    def test_player_only_fixture_is_disjoint(self):
        self.assertNotEqual(RUNNER.SOURCE_REGION, RUNNER.TARGET_REGION)
        self.assertEqual(RUNNER.PLAYER_NAME, PLAYER)
        self.assertEqual(RUNNER.EXPECTED_SESSION_EPOCH, 2)

    def test_audit_wiring_uses_second_target(self):
        command = RUNNER.audit_command(["gradlew"], "srv/server-b", PLAYER_UUID,
                                       RUNNER.SECOND_CHUNK, RUNNER.SECOND_TARGET)
        arguments = command[-1]
        self.assertIn("832 800", arguments)
        self.assertIn("13320 101 12804", arguments)
        self.assertIn(PLAYER_UUID, arguments)

    def test_client_command_uses_transfer_options(self):
        command = RUNNER.client_command(["gradlew"], 25566)
        arguments = command[-1]
        self.assertIn("--place-after-transfer", arguments)
        self.assertIn("--expect-transfer-pos", arguments)
        self.assertIn("--require-transfer", arguments)
        self.assertIn("LoomMigrateA", arguments)

    def test_runner_does_not_support_a_partial_pass(self):
        # A validator failure must raise; there is no boolean "best effort" path.
        with self.assertRaises(RUNNER.MigrationError):
            RUNNER.validate_migration_events(happy_events()[:3], expectation())


if __name__ == "__main__":
    unittest.main()
