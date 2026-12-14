#!/usr/bin/env python3
"""Focused regression tests for the real-player acceptance harness contracts.

Run with the Python standard library only; no Gradle, Maven, control plane, or
Minecraft server is started, so this test is fast and safe next to a real
acceptance run:

    python3 -I scripts/test_real_player_acceptance_test.py -v

The two existing runners are loaded by path because ``python3 -I`` does not put
this script's directory on ``sys.path``.

Covered contracts:

* ``LOOM_REGION_QUIT`` must carry a canonical player UUID (no anonymous or
  player-name fallback), ``region=101,100``, ``sourceRegion=100,100``, explicit
  ``present=false``/``sourcePresent=false``, boolean
  ``regionMissing``/``sourceRegionMissing``, and exactly one such record inside
  the post-disconnect byte range; records before that byte offset are not quit
  evidence.
* ``terminate_process_group`` and the ``close()`` paths of ``GradleProcess`` and
  ``ClientProcess`` reap a child that survives its already-exited
  ``start_new_session`` launcher.  Only the owned process group is signalled and
  a child is only killed by PID when it still belongs to that group, so the test
  process, its group, and unrelated processes are never targeted.
"""

import importlib.util
import os
from pathlib import Path
import shlex
import signal
import subprocess
import sys
import tempfile
import time
import types
import unittest
import uuid as uuidlib
from unittest import mock


SCRIPT_DIR = Path(__file__).resolve().parent
PLAYER_UUID = "3f2504e0-4f89-11d3-9a0c-0305e82c3301"
OTHER_UUID = "0f8fad5b-d9cb-469f-a165-70867728950e"
QUIT_FIELDS = (
    ("player", PLAYER_UUID),
    ("region", "101,100"),
    ("present", "false"),
    ("regionMissing", "false"),
    ("sourceRegion", "100,100"),
    ("sourcePresent", "false"),
    ("sourceRegionMissing", "false"),
)


def load_module(filename, name):
    """Load an existing helper module by path, compatible with python3 -I."""
    spec = importlib.util.spec_from_file_location(name, SCRIPT_DIR / filename)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load the integration helper {filename}")
    module = importlib.util.module_from_spec(spec)
    previous = sys.dont_write_bytecode
    sys.dont_write_bytecode = True
    try:
        spec.loader.exec_module(module)
    finally:
        sys.dont_write_bytecode = previous
    return module


GAMEPLAY = load_module("test_real_player_gameplay.py", "_loom_acceptance_gameplay")
CROSSING = load_module("test_real_player_region_crossing.py", "_loom_acceptance_crossing")


def quit_line(**overrides):
    """Render one LOOM_REGION_QUIT record; a value of None removes the field."""
    fields = dict(QUIT_FIELDS)
    for name, value in overrides.items():
        if value is None:
            fields.pop(name, None)
        else:
            fields[name] = value
    return CROSSING.QUIT_TOKEN + " " + " ".join(
        f"{name}={value}" for name, value in fields.items())


class _FakeProcess:
    """The small part of subprocess.Popen that await_quit_record inspects."""

    def __init__(self, exit_code=None):
        self._exit_code = exit_code

    def poll(self):
        return self._exit_code


class _FakeServer:
    def __init__(self, log, exit_code=None):
        self.log = Path(log)
        self.process = _FakeProcess(exit_code)


class QuitRecordContractTest(unittest.TestCase):
    """LOOM_REGION_QUIT parsing and validation contracts."""

    def test_acceptance_fixture_regions_are_unchanged(self):
        self.assertEqual(CROSSING.QUIT_TOKEN, "LOOM_REGION_QUIT")
        self.assertEqual(CROSSING.REGION_FROM, (100, 100))
        self.assertEqual(CROSSING.REGION_TO, (101, 100))
        self.assertEqual(dict(QUIT_FIELDS)["region"], "101,100")
        self.assertEqual(dict(QUIT_FIELDS)["sourceRegion"], "100,100")

    def test_valid_quit_record_is_accepted(self):
        record = CROSSING.parse_quit_line(quit_line())
        self.assertIsNotNone(record)
        self.assertEqual(record.player, PLAYER_UUID)
        self.assertEqual(record.region, CROSSING.REGION_TO)
        self.assertFalse(record.present)
        self.assertFalse(record.source_present)
        self.assertFalse(record.region_missing)
        self.assertIs(CROSSING.validate_quit([record], PLAYER_UUID, required=True), record)

    def test_uppercase_boolean_values_are_normalized(self):
        record = CROSSING.parse_quit_line(quit_line(
            present="FALSE", regionMissing="TRUE",
            sourcePresent="False", sourceRegionMissing="true"))
        self.assertIsNotNone(record)
        self.assertFalse(record.present)
        self.assertTrue(record.region_missing)
        self.assertFalse(record.source_present)
        CROSSING.validate_quit([record], PLAYER_UUID, required=True)

    def test_region_missing_suffix_values_are_accepted(self):
        for missing in ("false", "true"):
            with self.subTest(regionMissing=missing):
                record = CROSSING.parse_quit_line(quit_line(
                    regionMissing=missing, sourceRegionMissing=missing))
                self.assertIsNotNone(record)
                self.assertEqual(record.region_missing, missing == "true")
                CROSSING.validate_quit([record], PLAYER_UUID, required=True)

    def test_uppercase_uuid_is_normalized_to_canonical_form(self):
        record = CROSSING.parse_quit_line(quit_line(player=PLAYER_UUID.upper()))
        self.assertIsNotNone(record)
        self.assertEqual(record.player, str(uuidlib.UUID(PLAYER_UUID.upper())))
        self.assertEqual(record.player, PLAYER_UUID)
        CROSSING.validate_quit([record], PLAYER_UUID, required=True)

    def test_unrelated_log_lines_are_ignored(self):
        self.assertIsNone(CROSSING.parse_quit_line("ordinary server log line"))

    def assert_parse_rejected(self, line, needle):
        with self.assertRaises(RuntimeError) as caught:
            CROSSING.parse_quit_line(line)
        self.assertIn(needle, str(caught.exception))

    def test_anonymous_player_is_rejected(self):
        self.assert_parse_rejected(quit_line(player="anonymous"), "invalid player UUID")

    def test_player_name_alias_is_rejected(self):
        for name in (GAMEPLAY.PLAYER_NAME_A, CROSSING.PLAYER_NAME):
            with self.subTest(player=name):
                self.assert_parse_rejected(
                    quit_line(player=name), "invalid player UUID")

    def test_missing_player_is_rejected(self):
        self.assert_parse_rejected(quit_line(player=None), "missing player=")

    def test_duplicate_player_is_rejected(self):
        self.assert_parse_rejected(
            quit_line() + f" player={OTHER_UUID}", "repeats player=")

    def test_wrong_region_is_rejected(self):
        cases = {
            "100,100": "quit record covers",
            "104,100": "quit record covers",
            "101,101": "quit record covers",
            "101": "quit region is not an x,z Region pair",
            "101,100,2": "quit region is not an x,z Region pair",
            "RegionPos[101,100]": "quit region is not an x,z Region pair",
        }
        for region, needle in cases.items():
            with self.subTest(region=region):
                self.assert_parse_rejected(quit_line(region=region), needle)

    def test_wrong_source_region_is_rejected(self):
        cases = {
            "101,100": "quit record covers",
            "100,101": "quit record covers",
            "100": "quit sourceRegion is not an x,z Region pair",
        }
        for region, needle in cases.items():
            with self.subTest(sourceRegion=region):
                self.assert_parse_rejected(quit_line(sourceRegion=region), needle)

    def test_destination_present_is_rejected(self):
        for raw in ("true", "0", "no", "maybe"):
            with self.subTest(present=raw):
                self.assert_parse_rejected(
                    quit_line(present=raw), "must explicitly report present=false")

    def test_source_present_is_rejected(self):
        self.assert_parse_rejected(
            quit_line(sourcePresent="true"), "must explicitly report sourcePresent=false")
        for raw in ("1", "yes", "maybe"):
            with self.subTest(sourcePresent=raw):
                self.assert_parse_rejected(
                    quit_line(sourcePresent=raw), "non-boolean sourcePresent=")

    def test_non_boolean_suffix_fields_are_rejected(self):
        for name in ("regionMissing", "sourceRegionMissing"):
            for raw in ("1", "yes", "maybe"):
                with self.subTest(field=name, value=raw):
                    self.assert_parse_rejected(
                        quit_line(**{name: raw}), f"non-boolean {name}=")

    def test_missing_fields_are_rejected(self):
        for name in ("player", "region", "present", "regionMissing",
                     "sourceRegion", "sourcePresent", "sourceRegionMissing"):
            with self.subTest(field=name):
                self.assert_parse_rejected(
                    quit_line(**{name: None}), f"missing {name}=")

    def test_error_words_are_rejected(self):
        self.assert_parse_rejected(
            quit_line() + " error=none", "reports an error or exception")

    def test_validate_quit_rejects_identity_mismatch(self):
        record = CROSSING.parse_quit_line(quit_line())
        for expected in (OTHER_UUID, GAMEPLAY.PLAYER_NAME_A, CROSSING.PLAYER_NAME):
            with self.subTest(expected=expected):
                with self.assertRaises(RuntimeError) as caught:
                    CROSSING.validate_quit([record], expected, required=True)
                self.assertIn("does not match the real client UUID", str(caught.exception))

    def test_validate_quit_requires_exactly_one_record(self):
        with self.assertRaises(RuntimeError) as caught:
            CROSSING.validate_quit([], PLAYER_UUID, required=True)
        self.assertIn("found none", str(caught.exception))
        self.assertIsNone(CROSSING.validate_quit([], PLAYER_UUID, required=False))
        record = CROSSING.parse_quit_line(quit_line())
        with self.assertRaises(RuntimeError) as caught:
            CROSSING.validate_quit([record, record], PLAYER_UUID, required=True)
        self.assertIn("expected exactly one", str(caught.exception))

    def test_validate_quit_rejects_residual_membership(self):
        cases = {
            "destination present": CROSSING.Quit(
                PLAYER_UUID, CROSSING.REGION_TO, True, False, False),
            "source present": CROSSING.Quit(
                PLAYER_UUID, CROSSING.REGION_TO, False, False, True),
            "wrong destination region": CROSSING.Quit(
                PLAYER_UUID, CROSSING.REGION_FROM, False, False, False),
        }
        for label, record in cases.items():
            with self.subTest(case=label):
                with self.assertRaises(RuntimeError) as caught:
                    CROSSING.validate_quit([record], PLAYER_UUID, required=True)
                self.assertIn("does not prove removal", str(caught.exception))

    def test_collect_records_finds_one_quit_and_rejects_malformed_quit(self):
        text = "starting\n" + quit_line() + "\nDone (1.0s)!\n"
        memberships, leases, quits = CROSSING.collect_records(text)
        self.assertEqual(memberships, [])
        self.assertEqual(leases, [])
        self.assertEqual(len(quits), 1)
        with self.assertRaises(RuntimeError):
            CROSSING.collect_records(quit_line(region="100,100") + "\n")


class AwaitQuitRecordTest(unittest.TestCase):
    """await_quit_record only accepts the post-disconnect byte range."""

    def setUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="loom-acceptance-quit-")
        self.addCleanup(self._temp.cleanup)
        self.log = Path(self._temp.name) / "server.log"
        self.log.write_bytes(b"")

    def append(self, text):
        with self.log.open("ab") as handle:
            handle.write(text.encode("utf-8"))

    def test_read_log_since_uses_byte_offsets(self):
        prefix = b"before\n"
        self.log.write_bytes(prefix + "记录\n".encode("utf-8") + b"tail\n")
        child = types.SimpleNamespace(log=self.log)
        self.assertEqual(
            GAMEPLAY.read_log_since(child, len(prefix)), "记录\ntail\n")

    def test_accepts_record_only_after_offset(self):
        prefix = (quit_line(player=OTHER_UUID) + "\n" + "无关记录\n").encode("utf-8")
        self.log.write_bytes(prefix)
        offset = len(prefix)
        suffix = quit_line() + "\n"
        self.append(suffix)
        record, text = CROSSING.await_quit_record(
            _FakeServer(self.log), PLAYER_UUID, offset, seconds=2)
        self.assertEqual(record.player, PLAYER_UUID)
        self.assertEqual(text, suffix)
        self.assertNotIn(OTHER_UUID, text)
        self.assertNotIn("无关记录", text)

    def test_ignores_record_before_offset(self):
        self.append(quit_line() + "\n")
        offset = self.log.stat().st_size
        with self.assertRaises(RuntimeError) as caught:
            CROSSING.await_quit_record(
                _FakeServer(self.log), PLAYER_UUID, offset, seconds=0.3)
        self.assertIn("timed out after", str(caught.exception))

    def test_reports_server_exit_before_record(self):
        with self.assertRaises(RuntimeError) as caught:
            CROSSING.await_quit_record(
                _FakeServer(self.log, exit_code=1), PLAYER_UUID, 0, seconds=5)
        self.assertIn("exited before logging", str(caught.exception))

    def test_rejects_duplicate_post_disconnect_records(self):
        self.append((quit_line() + "\n") * 2)
        with self.assertRaises(RuntimeError) as caught:
            CROSSING.await_quit_record(
                _FakeServer(self.log), PLAYER_UUID, 0, seconds=2)
        self.assertIn("expected exactly one", str(caught.exception))

    def test_rejects_region_error_after_offset(self):
        self.append("LOOM_REGION_ERROR observer failure\n" + quit_line() + "\n")
        with self.assertRaises(RuntimeError) as caught:
            CROSSING.await_quit_record(
                _FakeServer(self.log), PLAYER_UUID, 0, seconds=2)
        self.assertIn("LOOM_REGION_ERROR", str(caught.exception))

    def test_rejects_other_player_after_offset(self):
        self.append(quit_line(player=OTHER_UUID) + "\n")
        with self.assertRaises(RuntimeError) as caught:
            CROSSING.await_quit_record(
                _FakeServer(self.log), PLAYER_UUID, 0, seconds=2)
        self.assertIn("does not match the real client UUID", str(caught.exception))

    def test_rejects_wrong_region_after_offset(self):
        self.append(quit_line(region="100,100") + "\n")
        with self.assertRaises(RuntimeError) as caught:
            CROSSING.await_quit_record(
                _FakeServer(self.log), PLAYER_UUID, 0, seconds=2)
        self.assertIn("quit record covers", str(caught.exception))


class GradleCommandTest(unittest.TestCase):
    def test_custom_gradle_command_disables_the_shared_html_report(self):
        with mock.patch.dict(os.environ, {"LOOM_GRADLE_CMD": "gradle --no-daemon"}):
            self.assertEqual(
                GAMEPLAY.gradle_prefix(), ["gradle", "--no-daemon", "--no-problems-report"])


def process_is_alive(pid):
    """True when PID is a live non-zombie process; this never signals it."""
    try:
        stat = Path(f"/proc/{pid}/stat").read_text()
    except OSError:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return False
        except PermissionError:
            return True
        return True
    try:
        state = stat.rsplit(")", 1)[1].split()[0]
    except IndexError:
        return True
    return state != "Z"


def wait_until(predicate, timeout=15.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return predicate()


class ProcessGroupReapingTest(unittest.TestCase):
    """terminate_process_group/close must reap children after launcher exit."""

    def setUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="loom-acceptance-pg-")
        self.root = Path(self._temp.name)
        self.pidfile = self.root / "child.pid"
        self._own_pid = os.getpid()
        self._own_group = os.getpgid(0)
        self._resources = []
        self._launchers = []
        self._children = []
        self.addCleanup(self._cleanup)

    def tearDown(self):
        self.assertTrue(process_is_alive(self._own_pid))
        self.assertEqual(os.getpgid(0), self._own_group)

    def _launch(self, script=None):
        if script is None:
            script = f"sleep 300 & echo $! > {shlex.quote(str(self.pidfile))}"
        launcher = subprocess.Popen(
            ["/bin/sh", "-c", script], cwd=self.root,
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL, start_new_session=True)
        self._launchers.append(launcher)
        return launcher

    def _read_child(self, group):
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            try:
                raw = self.pidfile.read_text().strip()
            except FileNotFoundError:
                raw = ""
            if raw:
                child = int(raw)
                self._children.append((child, group))
                return child
            time.sleep(0.01)
        self.fail("the launcher did not write the child PID")

    def _cleanup(self):
        for resource in self._resources:
            try:
                resource.close()
            except Exception:
                pass
        for launcher in self._launchers:
            try:
                GAMEPLAY.terminate_process_group(launcher, grace=2)
            except Exception:
                try:
                    launcher.kill()
                except Exception:
                    pass
        for child, group in self._children:
            try:
                if os.getpgid(child) != group:
                    continue
            except ProcessLookupError:
                continue
            if process_is_alive(child):
                try:
                    os.kill(child, signal.SIGKILL)
                except ProcessLookupError:
                    pass
        self._temp.cleanup()

    def test_terminate_process_group_reaps_child_after_launcher_exit(self):
        launcher = self._launch()
        self.assertEqual(launcher.wait(timeout=10), 0)
        child = self._read_child(launcher.pid)
        self.assertNotEqual(launcher.pid, self._own_group)
        self.assertEqual(os.getpgid(child), launcher.pid)
        self.assertTrue(process_is_alive(child))
        self.assertTrue(GAMEPLAY.process_group_exists(launcher.pid))
        GAMEPLAY.terminate_process_group(launcher)
        self.assertFalse(GAMEPLAY.process_group_exists(launcher.pid))
        self.assertTrue(wait_until(lambda: not process_is_alive(child)))
        self.assertTrue(process_is_alive(self._own_pid))

    def test_terminate_process_group_reaps_live_launcher_and_child(self):
        script = f"sleep 300 & echo $! > {shlex.quote(str(self.pidfile))}; wait"
        launcher = self._launch(script)
        child = self._read_child(launcher.pid)
        self.assertIsNone(launcher.poll())
        self.assertTrue(process_is_alive(child))
        GAMEPLAY.terminate_process_group(launcher)
        self.assertIsNotNone(launcher.poll())
        self.assertFalse(GAMEPLAY.process_group_exists(launcher.pid))
        self.assertTrue(wait_until(lambda: not process_is_alive(child)))

    def test_terminate_process_group_is_noop_after_launcher_reaped(self):
        launcher = self._launch("exit 0")
        self.assertEqual(launcher.wait(timeout=10), 0)
        GAMEPLAY.terminate_process_group(launcher)
        self.assertFalse(GAMEPLAY.process_group_exists(launcher.pid))

    def test_gradle_process_close_reaps_child_after_launcher_exit(self):
        command = [
            "/bin/sh", "-c",
            f"sleep 300 & echo $! > {shlex.quote(str(self.pidfile))}",
        ]
        gradle = GAMEPLAY.GradleProcess(command, self.root / "gradle.log", self.root)
        self._resources.append(gradle)
        self.assertEqual(gradle.process.wait(timeout=10), 0)
        child = self._read_child(gradle.process.pid)
        self.assertEqual(os.getpgid(child), gradle.process.pid)
        self.assertTrue(process_is_alive(child))
        gradle.close()
        self.assertFalse(GAMEPLAY.process_group_exists(gradle.process.pid))
        self.assertTrue(wait_until(lambda: not process_is_alive(child)))
        gradle.close()

    def test_client_process_close_reaps_child_after_launcher_exit(self):
        command = [
            "/bin/sh", "-c",
            f"sleep 300 & echo $! > {shlex.quote(str(self.pidfile))}",
        ]
        client = GAMEPLAY.ClientProcess(
            command, self.root, self.root / "client.log", "acceptance-test")
        self._resources.append(client)
        self.assertEqual(client.process.wait(timeout=10), 0)
        child = self._read_child(client.process.pid)
        self.assertEqual(os.getpgid(child), client.process.pid)
        self.assertTrue(process_is_alive(child))
        client.close()
        self.assertFalse(GAMEPLAY.process_group_exists(client.process.pid))
        self.assertTrue(wait_until(lambda: not process_is_alive(child)))
        self.assertFalse(client._thread.is_alive())
        client.close()

    def test_child_ignoring_sigterm_is_killed_with_sigkill(self):
        script = (
            "(trap '' TERM; sleep 300) & echo $! > "
            + shlex.quote(str(self.pidfile)))
        launcher = self._launch(script)
        self.assertEqual(launcher.wait(timeout=10), 0)
        child = self._read_child(launcher.pid)
        self.assertEqual(os.getpgid(child), launcher.pid)
        self.assertTrue(process_is_alive(child))
        GAMEPLAY.terminate_process_group(launcher, grace=0.5)
        self.assertFalse(GAMEPLAY.process_group_exists(launcher.pid))
        self.assertTrue(wait_until(lambda: not process_is_alive(child)))


if __name__ == "__main__":
    unittest.main(verbosity=2)
