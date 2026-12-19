#!/usr/bin/env python3
"""Concurrent real-player migration and alternating A/B soak acceptance."""

import argparse
import importlib.util
import json
from pathlib import Path
import re
import shlex
import shutil
import sys
import tempfile
import time
from unittest import mock

SCRIPT_DIR = Path(__file__).resolve().parent
SPEC = importlib.util.spec_from_file_location(
    "_loom_concurrency_multimachine", SCRIPT_DIR / "test_real_player_multimachine.py")
RUNNER = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = RUNNER
SPEC.loader.exec_module(RUNNER)
MIGRATION = RUNNER.MIGRATION
GAMEPLAY = RUNNER.GAMEPLAY
REGION = RUNNER.REGION
require = RUNNER.require
MigrationError = RUNNER.MigrationError

SOURCE_NODE = RUNNER.SOURCE_NODE
TARGET_NODE = RUNNER.TARGET_NODE
TRANSFER_TIMEOUT_SECONDS = 3600
MAX_CYCLES = 4
RUNNER.SSH_COMMAND_TIMEOUT = min(RUNNER.SSH_COMMAND_TIMEOUT, 60)
RUNNER.DEPLOY_TIMEOUT = min(RUNNER.DEPLOY_TIMEOUT, 120)


def player_plan(index, name, crash_participant=False):
    require(isinstance(index, int) and 0 <= index < 4, "player index must be 0..3")
    require(isinstance(name, str) and 1 <= len(name) <= 16, "invalid player name")
    require(re.fullmatch(r"[A-Za-z0-9_]+", name) is not None, "invalid offline player name")
    offset = 2 * index
    return {
        "index": index, "name": name, "uuid": None,
        "crash_participant": bool(crash_participant),
        "source_spawn": (12806.5, 101.0, 12804.5),
        "target_spawn": (13318.5 + offset, 101.0, 12804.5),
        "first_target": (12808 + offset, 101, 12804),
        "second_target": (13320 + offset, 101, 12806),
    }


def cycle_direction(cycle):
    require(isinstance(cycle, int) and 1 <= cycle <= MAX_CYCLES, "cycle must be 1..4")
    return "A->B" if cycle % 2 else "B->A"


def cycle_spawn(plan, cycle):
    return plan["target_spawn"] if cycle_direction(cycle) == "A->B" else plan["source_spawn"]


def client_arguments(gradle, port, plan, cycles):
    require(1 <= cycles <= MAX_CYCLES, "cycles must be 1..4")
    first = plan["first_target"]
    second = plan["second_target"]
    args = (f"127.0.0.1 {port} {plan['name']} {plan['source_spawn'][0]:.1f} "
            f"{plan['source_spawn'][1]:.0f} {plan['source_spawn'][2]:.1f} "
            f"{first[0]} {first[1]} {first[2]} "
            f"--place-after-transfer {second[0]} {second[1]} {second[2]} "
            f"--transfer-timeout {TRANSFER_TIMEOUT_SECONDS} --require-transfer")
    if cycles == 1:
        spawn = plan["target_spawn"]
        args += f" --expect-transfer-pos {spawn[0]:.1f} {spawn[1]:.0f} {spawn[2]:.1f}"
    else:
        args += f" --transfer-cycles {cycles}"
        for cycle in range(1, cycles + 1):
            spawn = cycle_spawn(plan, cycle)
            args += f" --cycle-spawn {spawn[0]:.1f} {spawn[1]:.0f} {spawn[2]:.1f}"
    if plan["crash_participant"]:
        args += " --pause-before-transfer --recovery-login"
        if cycles > 1:
            args += " --soak-crash-b"
    return gradle + [
        ":shreddedpaper-server:realPlayerClient",
        *GAMEPLAY.gradle_disposable_flags(gradle),
        "--args=" + args,
    ]


def player_event_parser(uuid, expected_kind):
    def parse(side, line):
        record = MIGRATION.parse_server_event(side, line)
        if record is not None and record.kind == expected_kind and record.fields.get("player") == uuid:
            return record
        return None
    return parse


def wait_server_event(server, side, uuid, kind, seconds, offset, events):
    parser = RUNNER.parse_recovery_server_event if kind == "recovery_admitted" else player_event_parser(uuid, kind)
    record = RUNNER.remote_event(server, side, parser, kind, seconds, offset, events)
    return record


def command_with_unknown_outcome(server, line):
    try:
        server.command(line)
    except MigrationError as error:
        if "timed out" not in str(error):
            raise
        print(f"{server.label}: console command outcome unknown; waiting for durable event", flush=True)


def command_player(server, side, command, uuid, kind, events):
    server.sync()
    offset = RUNNER.remote_offset(server)
    command_with_unknown_outcome(server, command)
    return wait_server_event(server, side, uuid, kind, GAMEPLAY.SERVER_READY_TIMEOUT, offset, events)


def client_parser(plan, cycle, kind, token, expected_intent=None, expect_spawn=False):
    def parse(side, line):
        if token not in line:
            return None
        fields = MIGRATION.parse_fields(line)
        require(fields.get("name") == plan["name"], f"{kind}: wrong player name: {fields}")
        if kind != "client_placed":
            require(fields.get("uuid") == plan["uuid"], f"{kind}: wrong UUID: {fields}")
        if "session" in fields:
            expected_session = cycle if kind in ("transfer_request", "transfer_hold") else cycle + 1
            require(MIGRATION.require_int(fields["session"], kind + " session") == expected_session,
                    f"{kind}: wrong session for cycle {cycle}: {fields}")
        if "cycle" in fields:
            require(fields["cycle"] == str(cycle), f"{kind}: wrong cycle: {fields}")
        if expected_intent is not None:
            require(fields.get("intent") == expected_intent, f"{kind}: wrong intent: {fields}")
        if expect_spawn:
            spawn = cycle_spawn(plan, cycle)
            for axis, expected in zip(("x", "y", "z"), spawn):
                MIGRATION.require_close(MIGRATION.require_float(fields[axis], kind + " " + axis), expected, kind + " " + axis)
        return MIGRATION.event(kind, side, fields, line)
    return parse


def wait_client(client, plan, cycle, token, kind, events, expected_intent=None, expect_spawn=False):
    return MIGRATION.wait_client_event(client, token, kind, GAMEPLAY.CLIENT_READY_TIMEOUT, events,
                                       parser=client_parser(plan, cycle, kind, token, expected_intent, expect_spawn))


def named_player_event(name):
    def parse(side, line):
        if f"{name} joined the game" in line:
            return MIGRATION.event("player_joined", side, {"name": name}, line)
        if f"{name} lost connection" in line or f"{name} left the game" in line:
            return MIGRATION.event("player_left", side, {"name": name}, line)
        return None
    return parse


def wait_player_log(server, side, plan, kind, events, offset=0):
    return RUNNER.remote_event(server, side, named_player_event(plan["name"]), kind,
                               GAMEPLAY.CLIENT_READY_TIMEOUT, offset, events)


def expected_identity(record):
    return {"player": record.fields["player"], "transferId": record.fields["transferId"],
            "epoch": MIGRATION.require_int(record.fields["epoch"], "epoch"),
            "checksum": record.fields["checksum"]}


def require_soak_crash_window(plan, cycle, b_log_since_cycle):
    require(plan["crash_participant"] and plan["index"] == 0,
            "only the first player may carry the soak crash")
    require(cycle_direction(cycle) == "A->B", "soak crash is only valid on A->B cycles")
    require(MIGRATION.ADMITTED_TOKEN not in b_log_since_cycle
            and RUNNER.RECOVERY_ADMITTED_TOKEN not in b_log_since_cycle,
            "B admitted a player before the soak crash")


def validate_cycle_snapshot(expected, snapshot, state, source_node, target_node):
    require(state in ("COMMITTED", "ACTIVE"), f"invalid cycle authority expectation: {state}")
    require(snapshot["node"] == target_node, "authority probe must run as the cycle target")
    for key, wanted in expected.items():
        require(snapshot[key] == wanted, f"cycle authority {key} does not match SEALED")
    require(snapshot["source"] == source_node and snapshot["target"] == target_node,
            "cycle authority source/target drifted")
    restore = state == "COMMITTED"
    require(snapshot["state"] == state and snapshot["owner"] == target_node
            and snapshot["transferSent"] is True and snapshot["restoreRequired"] is restore,
            f"incorrect {state} cycle authority: {snapshot}")
    expected_bytes = snapshot["snapshotSize"] if restore else 0
    require(snapshot["snapshotBytes"] == expected_bytes,
            f"{state} cycle snapshot replay evidence is inconsistent: {snapshot}")
    return snapshot


def capture_authority(host, java, grpc, source_node, target_node, expected, state):
    directory = f"{host.root}/fault-proxy"
    classpath = f"{directory}/classes:{directory}/test-classes:{directory}/lib/*"
    source = f"{directory}/SessionAuthorityProbe.java"
    argv = [java, "--class-path", classpath, source, grpc, target_node, expected["player"]]
    output = host.text(shlex.join(argv), timeout=60, retry_on_timeout=True)
    snapshot = RUNNER.parse_authority_snapshot(output)
    validate_cycle_snapshot(expected, snapshot, state, source_node, target_node)
    return snapshot


def with_retries(operation, attempts=3):
    last = None
    for attempt in range(attempts):
        try:
            return operation()
        except Exception as error:
            last = error
            if attempt + 1 < attempts:
                time.sleep(1)
    raise last


def save_server(server):
    return with_retries(lambda: GAMEPLAY.ordinary_save(server, 360))


def wait_player_snapshot(host, server_directory, uuid, workspace):
    return with_retries(lambda: RUNNER.wait_remote_player_snapshot(host, server_directory, uuid, workspace))


def audit(gradle, host, server_directory, plan, target_key, destination, log, label, children, stack):
    chunk = RUNNER.FIRST_CHUNK if target_key == "first_target" else RUNNER.SECOND_CHUNK
    bundle = with_retries(lambda: RUNNER.pull_audit_bundle(host, server_directory, plan["uuid"], chunk, destination))
    play_time, _ = with_retries(lambda: RUNNER.run_local_audit(
        gradle, bundle, plan["uuid"], chunk, plan[target_key], log, label, children, stack))
    return play_time


def restart_b(args, root, host, register_process, epochs):
    process = host.launch_process(
        "server-b-recovery",
        RUNNER.server_script(args.node_java, f"{host.root}/paperclip.jar",
                              f"{host.root}/server", f"{host.root}/proc",
                              "server-b-recovery", heap=args.heap,
                              extra_jvm=CONCURRENCY_SERVER_JVM),
        f"{host.root}/proc/server-b-recovery.log",
        f"{host.root}/proc/server-b-recovery.pid",
        f"{host.root}/proc/server-b-recovery.fifo",
        root / "logs" / "server-b-recovery.log")
    register_process(process)
    epochs["b"] = GAMEPLAY.await_gameplay_startup(process, RUNNER.TARGET_REGION, TARGET_NODE)
    return process


def simultaneous_command_plan(plan, cycle, target_node, target_port):
    spawn = cycle_spawn(plan, cycle)
    return {
        "start": f"loom-player-migration start {plan['name']} {target_node}",
        "prepare": (f"loom-player-migration prepare-target {plan['uuid']} "
                    f"{spawn[0]:.1f} {spawn[1]:.1f} {spawn[2]:.1f} "
                    f"{MIGRATION.TRANSFER_YAW:.1f} {MIGRATION.TRANSFER_PITCH:.1f}"),
        "commit": f"loom-player-migration commit {plan['uuid']} 127.0.0.1 {target_port}",
    }


def run_simultaneous_cycle(args, cycle, plans, context, gradle, workspace, children, stack):
    source = context["source"]
    target = context["target"]
    source_node = context["source_node"]
    target_node = context["target_node"]
    odd = cycle % 2 == 1
    for plan in plans:
        commands = simultaneous_command_plan(plan, cycle, target_node, context["target_port"])
        plan["_cycle"] = {
            "spawn": cycle_spawn(plan, cycle),
            "prepare": commands["prepare"],
            "commit": commands["commit"],
            "admit_offset": RUNNER.remote_offset(target),
            "commit_offset": RUNNER.remote_offset(source),
        }
    for plan in plans:
        command_with_unknown_outcome(source, simultaneous_command_plan(plan, cycle, target_node, context["target_port"])["start"])
    for plan in plans:
        current = plan["_cycle"]
        sealed = wait_server_event(source, source_node, plan["uuid"], "migration_sealed",
                                   GAMEPLAY.SERVER_READY_TIMEOUT, current["commit_offset"], plan["events"])
        current["identity"] = expected_identity(sealed)
        require(current["identity"]["epoch"] == cycle + 1, f"{plan['name']} cycle {cycle}: wrong epoch")
        current["sealed_snapshot"] = wait_player_snapshot(
            context["source_host"], context["source_directory"], plan["uuid"],
            workspace / f"p{plan['index']}-c{cycle}-seal")
    for plan in plans:
        command_with_unknown_outcome(target, plan["_cycle"]["prepare"])
    for plan in plans:
        wait_server_event(target, target_node, plan["uuid"], "migration_target_ready",
                          GAMEPLAY.SERVER_READY_TIMEOUT, plan["_cycle"]["admit_offset"], plan["events"])
    for plan in plans:
        command_with_unknown_outcome(source, plan["_cycle"]["commit"])
    for plan in plans:
        current = plan["_cycle"]
        wait_server_event(source, source_node, plan["uuid"], "migration_committed",
                          GAMEPLAY.SERVER_READY_TIMEOUT, current["commit_offset"], plan["events"])
        wait_server_event(source, source_node, plan["uuid"], "migration_transfer_sent",
                          GAMEPLAY.SERVER_READY_TIMEOUT, current["commit_offset"], plan["events"])
    for plan in plans:
        wait_client(plan["client"], plan, cycle, RUNNER.TRANSFER_REQUEST_TOKEN, "transfer_request", plan["events"])
    for plan in plans:
        wait_client(plan["client"], plan, cycle, RUNNER.TRANSFER_CONNECT_TOKEN, "transfer_connect", plan["events"], expected_intent="transfer")
    for plan in plans:
        current = plan["_cycle"]
        wait_server_event(target, target_node, plan["uuid"], "migration_admitted",
                          GAMEPLAY.SERVER_READY_TIMEOUT, current["admit_offset"], plan["events"])
    for plan in plans:
        current = plan["_cycle"]
        current["active"] = capture_authority(context["target_host"], args.node_java,
                                               context["grpc_addresses"][target_node], source_node, target_node,
                                               current["identity"], "ACTIVE")
        wait_player_log(target, target_node, plan, "player_joined", plan["events"], current["admit_offset"])
        wait_client(plan["client"], plan, cycle, RUNNER.RECONNECTED_TOKEN, "client_reconnected", plan["events"])
        wait_client(plan["client"], plan, cycle, RUNNER.TRANSFERRED_READY_TOKEN, "transferred_ready", plan["events"], expect_spawn=True)
        if cycle == 1:
            wait_client(plan["client"], plan, cycle, RUNNER.TRANSFERRED_PLACED_TOKEN, "transferred_placed", plan["events"])
        else:
            require(sum(record.kind == "transferred_placed" for record in plan["events"]) == 1,
                    "placement replay after cycle 1")
        wait_server_event(source, source_node, plan["uuid"], "migration_source_released",
                          GAMEPLAY.CLIENT_DISCONNECT_TIMEOUT, current["commit_offset"], plan["events"])
        wait_player_log(source, source_node, plan, "player_left", plan["events"], current["commit_offset"])
        current["source_final"] = wait_player_snapshot(
            context["source_host"], context["source_directory"], plan["uuid"],
            workspace / f"p{plan['index']}-c{cycle}-final")
        require(current["source_final"] == current["sealed_snapshot"], f"{plan['name']} cycle {cycle}: source files changed")
    save_server(target)
    for plan in plans:
        current = plan["_cycle"]
        target_key = "second_target" if odd else "first_target"
        online = audit(gradle, context["target_host"], context["target_directory"], plan, target_key,
                       workspace / f"p{plan['index']}-c{cycle}-online",
                       context["root"] / "logs" / f"audit-p{plan['index']}-c{cycle}-online.log",
                       f"{plan['name']} cycle {cycle} online audit", children, stack)
        require(online > plan["play_time_history"][-1], f"{plan['name']} cycle {cycle}: play_time did not grow")
        plan["play_time_history"].append(online)
        record = dict(current["identity"])
        record.update(cycle=cycle, direction=context["direction"], sealed_snapshot=current["sealed_snapshot"],
                      source_final=current["source_final"], active=current["active"], online_play_time=online, crash=None)
        plan["cycle_evidence"].append(record)
        print(f"{plan['name']} simultaneous cycle {cycle} {context['direction']} completed play_time={online}", flush=True)
        del plan["_cycle"]


def configure_test_server(directory):
    """Test-only: avoid throttling and let slow NAS saves finish."""
    settings = {"bukkit.yml": {"connection-throttle": "0"}, "spigot.yml": {"connection-throttle": "0", "timeout-time": "300"}}
    for name, values in settings.items():
        properties = Path(directory) / name
        text = properties.read_text() if properties.exists() else ""
        for key in values:
            require(key not in text, f"{key} is already configured")
        block = "".join(f"  {key}: {value}\n" for key, value in values.items())
        if "settings:" in text:
            text = text.replace("settings:\n", "settings:\n" + block, 1)
        else:
            text += "\nsettings:\n" + block
        properties.write_text(text)
    properties = Path(directory) / "server.properties"
    if properties.exists():
        text = properties.read_text()
        require("max-players=2\n" in text, "test server max-players is not the default")
        properties.write_text(text.replace("max-players=2\n", "max-players=8\n"))


CONCURRENCY_SERVER_JVM = ("-Ddisable.watchdog=true",)


def use_tmpfs_server(host, stack):
    """Test-only: put node-b's server directory on tmpfs to avoid NAS IO stalls."""
    script = ("umask 077\n"
              f"d=$(mktemp -d /dev/shm/{RUNNER.ONE_TIME_PREFIX}-server.XXXXXX) || exit 7\n"
              "printf '%s' \"$d\"\n")
    directory = host.text(script, timeout=RUNNER.SSH_QUICK_TIMEOUT).strip()
    require(directory.startswith(f"/dev/shm/{RUNNER.ONE_TIME_PREFIX}-server."),
            f"{host.label}: unexpected tmpfs server path {directory!r}")
    server = host.root + "/server"
    status = host.run(f"test -e {shlex.quote(server)}", timeout=RUNNER.SSH_QUICK_TIMEOUT, check=False)
    require(status.returncode == 1, f"{host.label}: server directory already exists")
    host.run(f"ln -s {shlex.quote(directory)} {shlex.quote(server)}",
             timeout=RUNNER.SSH_QUICK_TIMEOUT)
    def cleanup():
        host.run(f"rm -rf {shlex.quote(directory)}", timeout=RUNNER.SSH_COMMAND_TIMEOUT, check=False)
        status = host.run(f"test -e {shlex.quote(directory)}", timeout=RUNNER.SSH_QUICK_TIMEOUT, check=False)
        require(status.returncode == 1, f"{host.label}: tmpfs server still exists: {directory}")
    stack.callback(cleanup)
    print(f"{host.label}: server directory on tmpfs {directory}", flush=True)


def concurrency_gameplay(args, root, stack, gradle, children, clients, forwards,
                         remote_processes, events, hosts, vps, node_a, node_b,
                         staging, session, grpc_addresses, control_port, authority,
                         coordinator, restart_control=None):
    del restart_control
    def register(process):
        remote_processes.append(process)
        stack.callback(process.stop)

    plans = args.player_plans
    for plan in plans:
        plan["events"] = []
        plan["cycle_evidence"] = []
        plan["play_time_history"] = []

    use_tmpfs_server(node_b, stack)

    fault_package = RUNNER.package_fault_proxy(args, root, staging / "fault-proxy")
    node_a.push_tree(fault_package, f"{node_a.root}/fault-proxy")
    node_b.push_tree(fault_package, f"{node_b.root}/fault-proxy")
    if args.vanilla_jar is not None:
        cache_stage = staging / "cache"
        (cache_stage / "cache").mkdir(parents=True, exist_ok=True)
        import shutil
        shutil.copyfile(args.vanilla_jar, cache_stage / "cache" / "mojang_26.3.jar")

    setup_plan = (
        (node_a, "a", SOURCE_NODE, RUNNER.SETUP_SPEC_A, RUNNER.SOURCE_REGION, RUNNER.SOURCE_REGION_TEXT),
        (node_b, "b", TARGET_NODE, RUNNER.SETUP_SPEC_B, RUNNER.TARGET_REGION, RUNNER.TARGET_REGION_TEXT),
    )
    for host, short, node, spec, region, region_text in setup_plan:
        directory = f"{host.root}/server"
        setup_stage = staging / f"setup-{short}"
        RUNNER.render_remote_setup_server(setup_stage, node, grpc_addresses[node], [region_text])
        host.push_tree(setup_stage, directory)
        if args.vanilla_jar is not None:
            host.push_tree(cache_stage, directory)
        setup = host.launch_process(
            f"setup-{short}",
            RUNNER.server_script(args.node_java, f"{host.root}/paperclip.jar", directory,
                                  f"{host.root}/proc", f"setup-{short}", heap=args.heap,
                                  extra_jvm=CONCURRENCY_SERVER_JVM),
            f"{host.root}/proc/setup-{short}.log", f"{host.root}/proc/setup-{short}.pid",
            f"{host.root}/proc/setup-{short}.fifo", root / "logs" / f"setup-{short}.log")
        register(setup)
        try:
            for line in setup.lines(RUNNER.SETUP_STARTUP_TIMEOUT, 0):
                if GAMEPLAY.DONE.search(line):
                    break
            else:
                raise MigrationError(f"setup-{short}: timed out waiting for server Done")
            GAMEPLAY.prepare_setup_world(setup, spec)
            for plan in plans:
                for key in ("first_target", "second_target"):
                    x, y, z = plan[key]
                    setup.command(f"setblock {x} {y - 1} {z} stone")
            save_server(setup)
        finally:
            RUNNER.stop_remote_server(setup)
        print(f"setup {short.upper()} completed and stopped normally", flush=True)

    servers = {}
    epochs = {}
    for host, short, node, spec, region, region_text in setup_plan:
        requested = args.a_port if node == SOURCE_NODE else args.b_port
        if requested:
            port = RUNNER.validate_port(requested, f"{short} Minecraft port")
        else:
            output = host.text(RUNNER.discover_port_script(args.port_base), timeout=RUNNER.SSH_QUICK_TIMEOUT).strip()
            require(output.isdigit(), f"{host.label}: port discovery failed: {output!r}")
            port = RUNNER.validate_port(int(output), f"{short} Minecraft port")
        directory = f"{host.root}/server"
        formal_stage = staging / f"formal-{short}"
        RUNNER.render_remote_formal_server(formal_stage, node, port, grpc_addresses[node], [region_text])
        configure_test_server(formal_stage)
        host.push_tree(formal_stage, directory)
        server = host.launch_process(
            f"server-{short}",
            RUNNER.server_script(args.node_java, f"{host.root}/paperclip.jar", directory,
                                  f"{host.root}/proc", f"server-{short}", heap=args.heap,
                                  extra_jvm=CONCURRENCY_SERVER_JVM),
            f"{host.root}/proc/server-{short}.log", f"{host.root}/proc/server-{short}.pid",
            f"{host.root}/proc/server-{short}.fifo", root / "logs" / f"server-{short}.log")
        register(server)
        epochs[short] = GAMEPLAY.await_gameplay_startup(server, region, node)
        servers[short] = server
        print(f"gameplay admission: {short.upper()} port={port} epoch={epochs[short]}", flush=True)
        server.game_port = port

    local_a, local_b = GAMEPLAY.discover_free_tcp_ports(2)
    forward_a = RUNNER.LocalForward("forward-a",
        RUNNER.build_forward_argv(session, vps, local_a, args.node_a_domain, servers["a"].game_port),
        root / "logs" / "forward-a.log")
    forwards.append(forward_a)
    stack.callback(forward_a.close)
    forward_b = RUNNER.LocalForward("forward-b",
        RUNNER.build_forward_argv(session, vps, local_b, args.node_b_domain, servers["b"].game_port),
        root / "logs" / "forward-b.log")
    forwards.append(forward_b)
    stack.callback(forward_b.close)
    RUNNER.wait_local_forward(local_a)
    RUNNER.wait_local_forward(local_b)
    print(f"client traffic: A=127.0.0.1:{local_a} B=127.0.0.1:{local_b} (operator SSH forwards; not NAT)", flush=True)

    for plan in plans:
        command = client_arguments(gradle, local_a, plan, args.cycles)
        client = GAMEPLAY.ClientProcess(command, GAMEPLAY.REPO_ROOT,
                                        root / "logs" / f"client-{plan['index']}.log", plan["name"])
        clients.append(client)
        stack.callback(client.close)
        plan["client"] = client
        ready_line = client.wait_for_text(GAMEPLAY.CLIENT_READY, GAMEPLAY.CLIENT_READY_TIMEOUT)
        plan["uuid"] = GAMEPLAY.parse_client_ready(ready_line, plan["name"])
        wait_client(client, plan, 0, GAMEPLAY.CLIENT_PLACED, "client_placed", plan["events"])
        print(f"{plan['name']} READY uuid={plan['uuid']}", flush=True)

    require(len({plan["uuid"] for plan in plans}) == len(plans), "duplicate player UUIDs")
    time.sleep(5)
    save_server(servers["a"])
    workspace = root / "audits"
    for plan in plans:
        initial = audit(gradle, node_a, f"{node_a.root}/server", plan, "first_target",
                        workspace / f"p{plan['index']}-initial", root / "logs" / f"audit-p{plan['index']}-initial.log",
                        f"{plan['name']} initial audit", children, stack)
        plan["play_time_history"].append(initial)
        plan["source_initial_play_time"] = initial

    for cycle in range(1, args.cycles + 1):
        direction = cycle_direction(cycle)
        odd = direction == "A->B"
        source = servers["a"] if odd else servers["b"]
        target = servers["b"] if odd else servers["a"]
        source_host = node_a if odd else node_b
        target_host = node_b if odd else node_a
        source_node = SOURCE_NODE if odd else TARGET_NODE
        target_node = TARGET_NODE if odd else SOURCE_NODE
        source_directory = f"{source_host.root}/server"
        target_directory = f"{target_host.root}/server"
        target_port = local_b if odd else local_a
        cycle_b_log_offset = RUNNER.remote_offset(servers["b"])
        if args.simultaneous:
            context = {"source": source, "target": target, "source_host": source_host,
                       "target_host": target_host, "source_node": source_node, "target_node": target_node,
                       "source_directory": source_directory, "target_directory": target_directory,
                       "target_port": target_port, "direction": direction, "root": root,
                       "grpc_addresses": grpc_addresses}
            run_simultaneous_cycle(args, cycle, plans, context, gradle, workspace, children, stack)
            continue
        for plan in plans:
            spawn = cycle_spawn(plan, cycle)
            prepare = (f"loom-player-migration prepare-target {plan['uuid']} "
                       f"{spawn[0]:.1f} {spawn[1]:.1f} {spawn[2]:.1f} "
                       f"{MIGRATION.TRANSFER_YAW:.1f} {MIGRATION.TRANSFER_PITCH:.1f}")
            sealed = command_player(source, source_node,
                                    f"loom-player-migration start {plan['name']} {target_node}",
                                    plan["uuid"], "migration_sealed", plan["events"])
            identity = expected_identity(sealed)
            require(identity["epoch"] == cycle + 1, f"{plan['name']} cycle {cycle}: wrong epoch {identity}")
            sealed_snapshot = wait_player_snapshot(
                source_host, source_directory, plan["uuid"], workspace / f"p{plan['index']}-c{cycle}-seal")
            command_player(target, target_node, prepare, plan["uuid"], "migration_target_ready", plan["events"])
            admit_offset = RUNNER.remote_offset(target)
            commit = f"loom-player-migration commit {plan['uuid']} 127.0.0.1 {target_port}"
            source.sync()
            commit_offset = RUNNER.remote_offset(source)
            command_with_unknown_outcome(source, commit)
            wait_server_event(source, source_node, plan["uuid"], "migration_committed",
                              GAMEPLAY.SERVER_READY_TIMEOUT, commit_offset, plan["events"])
            wait_server_event(source, source_node, plan["uuid"], "migration_transfer_sent",
                              GAMEPLAY.SERVER_READY_TIMEOUT, commit_offset, plan["events"])
            crash_record = None
            if args.soak_crash_b and plan["crash_participant"]:
                wait_client(plan["client"], plan, cycle, RUNNER.TRANSFER_REQUEST_TOKEN, "transfer_request", plan["events"])
                wait_client(plan["client"], plan, cycle, RUNNER.TRANSFER_HOLD_TOKEN, "transfer_hold", plan["events"])
                wait_server_event(source, source_node, plan["uuid"], "migration_source_released",
                                  GAMEPLAY.CLIENT_DISCONNECT_TIMEOUT, commit_offset, plan["events"])
                wait_player_log(source, source_node, plan, "player_left", plan["events"], commit_offset)
                if odd:
                    b_before = servers["b"].log.read_bytes()[cycle_b_log_offset:].decode(errors="replace")
                    require_soak_crash_window(plan, cycle, b_before)
                    before = capture_authority(node_b, args.node_java, grpc_addresses[TARGET_NODE], SOURCE_NODE, TARGET_NODE, identity, "COMMITTED")
                    original_pgid = servers["b"].pgid
                    RUNNER.crash_remote_process(servers["b"])
                    servers["b"] = restart_b(args, root, node_b, register, epochs)
                    target = servers["b"]
                    admit_offset = 0
                    after = capture_authority(node_b, args.node_java, grpc_addresses[TARGET_NODE], SOURCE_NODE, TARGET_NODE, identity, "COMMITTED")
                    require(before == after, "coordinator snapshot changed across B JVM crash")
                    command_player(servers["b"], TARGET_NODE, prepare, plan["uuid"], "migration_target_ready", plan["events"])
                    plan["client"].send_line("resume-transfer")
                    wait_client(plan["client"], plan, cycle, RUNNER.LOGIN_CONNECT_TOKEN, "login_connect", plan["events"], expected_intent="login")
                    crash_record = {"cycle": cycle, "player": plan["uuid"], "original_pgid": original_pgid,
                                    "replacement_pgid": servers["b"].pgid, "before": before, "after": after}
                else:
                    plan["client"].send_line("resume-transfer")
                    wait_client(plan["client"], plan, cycle, RUNNER.TRANSFER_CONNECT_TOKEN, "transfer_connect", plan["events"], expected_intent="transfer")
            else:
                wait_client(plan["client"], plan, cycle, RUNNER.TRANSFER_REQUEST_TOKEN, "transfer_request", plan["events"])
                wait_client(plan["client"], plan, cycle, RUNNER.TRANSFER_CONNECT_TOKEN, "transfer_connect", plan["events"], expected_intent="transfer")
            admitted = wait_server_event(target, target_node, plan["uuid"], "migration_admitted",
                                         GAMEPLAY.SERVER_READY_TIMEOUT, admit_offset, plan["events"])
            active = capture_authority(target_host, args.node_java, grpc_addresses[target_node], source_node, target_node, identity, "ACTIVE")
            if crash_record is not None:
                wait_server_event(target, target_node, plan["uuid"], "recovery_admitted",
                                  GAMEPLAY.SERVER_READY_TIMEOUT, admit_offset, plan["events"])
            wait_player_log(target, target_node, plan, "player_joined", plan["events"], admit_offset)
            wait_client(plan["client"], plan, cycle, RUNNER.RECONNECTED_TOKEN, "client_reconnected", plan["events"])
            wait_client(plan["client"], plan, cycle, RUNNER.TRANSFERRED_READY_TOKEN, "transferred_ready", plan["events"], expect_spawn=True)
            if cycle == 1:
                wait_client(plan["client"], plan, cycle, RUNNER.TRANSFERRED_PLACED_TOKEN, "transferred_placed", plan["events"])
            else:
                require(sum(record.kind == "transferred_placed" for record in plan["events"]) == 1,
                        "placement replay after cycle 1")
            wait_server_event(source, source_node, plan["uuid"], "migration_source_released",
                              GAMEPLAY.CLIENT_DISCONNECT_TIMEOUT, commit_offset, plan["events"])
            wait_player_log(source, source_node, plan, "player_left", plan["events"], commit_offset)
            source_final = wait_player_snapshot(
                source_host, source_directory, plan["uuid"], workspace / f"p{plan['index']}-c{cycle}-final")
            require(source_final == sealed_snapshot, f"{plan['name']} cycle {cycle}: source files changed")
            save_server(target)
            target_key = "second_target" if odd else "first_target"
            online = audit(gradle, target_host, target_directory, plan, target_key,
                           workspace / f"p{plan['index']}-c{cycle}-online",
                           root / "logs" / f"audit-p{plan['index']}-c{cycle}-online.log",
                           f"{plan['name']} cycle {cycle} online audit", children, stack)
            require(online > plan["play_time_history"][-1], f"{plan['name']} cycle {cycle}: play_time did not grow")
            plan["play_time_history"].append(online)
            for other in plans:
                if other is not plan:
                    other["client"].assert_no_token(MIGRATION.CLIENT_DISCONNECTED_TOKEN, "other player stayed online")
            cycle_record = dict(identity)
            cycle_record.update(cycle=cycle, direction=direction, sealed_snapshot=sealed_snapshot,
                                source_final=source_final, active=active, online_play_time=online,
                                crash=crash_record)
            plan["cycle_evidence"].append(cycle_record)
            print(f"{plan['name']} cycle {cycle} {direction} completed play_time={online}", flush=True)

    final_odd = args.cycles % 2 == 1
    final_server = servers["b"] if final_odd else servers["a"]
    final_host = node_b if final_odd else node_a
    final_directory = f"{final_host.root}/server"
    for plan in plans:
        offset = RUNNER.remote_offset(final_server)
        plan["client"].send_line("")
        wait_client(plan["client"], plan, args.cycles, MIGRATION.CLIENT_DISCONNECTED_TOKEN,
                    "client_disconnected", plan["events"])
        wait_player_log(final_server, TARGET_NODE if final_odd else SOURCE_NODE, plan, "player_left", plan["events"], offset)
    RUNNER.stop_remote_server(final_server)
    other_server = servers["a"] if final_odd else servers["b"]
    other_host = node_a if final_odd else node_b
    RUNNER.stop_remote_server(other_server)
    for plan in plans:
        target_key = "second_target" if final_odd else "first_target"
        after_stop = audit(gradle, final_host, final_directory, plan, target_key,
                           workspace / f"p{plan['index']}-after-stop",
                           root / "logs" / f"audit-p{plan['index']}-after-stop.log",
                           f"{plan['name']} after-stop audit", children, stack)
        require(after_stop >= plan["play_time_history"][-1], f"{plan['name']}: play_time regressed after stop")
        plan["after_stop_play_time"] = after_stop
        plan["final_play_time_growth"] = after_stop - plan["source_initial_play_time"]
        require(plan["final_play_time_growth"] > 0, f"{plan['name']}: no play_time growth across soak")
        plan["timeline"] = [record.kind for record in plan["events"]]
        plan["event_records"] = [{"kind": record.kind, "side": record.side, "fields": record.fields}
                                   for record in plan["events"]]
        del plan["events"]
        del plan["client"]
    return {
        "validated": True, "players": plans, "cycles": args.cycles,
        "simultaneous": args.simultaneous, "soak_crash_b": args.soak_crash_b, "control_port": control_port,
        "authority": authority, "local_a": local_a, "local_b": local_b,
        "play_time": {"players": {plan["uuid"]: {"source": plan["source_initial_play_time"],
                       "online": plan["play_time_history"][-1], "after_stop": plan["after_stop_play_time"],
                       "growth": plan["final_play_time_growth"]} for plan in plans}},
    }


def run(args, root):
    original = RUNNER._run_gameplay
    try:
        RUNNER._run_gameplay = concurrency_gameplay
        summary = RUNNER.run(args, root)
    finally:
        RUNNER._run_gameplay = original
    summary.update(stage="concurrency_soak", scope="real-player-multimachine-concurrency-soak")
    return summary


def validate_concurrency_args(args, parser):
    require(2 <= args.players <= 4, "--players must be 2..4")
    require(1 <= args.cycles <= MAX_CYCLES, "--cycles must be 1..4")
    require(args.fault_window is None and args.restart_after_transfer_sent is None,
            "concurrency runner has its own crash/cycle options")
    require(not (args.simultaneous and args.soak_crash_b),
            "--simultaneous currently excludes the sequential B-crash soak window")
    require(not args.fault_after_transfer_sent, "use --soak-crash-b for the soak crash window")
    RUNNER.validate_args(args, parser)
    names = [f"LoomSoak{letter}" for letter in "ABCD"[:args.players]]
    args.player_plans = [player_plan(index, name, args.soak_crash_b and index == 0)
                         for index, name in enumerate(names)]


def print_summary(summary):
    encoded = RUNNER.encode_summary_json(summary)
    print("PASS: real multi-player concurrent migration and soak acceptance", flush=True)
    print(f"  players={len(summary['players'])} cycles={summary['cycles']} simultaneous={summary.get('simultaneous', False)} soak_crash_b={summary['soak_crash_b']}", flush=True)
    for plan in summary["players"]:
        print(f"  {plan['name']} uuid={plan['uuid']} growth={plan['final_play_time_growth']} "
              f"after_stop={plan['after_stop_play_time']}", flush=True)
        for cycle in plan["cycle_evidence"]:
            crash = " crash-before-any-B-admission" if cycle["crash"] else ""
            print(f"    cycle={cycle['cycle']} {cycle['direction']} transferId={cycle['transferId']} "
              f"epoch={cycle['epoch']} play_time={cycle['online_play_time']}{crash}", flush=True)
    print("  anti-fake: distinct UUIDs/targets, per-player sealed=source-final, no cross-player snapshot, "
          "no placement replay after cycle 1, no source takeover or automatic HA", flush=True)
    print("LOOM_EVIDENCE_JSON: " + encoded, flush=True)


def main(argv=None):
    parser = RUNNER.build_parser()
    parser.add_argument("--players", type=int, default=2)
    parser.add_argument("--cycles", type=int, default=2)
    parser.add_argument("--simultaneous", action="store_true",
                        help="start, prepare and commit all players before waiting for each barrier")
    parser.add_argument("--soak-crash-b", action="store_true",
                        help="one verified B-JVM crash per odd A->B cycle before any B admission")
    args = parser.parse_args(argv)
    if args.summary_json is not None:
        RUNNER.invalidate_summary_json(args.summary_json)
    validate_concurrency_args(args, parser)
    with tempfile.TemporaryDirectory(prefix="loom-concurrency-") as directory:
        root = Path(directory)
        try:
            summary = run(args, root)
        except Exception:
            logs = root / "logs"
            if logs.is_dir():
                failure_logs = Path("/tmp/loom-concurrency-failure-logs")
                if failure_logs.exists():
                    shutil.rmtree(failure_logs)
                shutil.copytree(logs, failure_logs)
            raise
    RUNNER.finalize_summary(summary, root)
    if args.summary_json is not None:
        RUNNER.write_summary_json(summary, args.summary_json)
        print(f"summary JSON: {args.summary_json}", flush=True)
    print_summary(summary)


if __name__ == "__main__":
    main()
