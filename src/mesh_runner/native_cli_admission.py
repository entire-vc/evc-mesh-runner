"""Bind the confined Kimi and ZCode routes to the Mini dispatch admission."""
from __future__ import annotations

import hashlib
import json
import re
from dataclasses import replace
from pathlib import Path
from urllib.parse import urlsplit

if __package__:
    from .host_bridge_admission import _fields, _file_pin, _guard, _path, _sha, _verify_dispatch
else:  # imported by the absolute-path launch guard
    from host_bridge_admission import _fields, _file_pin, _guard, _path, _sha, _verify_dispatch


PROOF = "lane_write_boundary_native_cli"
UNVERIFIED = "lane-write-boundary-native-cli-unverified"
HARNESSES = {"kimi", "zcode"}
_DESTINATION = re.compile(r"(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z][a-z0-9-]{0,62}:[1-9][0-9]{0,4}")
_PROXY_KEYS = frozenset({"http_proxy", "https_proxy", "all_proxy", "no_proxy"})


def _egress(pin):
    _fields(pin, "path sha256")
    guard = _guard()
    content = guard.read_root_projection(_path(pin["path"]))
    if hashlib.sha256(content).hexdigest() != _sha(pin["sha256"]):
        raise ValueError(UNVERIFIED)
    policy = json.loads(content, object_pairs_hook=guard._unique_pairs)
    _fields(policy, "version proxy destinations local_tcp_ports")
    proxy = urlsplit(policy["proxy"])
    if (type(policy["version"]) is not int or policy["version"] != 1
            or proxy.hostname != "127.0.0.1" or not proxy.port
            or policy["proxy"] != f"http://127.0.0.1:{proxy.port}"):
        raise ValueError(UNVERIFIED)
    destinations = policy["destinations"]
    if (not isinstance(destinations, list) or not destinations
            or not all(isinstance(host, str) and _DESTINATION.fullmatch(host)
                       and int(host.rsplit(":", 1)[1]) <= 65535 for host in destinations)
            or destinations != sorted(set(destinations))):
        raise ValueError(UNVERIFIED)
    local_ports = policy["local_tcp_ports"]
    if (not isinstance(local_ports, list)
            or not all(type(port) is int and 0 < port <= 65535 for port in local_ports)
            or local_ports != sorted(set(local_ports)) or proxy.port in local_ports):
        raise ValueError(UNVERIFIED)
    return policy, proxy.port


def _profile(base, harness, egress, proxy_port):
    rules = ["(deny network-outbound (remote tcp))"]
    for port in sorted([proxy_port, *egress["local_tcp_ports"]]):
        rules.append(f'(allow network-outbound (remote tcp "localhost:{port}"))')
    if harness == "kimi":
        rules.append('(allow mach-lookup (global-name "com.apple.FSEvents"))')
    return replace(base, profile=base.profile + "\n".join(rules) + "\n")


def _protected(boundary, binding):
    return (*boundary.protected_paths, Path(binding["state"]), Path(binding["release"]))


def _verify_files(pin, protected):
    command = _file_pin(pin["command"], protected)
    for asset in pin["assets"]:
        _file_pin(asset, protected, executable=False)
    if "native_binary" in pin:
        _file_pin(pin["native_binary"], protected)
    return command


def verify_inputs(raw, agents, boundary, binding, pool_root, pool_owners):
    if raw is None:
        return None
    if (boundary is None or not boundary.loopback_tcp or not isinstance(raw, dict)
            or not raw or raw.keys() - HARNESSES):
        raise ValueError(UNVERIFIED)
    inventory = {}
    profiles = {}
    routed_lanes = dict(boundary.lane_unix_sockets)
    protected = _protected(boundary, binding)
    try:
        for harness, inputs in raw.items():
            fields = "commands assets egress"
            if harness == "zcode":
                fields += " native_binary"
            _fields(inputs, fields)
            if (not isinstance(inputs["commands"], list) or not inputs["commands"]
                    or not isinstance(inputs["assets"], list)):
                raise ValueError(UNVERIFIED)
            common = {key: value for key, value in inputs.items() if key != "commands"}
            egress, port = _egress(common["egress"])
            commands = {}
            for command in inputs["commands"]:
                physical = str(_verify_files({**common, "command": command}, protected))
                if physical in commands:
                    raise ValueError(UNVERIFIED)
                commands[physical] = command
            used = set()
            for agent in agents:
                route = agent if agent.get("harness") == harness else agent.get("alt", {}).get(harness)
                if route is None or route.get("binary") not in commands:
                    continue
                lane = agent["name"]
                binary = route["binary"]
                used.add(binary)
                scope = lane if lane in routed_lanes else None
                if scope not in profiles:
                    profiles[scope] = boundary.bind(
                        Path(binding["release"]), Path(binding["config"]), Path(binding["state"]),
                        pool_root, pool_owners=pool_owners, lane=scope)
                inventory.setdefault(lane, {})[harness] = {
                    "binary": binary, "profile_sha256": _profile(profiles[scope], harness, egress, port).digest,
                }
            if used != commands.keys():
                raise ValueError(UNVERIFIED)
    except (AttributeError, OSError, TypeError, ValueError):
        raise ValueError(UNVERIFIED) from None
    return {"routes": inventory, "inputs": raw}


def _route(binding, lane, harness):
    proof = binding.get(PROOF, {})
    route = proof.get("routes", {}).get(lane, {}).get(harness)
    if route is None:
        return None
    inputs = proof["inputs"][harness]
    command = next(pin for pin in inputs["commands"] if pin["path"] == route["binary"])
    return {**{key: value for key, value in inputs.items() if key != "commands"},
            "command": command, "profile_sha256": route["profile_sha256"]}


def admitted(cfg, lane, harness):
    if harness not in HARNESSES or cfg.guarded_reload is None:
        return None
    return _route(json.loads(cfg.guarded_reload.startup_binding), lane, harness)


def prepare(cfg, lane, harness, pin, adapter, argv, env, base):
    try:
        binding = _verify_dispatch(cfg)
        if pin is None or pin != _route(binding, lane, harness) or not cfg.lane_write_boundary.loopback_tcp:
            raise ValueError(UNVERIFIED)
        binary = _verify_files(pin, _protected(cfg.lane_write_boundary, binding))
        prefix = adapter.wrapper_prefix
        if (adapter.name != harness or adapter.binary != str(binary) or argv[:len(prefix)] != prefix
                or prefix[:2] != ["/bin/sh", "-c"] or prefix[-1] != str(binary)):
            raise ValueError(UNVERIFIED)
        egress, port = _egress(pin["egress"])
        policy = _profile(base, harness, egress, port)
        if policy.digest != pin["profile_sha256"]:
            raise ValueError(UNVERIFIED)
        clean = {key: value for key, value in env.items()
                 if key.lower() not in _PROXY_KEYS and not key.startswith(("DYLD_", "LD_"))}
        proxy = egress["proxy"]
        bypass = "localhost,127.0.0.1,::1"
        clean.update(HTTP_PROXY=proxy, HTTPS_PROXY=proxy, http_proxy=proxy, https_proxy=proxy,
                     NO_PROXY=bypass, no_proxy=bypass, NODE_USE_ENV_PROXY="1")
        if harness == "zcode":
            binary = pin["native_binary"]["path"]
            if clean.get("ZCODE_BIN", binary) != binary:
                raise ValueError(UNVERIFIED)
            clean["ZCODE_BIN"] = binary
        return clean, policy
    except (OSError, TypeError, ValueError):
        raise ValueError(UNVERIFIED) from None
