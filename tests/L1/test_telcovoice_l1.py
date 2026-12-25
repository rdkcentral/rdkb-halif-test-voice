# If not stated otherwise in this file or this component's LICENSE file the
# following copyright and licenses apply:
#
# Copyright 2026 RDK Management
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""TelcoVoice L1 API tests with API/category-local case identifiers.

Fixed initialization inputs are declared at their test decorators. Parameter-
driven inputs come from the TelcoVoice HAL JSON profile. Case_ID values
are local identifiers, independent of any spreadsheet serial or row order.
Shared boundary inputs include intentional duplicate and symbolic candidates.

dmcli readability is NOT evidence of HAL writability. Implementation-dependent
writes require either an exact entry in l1_writable_parameters in the telcovoice
DUT options or the --allow-dut-state-changes command-line flag, which approves
every setter target that has a getter record in the HAL profile (so it can be
snapshotted and restored); a valid write to an approved parameter is then
expected to succeed (0).
l1_expected_status may override that, keyed by the exact parameter name (stable)
or by the legacy "API/category/Case_ID" identity (positional, fragile). Approved
parameter writes are snapshotted and restored, even when an assertion fails.
Unsupported pointer, fault-injection, and event-fixture contracts remain
individually visible skips.

For host-only checks, set TELCOVOICE_L1_HOST_ONLY=1. This uses local API
fixtures only, never discovers a DUT schema, and does not collect raft_env tests.
Normal DUT runs still require and validate the HAL schema.

Optional implementation smoke coverage: TELCOVOICE_CALL_LOG_SMOKE_PARAMETERS
is a JSON array of exact, full schema-listed CallLog session leaf paths.
When set, only those positive CallLog cases and the existing negatives are
collected, with call-log-smoke IDs. Exact paths are read directly without
subtree discovery or instance substitution. Replies must still pass strict
schema/type/value validation. This is not full schema or native conformance.
Leave the variable unset for the default full conformance selection.
"""
import ctypes
import errno
import json
import os
import re
import shlex
import socket
import struct
import subprocess
import sys
import tempfile
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass, field as data_field
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
if __name__ == "__main__":
    # Direct script use (see `main` at the end of this file): the DUT tooling
    # commands run outside pytest, so bootstrap what tests/conftest.py does.
    if str(ROOT) not in sys.path:
        sys.path.insert(0, str(ROOT))
    from framework.core.configuration import configure, create_settings
    configure(create_settings())

from framework.core.configuration import configure, create_settings, get_settings
from framework.core.core import load_profile, profile_parameters
from configs import telcovoice_settings as compat
from configs.telcovoice_settings import apply_schema, load_schema
from framework.raft.execution import expand_aliases, field, parse_api_list, run
from framework.reports.reporting import emit

# No module-wide raft marker: the DUT cases request the raft_env fixture, which
# the framework treats as the DUT trigger, so the offline sections at the end
# of this module run without a DUT.
pytestmark = [pytest.mark.component("telcovoice"), pytest.mark.L1]

COMPONENT = "telcovoice"
STATIC_APIS = {
    "TelcoVoiceMgrHal_Init", "TelcoVoiceMgrHal_GetVoiceServices",
    "TelcoVoiceMgrHal_GetInitData", "TelcoVoiceMgrHal_InitData",
}
REGISTRATION = get_settings().components[COMPONENT]
OPTIONS = REGISTRATION.options
VS = OPTIONS["voice_service_index"]
PREFIX = f"Device.Services.VoiceService.{VS}."
ACTION_PARAMETERS = frozenset(PREFIX + name for name in (
    "X_RDK_FactoryReset",
    "SIP.Network.1.X_RDK-Central_COM_NetworkDisconnect",
    "POTS.FXS.1.DiagTests.DiagnosticsState", "POTS.FXS.1.DiagTests.TestSelector",
    "Terminal.1.DiagTests.DiagnosticsState", "Terminal.1.DiagTests.TestSelector",
))
GET = "TelcoVoiceHal_GetSingleParameter"
SET = "TelcoVoiceMgrHal_SetParam"
TYPED = {
    "bool": (SET + "Bool", "bValue", 0),
    "int": (SET + "Int", "iValue", 1),
    "uint": (SET + "ULong", "uValue", 2),
    "string": (SET + "String", "sValue", 3),
}
API_COUNTS = {
    "TelcoVoiceMgrHal_Init": 1,
    "TelcoVoiceMgrHal_GetVoiceServices": 1,
    "TelcoVoiceMgrHal_GetInitData": 1,
    "TelcoVoiceMgrHal_InitData": 2,
    SET: 5, SET + "String": 10, SET + "Bool": 2,
    SET + "ULong": 0, SET + "Int": 0, GET: 441,  # updated from CASES below
    "TelcoVoiceMgrHal_GetCallLogData": 4,
    "TelcoVoiceHal_GetCallLogStats": 4, "TelcoVoiceHal_GetLineStats": 4,
    "TelcoVoiceMgrHal_AddCallCtrlOutMap": 4,
    "TelcoVoiceMgrHal_AddCallCtrlNumberingPlan": 4,
    "TelcoVoiceMgrHal_DelParam": 4, "TelcoVoiceMgrHal_SetLinkUp": 5,
    "TelcoVoiceMgrHal_GetCapabilities": 2,
    "TelcoVoiceMgrHal_GetVoiceProfile": 2,
    "TelcoVoiceMgrHal_GetPhyInterface": 2,
    "TelcoVoiceMgrHal_EventSubscribe": 7,
    "eventcb_FirewallRuleData": 4, "TelcoVoiceMgrHal_SendJsonRequest": 8,
}

def _local_records(profile, api, category):
    records = profile[api][category]["cases"]
    ids = [case["Case_ID"] for case in records]
    if any(type(number) is not int or number < 1 for number in ids) or len(set(ids)) != len(ids):
        raise ValueError(f"{api}/{category}: Case_ID must be positive and unique")
    if api != SET and ids != list(range(1, len(ids) + 1)):
        raise ValueError(f"{api}/{category}: Case_ID must be sequential from 1")
    return records


def _resolve_inputs(value, index):
    """Resolve nested input placeholders, preserving numeric service indexes."""
    if isinstance(value, dict):
        return {key: _resolve_inputs(item, index) for key, item in value.items()}
    if isinstance(value, list):
        return [_resolve_inputs(item, index) for item in value]
    if isinstance(value, str):
        return index if value == "$vs" else value.replace("$vs", str(index))
    return value


HOST_ONLY = os.environ.get("TELCOVOICE_L1_HOST_ONLY") == "1"


def _parse_cli_config(argv=None):
    import argparse

    parser = argparse.ArgumentParser(add_help=False, allow_abbrev=False)
    parser.add_argument("--config", default=os.environ.get("RAFT_CONFIG") or "configs/rack.yml")
    return parser.parse_known_args(argv)[0].config


def _load_schema_for_config(config):
    if HOST_ONLY:
        return None
    if config and not (os.environ.get("TELCOVOICE_HAL_SCHEMA") or OPTIONS.get("hal_schema_path")):
        from framework.raft.execution import RaftEnvironment
        return load_schema(
            OPTIONS, ROOT, read_remote=RaftEnvironment(config, COMPONENT).run_command_result)
    return load_schema(OPTIONS, ROOT)


CLI_CONFIG = _parse_cli_config() if __name__ == "__main__" else None
SCHEMA = _load_schema_for_config(CLI_CONFIG)
SETTER_PREFIX = PREFIX if SCHEMA is not None else "Device.Services.VoiceService.1."


def _fixed_negative_fixtures():
    """Return fresh fixed argument-error fixtures; schema negatives stay separate."""
    prefix = "Device.Services.VoiceService.$vs."
    call_log = prefix + "CallLog.1.Session.1.Source.RTP."
    line_stats = prefix + "CallControl.Line.1.Stats.RTP."
    event = prefix + "X_RDK_Firewall_Rule_Data"
    rows = {
        SET: [
            {"pName": "Device.Services.VoiceService.1.Alias", "pType": 999, "pValue": "TEST"},
            {"pName": "Device.Services.VoiceService.1.Alias", "pType": 3, "pValue": None},
            {"pName": "Device.Services.VoiceService.1.Alias", "pType": 0, "pValue": "TEST"},
        ],
        "TelcoVoiceMgrHal_GetCallLogData": [
            {"handle": "LIVE_HANDLE", "ParamName": None},
            {"handle": "LIVE_HANDLE", "ParamName": prefix + "Unknown.Parameter"},
            {"handle": "NULL", "ParamName": call_log + "ReceiveInterarrivalJitter"},
        ],
        "TelcoVoiceHal_GetCallLogStats": [
            {"param_name": None},
            {"param_name": prefix + "Unknown.Parameter"},
            {"param_name": call_log + "PacketsReceived"},
        ],
        "TelcoVoiceHal_GetLineStats": [
            {"param_name": None},
            {"param_name": prefix + "Unknown.Parameter"},
            {"param_name": line_stats + "PacketsReceived"},
        ],
        "TelcoVoiceMgrHal_DelParam": [
            {"param_name": None}, {"param_name": ""},
            {"param_name": prefix + "Unknown.Parameter"},
        ],
        "TelcoVoiceMgrHal_EventSubscribe": [
            {"callback": "NULL", "event_name": event, "event_notification_type": "onChange"},
            {"callback": "ENABLE", "event_name": None, "event_notification_type": "onChange"},
            {"callback": "ENABLE", "event_name": event, "event_notification_type": "invalid"},
        ],
        "eventcb_FirewallRuleData": [{"msg": "not-json", "len": 8}],
        "TelcoVoiceMgrHal_SendJsonRequest": [
            {"action": None, "name": None, "type": None, "value": None},
        ],
    }
    for suffix, list_key in (
        ("AddCallCtrlOutMap", "CallCtrlOutMapList"),
        ("AddCallCtrlNumberingPlan", "CallCtrlNumPlanList"),
    ):
        valid = {"pVoiceService": "LIVE_HANDLE", "pInsNumber": "INSTANCE_POINTER",
                 list_key: "LIVE_LIST"}
        rows["TelcoVoiceMgrHal_" + suffix] = [
            {**valid, key: None} for key in ("pVoiceService", "pInsNumber", list_key)
        ]
    link = {"uVsIndex": "$vs", "dns_server_address": "CONFIGURED_DNS",
            "ipAddrFamily": "IPv6", "wanIpAddress": "2a02:c7c:3a0c:5300::1"}
    rows["TelcoVoiceMgrHal_SetLinkUp"] = [
        {**link, key: None} for key in ("dns_server_address", "ipAddrFamily", "wanIpAddress")
    ] + [{**link, "uVsIndex": 999999}]
    for suffix in ("GetCapabilities", "GetVoiceProfile", "GetPhyInterface"):
        rows["TelcoVoiceMgrHal_" + suffix] = [{"vsIndex": "$vs", "output": None}]
    return {
        api: [{"Case_ID": number, "parameters": parameters}
              for number, parameters in enumerate(parameters_list, 4 if api == SET else 1)]
        for api, parameters_list in rows.items()
    }


def _load_inputs():
    profile = _resolve_inputs(
        compat.initialize_profile_sections(load_profile(REGISTRATION.profile, {})), VS)
    for api, fixtures in _fixed_negative_fixtures().items():
        if profile[api]["invalid"]["cases"]:
            raise ValueError(f"{api}: fixed negative fixtures belong in the Python test script")
        profile[api]["invalid"]["cases"] = _resolve_inputs(fixtures, VS)
    if not HOST_ONLY:
        profile = apply_schema(profile, SCHEMA, VS)
    for api, section in profile.items():
        if api in API_COUNTS and api not in STATIC_APIS:
            name_key = "name" if api == GET else "HalName" if api in {
                entry[0] for entry in TYPED.values()
            } else None
            if name_key:
                prefix = PREFIX if api == GET else SETTER_PREFIX
                for category in ("valid", "invalid"):
                    for record in section[category]["cases"]:
                        name = record["parameters"][name_key]
                        if isinstance(name, str) and not name.startswith("Device."):
                            record["parameters"][name_key] = prefix + name
            profile_parameters(profile, {
                "section": api, "groups": ["valid", "invalid"],
                "inputs": {column: column for column in section["columns"]},
            })
            for category in ("valid", "invalid"):
                _local_records(profile, api, category)
    return profile


PROFILE = _load_inputs()
# Shared test candidates belong to the test, not to a second profile schema.
INPUTS = {
    "string_variants": ["", "TEST", None, "OVERLONG"],
    "bool_variants": [1, 0],
    "int_variants": [0, 1, -1, 2147483647],
    "uint_variants": [0, 1, 4294967295],
    "int_min": -2147483648,
    "ulong_max": "ULONG_MAX",
    "exact_json_requests": {
        "empty_object": {},
        "unknown_action_only": {"action": "unknownAction"},
    },
}


def _inventory(profile=None, *, setters=False, category="valid"):
    """Read flat API rows; getter type/value fields are fixtures, not inputs."""
    profile = PROFILE if profile is None else profile
    rows = []
    groups = [(kind, api, "HalName", key) for kind, (api, key, _) in TYPED.items()]
    if not setters:
        groups = [(None, GET, "name", "value")]
    for kind, api, name_key, key in groups:
        records = _local_records(profile, api, category)
        for case in records:
            parameters = case["parameters"]
            name, value = parameters[name_key], parameters[key]
            prefix = SETTER_PREFIX if setters else PREFIX
            if not isinstance(name, str) or not name.startswith(prefix):
                raise ValueError(f"Invalid HAL parameter name: {name!r}")
            row_kind = kind
            if not setters:
                type_id = parameters["type"]
                if type(type_id) is not int or type_id not in range(4):
                    raise ValueError(f"Invalid getter type: {name}")
                row_kind = next(k for k, entry in TYPED.items() if entry[2] == type_id)
            if row_kind == "string":
                if not isinstance(value, str):
                    raise ValueError(f"Invalid string baseline: {name}")
                observed = value
            elif row_kind == "bool":
                if type(value) is not int or value not in (0, 1):
                    raise ValueError(f"Invalid boolean baseline: {name}")
                observed = "true" if value else "false"
            else:
                if type(value) is not int or (row_kind == "uint" and value < 0):
                    raise ValueError(f"Invalid numeric baseline: {name}")
                observed = str(value)
            rows.append({
                "name": name[len(prefix):], "type": row_kind, "observed": observed,
            })
    if len({row["name"] for row in rows}) != len(rows):
        raise ValueError("Expected unique TelcoVoice parameter names")
    return tuple(rows)


INVENTORY = _inventory()
_writable_rows = _inventory(setters=True)
# Typed setter invalid rows: names the DUT rejected on a same-value
# setParameters write (moved there by `reclassify-setters`, see `main` below).
# They stay metadata-writable (so static generic cases remain valid inputs)
# but every write to them is expected to be rejected (-1) without state change.
_rejected_rows = _inventory(setters=True, category="invalid")
DUT_REJECTED_SETTERS = frozenset(
    SETTER_PREFIX + row["name"] for row in _rejected_rows
)
CONFIRMED_WRITABLE_PARAMETERS = frozenset(
    SETTER_PREFIX + row["name"]
    for row in _writable_rows + _rejected_rows
)
if DUT_REJECTED_SETTERS & {SETTER_PREFIX + r["name"] for r in _writable_rows}:
    raise ValueError("A setter name is listed in both the valid and invalid typed groups")
_seed_names = ("Alias", "X_RDK_DisableLoopCurrentUntilRegistered", "X_RDK_BoundIfName")
_writable_by_name = {row["name"]: row for row in _writable_rows}
_getter_names = {row["name"] for row in INVENTORY}
# A seed is only a setter target while the DUT still reports its getter as
# supported (valid getter record); unsupported names live in the invalid group.
_original_setters = tuple(
    _writable_by_name[name] for name in _seed_names
    if name in _writable_by_name and name in _getter_names
)
_original_names = {row["name"] for row in _original_setters}
SETTER_INVENTORY = _original_setters + tuple(
    row for row in INVENTORY
    if PREFIX + row["name"] in CONFIRMED_WRITABLE_PARAMETERS
    and PREFIX + row["name"] not in DUT_REJECTED_SETTERS
    and row["name"] not in _original_names
)
if not {PREFIX + row["name"] for row in SETTER_INVENTORY} <= CONFIRMED_WRITABLE_PARAMETERS:
    raise ValueError("Setter inventory contains an unconfirmed writable target")
if not {row["name"] for row in SETTER_INVENTORY} <= {row["name"] for row in INVENTORY}:
    raise ValueError("Setter targets require independent getter records")
for _category in (() if HOST_ONLY or SCHEMA is not None else ("valid", "invalid")):
    if any(record["parameters"]["pName"] not in CONFIRMED_WRITABLE_PARAMETERS
           for record in _local_records(PROFILE, SET, _category)):
        raise ValueError("Generic setter contains an unconfirmed writable target")


def _inputs(api, category, case_id):
    """Select a fixed JSON input by its API/category-local Case_ID."""
    records = _local_records(PROFILE, api, category)
    matches = [case for case in records if case["Case_ID"] == case_id]
    if len(matches) != 1:
        raise ValueError(f"{api}/{category}/{case_id}: expected one JSON input")
    if api == GET:
        return {"name": matches[0]["parameters"]["name"]}
    return dict(matches[0]["parameters"])


@dataclass(frozen=True)
class Case:
    case_id: int
    api: str
    label: str
    parameters: dict = data_field(default_factory=dict)
    expected: object = None
    category: str = "valid"
    kind: str = "call"
    dm_type: str = ""
    output_pointer: object = None
    reason: str = ""
    # Where the request inputs come from: "dynamic" (JSON profile), "static"
    # (literals in this script) or "mixed" (JSON target, script candidate value).
    source: str = "static"

    @property
    def identity(self):
        return f"{self.api}/{self.category}/{self.case_id}"


PROFILE_NAME = str(REGISTRATION.profile)
INPUT_SOURCE = (f"HAL schema + API fixtures in {PROFILE_NAME}"
                if SCHEMA is not None else f"JSON profile {PROFILE_NAME}")
SOURCE_LABELS = {
    "dynamic": f"dynamic | inputs taken from the {INPUT_SOURCE}",
    "static": "static | inputs hard-coded in the test script",
    "mixed": (f"mixed | target name/fixture value from {INPUT_SOURCE}, "
              "candidate value hard-coded in the test script"),
}


def announce_source(source):
    """Report on the console whether the case inputs are dynamic or static."""
    emit("SOURCE", SOURCE_LABELS[source])


def _string_candidates(observed):
    """Keep distinct normal values without merging NULL/overlength contracts."""
    yield "observed", observed
    labels = ("empty", "representative", "NULL-value", "overlong")
    seen = {observed}
    for label, value in zip(labels, INPUTS["string_variants"]):
        if label in ("empty", "representative"):
            if value in seen:
                continue
            seen.add(value)
        yield label, value


def _build_cases():
    cases = []
    local_ids = Counter()
    input_ids = Counter()

    def add(api, label, parameters=None, expected=None, category="valid", case_id=None,
            source=None, **kwargs):
        scope = (api, category)
        local_ids[scope] += 1
        if parameters is None:
            input_ids[scope] += 1
            parameters = _inputs(api, category, input_ids[scope])
            source = "dynamic"
        elif source is None:
            source = "static"
        cases.append(Case(case_id if case_id is not None else local_ids[scope],
                          api, label, parameters, expected, category, source=source,
                          **kwargs))

    generic_labels = {
        "valid": {1: ("generic-bool", "bool"), 4: ("generic-string", "string")},
        "invalid": {4: ("invalid-type", "string"), 5: ("NULL-value", "string"),
                    6: ("mismatched-type", "string")},
    }
    for category in ("valid", "invalid"):
        for record in _local_records(PROFILE, SET, category):
            case_id = record["Case_ID"]
            label, kind = generic_labels[category][case_id]
            parameters = dict(record["parameters"])
            malformed = category == "invalid"
            reason = ""
            if malformed and SCHEMA is not None:
                target_row = next(
                    (row for row in SETTER_INVENTORY if row["type"] == "string"), None)
                if target_row is None:
                    reason = "Malformed setter tests require a readable/writable schema string target"
                else:
                    parameters["pName"] = PREFIX + target_row["name"]
            target = parameters["pName"]
            rejected = (category == "valid" and (
                target in DUT_REJECTED_SETTERS or (
                    SCHEMA is not None and target not in {
                        PREFIX + row["name"] for row in _writable_rows
                    }
                )
            ))
            add(SET, label, parameters,
                category="invalid" if rejected else category,
                case_id=None if SCHEMA is not None else case_id,
                expected=-1 if category == "invalid" or rejected else None,
                kind="malformed-write" if malformed else "rejected-write" if rejected else "write",
                dm_type=kind, source="dynamic", reason=reason)

    generic_names = {
        record["parameters"]["pName"]
        for record in _local_records(PROFILE, SET, "valid")
    }
    next_generic_id = max(
        (record["Case_ID"] for record in _local_records(PROFILE, SET, "valid")),
        default=0,
    ) + 1
    for row in SETTER_INVENTORY:
        name = PREFIX + row["name"]
        if name in generic_names:
            continue
        add(SET, f"generic-{row['name']}", {
            "pName": name, "pType": TYPED[row["type"]][2],
            "pValue": row["observed"],
        }, case_id=next_generic_id, kind="write", dm_type=row["type"], source="dynamic")
        next_generic_id += 1

    # Numeric candidates retain ordered deduplication and symbolic duplicates.
    if SCHEMA is not None:
        for row in _writable_rows:
            if row["name"] not in _getter_names:
                api, key, _ = TYPED[row["type"]]
                value = (row["observed"] if row["type"] == "string"
                         else int(row["observed"] == "true") if row["type"] == "bool"
                         else int(row["observed"]))
                add(api, f"{row['name']}-write-only",
                    {"HalName": PREFIX + row["name"], key: value},
                    kind="write", dm_type=row["type"], source="dynamic",
                    reason="Schema setter has no getter; cannot snapshot and restore")
    for row in SETTER_INVENTORY:
        kind, name = row["type"], PREFIX + row["name"]
        api, key, _ = TYPED[kind]
        if kind == "string":
            candidates = _string_candidates(row["observed"])
        elif kind == "bool":
            candidates = list(zip(("TRUE", "FALSE"), INPUTS["bool_variants"]))
        else:
            values = [int(row["observed"]), *INPUTS[kind + "_variants"]]
            candidates = [(str(value), value) for value in dict.fromkeys(values)]
            candidates.append(("INT_MIN", INPUTS["int_min"]) if kind == "int"
                              else ("ULONG_MAX", INPUTS["ulong_max"]))
        for label, value in candidates:
            add(api, f"{row['name']}-{label}", {"HalName": name, key: value},
                expected=-1 if label == "NULL-value" else None,
                category="invalid" if label in ("NULL-value", "overlong") else "valid",
                kind="overlong" if label == "overlong" else "write", dm_type=kind,
                source="dynamic" if label == "observed" else "mixed")
    # Setter names the DUT rejected on a same-value write (typed invalid
    # group, `reclassify-setters` command below): writing the observed
    # value back must be rejected (-1); the readback proves no state change.
    next_generic_invalid_id = max(
        record["Case_ID"] for record in _local_records(PROFILE, SET, "invalid")
    ) + 1
    for row in _rejected_rows:
        kind, name = row["type"], PREFIX + row["name"]
        api, key, type_id = TYPED[kind]
        value = (row["observed"] if kind == "string"
                 else 1 if row["observed"] == "true" else 0 if kind == "bool"
                 else int(row["observed"]))
        add(api, f"unsupported-{row['name']}", {"HalName": name, key: value},
            expected=-1, category="invalid", kind="rejected-write", dm_type=kind,
            source="dynamic")
        add(SET, f"generic-unsupported-{row['name']}", {
            "pName": name, "pType": type_id, "pValue": row["observed"],
        }, expected=-1, category="invalid", case_id=next_generic_invalid_id,
            kind="rejected-write", dm_type=kind, source="dynamic")
        next_generic_invalid_id += 1
    for row in INVENTORY:
        add(GET, row["name"], {"name": PREFIX + row["name"]},
            expected=0, kind="read", dm_type=row["type"], source="dynamic")
    # Fixed argument-error scenarios belong to the test, not the schema profile.
    add(GET, "NULL-struct", {"name": PREFIX + "Alias"},
        expected=-1, category="invalid", output_pointer="NULL_PARAM")
    add(GET, "NULL-name-member", {}, expected=-1, category="invalid",
        reason="hal_param_t.name is a fixed C array, not a nullable pointer")
    add(GET, "unknown-parameter", {"name": PREFIX + "Unknown.Parameter"},
        expected=-1, category="invalid")
    add(GET, "nonexistent-instance",
        {"name": PREFIX + "CallControl.NumberingPlan.999999.Alias"},
        expected=-1, category="invalid")
    # Getter names the DUT reported as NOT_SUPPORTED (moved to the invalid
    # group by the `reclassify-getters` command below) must be rejected (-1).
    for record in _local_records(PROFILE, GET, "invalid"):
        parameters = record["parameters"]
        if parameters.get("type") is None:
            continue  # hand-written NULL/unknown/nonexistent inputs above
        dm_type = next(k for k, entry in TYPED.items() if entry[2] == parameters["type"])
        add(GET, "unsupported-" + parameters["name"][len(PREFIX):],
            {"name": parameters["name"]}, expected=-1, category="invalid",
            kind="read", dm_type=dm_type, source="dynamic")

    api = "TelcoVoiceMgrHal_GetCallLogData"
    # GetCallLogData(handle, ParamName): telcovoice_compat reads ParamName via
    # getParameters; a NULL handle is the nullOutput contract.
    for record in _local_records(PROFILE, api, "valid"):
        add(api, record["parameters"]["ParamName"], dict(record["parameters"]),
            expected=0, source="dynamic")
    for label in ("NULL-name", "unknown-name"):
        add(api, label, category="invalid", expected=-1)
    add(api, "NULL-service", expected=-1, category="invalid")

    for suffix in ("GetCallLogStats", "GetLineStats"):
        api = "TelcoVoiceHal_" + suffix
        for record in _local_records(PROFILE, api, "valid"):
            add(api, record["parameters"]["param_name"], dict(record["parameters"]),
                expected=0, source="dynamic")
        add(api, "NULL-name", expected=-1, category="invalid")
        add(api, "unknown-name", expected=-1, category="invalid")
        add(api, "NULL-output", expected=-1, category="invalid", output_pointer="NULL_STATS")

    for suffix in ("AddCallCtrlOutMap", "AddCallCtrlNumberingPlan"):
        for label in ("valid-handles", "NULL-service", "NULL-instance", "NULL-list"):
            # Driven through the dispatcher's addCallCtrl* operations, which
            # own the ANSC_HANDLE objects on the DUT; gated by DML_APIS.
            add("TelcoVoiceMgrHal_" + suffix, label,
                expected=0 if label == "valid-handles" else -1,
                category="valid" if label == "valid-handles" else "invalid")

    api = "TelcoVoiceMgrHal_DelParam"
    add(api, "existing-removable-object", {},
        reason="json-hal exposes no delete action and the DUT inventory has no disposable "
               "object to create and restore")
    for label in ("NULL-path", "empty-path", "unknown-path"):
        add(api, label, category="invalid", expected=-1)

    for label in ("observed-IPv6", "NULL-DNS", "NULL-family", "NULL-WAN-IP", "unknown-instance"):
        add("TelcoVoiceMgrHal_SetLinkUp", label,
            category="valid" if label == "observed-IPv6" else "invalid",
            expected=0 if label == "observed-IPv6" else -1)

    # GetCapabilities/GetVoiceProfile(vsIndex, *output): translated by
    # telcovoice_compat to getParameters subtree reads of Capabilities. and
    # VoIPProfile. of that VoiceService; output null -> nullOutput.
    for suffix in ("GetCapabilities", "GetVoiceProfile"):
        for label in ("valid-output", "NULL-output"):
            add("TelcoVoiceMgrHal_" + suffix, label,
                category="invalid" if label == "NULL-output" else "valid",
                expected=-1 if label == "NULL-output" else 0)

    # GetPhyInterface(vsIndex, *output): translated by telcovoice_compat to a
    # getParameters read of the v2 POTS.FXS.1 leaves of that VoiceService.
    # The NULL-output variant is served by the dispatcher's nullOutput
    # operation (status -1 / HAL operation failed without a json-hal
    # exchange); it skips at CALL only when the flashed VL does not list it.
    api = "TelcoVoiceMgrHal_GetPhyInterface"
    add(api, "valid-output", expected=0)
    add(api, "NULL-output", expected=-1, category="invalid")

    api = "TelcoVoiceMgrHal_EventSubscribe"
    for record in _local_records(PROFILE, api, "valid"):
        parameters = record["parameters"]
        # Write-class API: gated by --allow-dut-state-changes and writes_approved.
        # Verifies the subscription is accepted (status 0); event delivery and
        # callback content are covered by eventcb_FirewallRuleData / getEvents.
        add(api, parameters["event_notification_type"], dict(parameters),
            expected=0, source="dynamic")
    for label in ("NULL-callback", "NULL-name", "invalid-notification"):
        add(api, label, expected=-1, category="invalid")

    api = "eventcb_FirewallRuleData"
    # Opaque recorder input, NOT a schema-confirmed manager firewall event.
    # Exercise nested JSON quoting and backslashes without applying DUT rules.
    recorder_message = json.dumps({"recorder_probe": 'quoted "value" and \\path'},
                                  separators=(",", ":"))
    add(api, "recorder-escaped-JSON-actual-length",
        {"msg": recorder_message, "len": len(recorder_message.encode("utf-8"))},
        expected=0)
    add(api, "NULL-message-zero-length", expected=0)
    add(api, "malformed-JSON-actual-length", expected=0, category="invalid")
    add(api, "recorder-JSON-negative-length",
        {"msg": recorder_message, "len": -1}, expected=0, category="invalid")

    api = "TelcoVoiceMgrHal_SendJsonRequest"
    for record in _local_records(PROFILE, api, "valid"):
        parameters = record["parameters"]
        action = parameters["action"]
        reason = ""
        expected = None
        write_options = {}
        if action == "setParameters":
            row = next((row for row in SETTER_INVENTORY
                        if PREFIX + row["name"] not in ACTION_PARAMETERS
                        and PREFIX + row["name"] in CONFIRMED_WRITABLE_PARAMETERS), None)
            if row is None:
                reason = "JSON write requires a readable/writable non-action scalar target"
            else:
                parameters = {
                    "action": action, "name": PREFIX + row["name"],
                    "type": compat.TYPE_LABELS[TYPED[row["type"]][2]],
                    "value": row["observed"],
                }
                write_options = {"kind": "write", "dm_type": row["type"]}
        elif action == "subscribeEvent":
            reason = "Requires action-specific schema and isolated mutation/subscription cleanup fixture"
        elif action in ("getSchema", "getParameters", "getActiveSubscriptions"):
            # Read-only JSON actions require validated action-specific replies.
            # Actions the deployed VL does not list are skipped by the compat
            # layer at request time, never reported as failures.
            expected = 0
        add(api, action, dict(parameters), expected=expected, reason=reason,
            source="dynamic", **write_options)
    add(api, "NULL-jmsg", expected=-1, category="invalid")
    add(api, "empty-object", dict(INPUTS["exact_json_requests"]["empty_object"]), category="invalid",
        reason="IPC envelope builder cannot transmit an exact empty JSON object")
    add(api, "unknown-action-only", dict(INPUTS["exact_json_requests"]["unknown_action_only"]), category="invalid",
        reason="IPC envelope builder cannot transmit an exact action-only JSON object")

    # Scalar restoration cannot undo action side effects.
    from dataclasses import replace
    return tuple(
        replace(case, reason="Action parameter requires an isolated trigger/cleanup fixture")
        if case.kind in ("write", "overlong")
        and case.parameters.get("HalName", case.parameters.get("pName")) in ACTION_PARAMETERS
        else case
        for case in cases
    )


CASES = _build_cases()
API_COUNTS.update(Counter(case.api for case in CASES))


CALL_LOG_APIS = frozenset({
    "TelcoVoiceMgrHal_GetCallLogData", "TelcoVoiceHal_GetCallLogStats",
})


def _call_log_smoke_parameters(raw, cases):
    """Require an explicit, nonempty selection; never infer support from failures."""
    if raw is None:
        return None
    try:
        names = json.loads(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError("TELCOVOICE_CALL_LOG_SMOKE_PARAMETERS must be a JSON array") from exc
    if not isinstance(names, list) or not names or any(
            not isinstance(name, str) or not name for name in names):
        raise ValueError("CallLog smoke selection requires a nonempty array of exact paths")
    if len(set(names)) != len(names):
        raise ValueError("CallLog smoke selection contains duplicate paths")
    selected = frozenset(names)
    for api in sorted(CALL_LOG_APIS):
        available = {
            case.parameters.get("ParamName", case.parameters.get("param_name"))
            for case in cases if case.api == api and case.category == "valid"
        }
        missing = selected - available
        if missing:
            raise ValueError(
                f"CallLog smoke paths are not positive schema/profile cases for {api}: "
                + ", ".join(sorted(missing)))
    return selected


CALL_LOG_SMOKE_PARAMETERS = _call_log_smoke_parameters(
    os.environ.get("TELCOVOICE_CALL_LOG_SMOKE_PARAMETERS"), CASES)


def _params(api=None):
    """Select writable-only setter targets without renumbering JSON cases."""
    for case in CASES:
        if api is not None and case.api != api:
            continue
        smoke = CALL_LOG_SMOKE_PARAMETERS is not None and case.api in CALL_LOG_APIS
        if smoke and case.category == "valid":
            name = case.parameters.get("ParamName", case.parameters.get("param_name"))
            if name not in CALL_LOG_SMOKE_PARAMETERS:
                continue
        if case.api in {SET, *(entry[0] for entry in TYPED.values())}:
            name = case.parameters.get("HalName", case.parameters.get("pName"))
            if name not in CONFIRMED_WRITABLE_PARAMETERS and case.kind != "malformed-write":
                continue
        marks = [pytest.mark.hal_case(api=case.api, case_type=case.category,
                                      case_id=case.case_id, source=case.source)]
        if case.reason:
            marks.append(pytest.mark.skip(reason=case.reason))
        yield pytest.param(
            case,
            id=("call-log-smoke-" if smoke else "")
            + f"{case.api}-{case.category}-{case.case_id:04d}-{case.label}",
            marks=marks,
        )


def _text(output, key):
    """Read exactly one output field, preserving spaces and empty values."""
    matches = re.findall(rf"^{re.escape(key)}: ?([^\r\n]*)\r?$", output, re.MULTILINE)
    assert len(matches) == 1, f"Expected one {key!r} field: {output!r}"
    return matches[0]


def _check(result, expected):
    assert type(expected) is int and expected in (0, -1), "Expected one exact HAL status"
    assert field(result["output"], "status") == expected, result
    assert result["returncode"] == (0 if expected == 0 else 1), result
    if expected == -1:
        # A transport/parser failure is NOT evidence of HAL rejection.
        assert _text(result["output"], "error") == "HAL operation failed", result
    else:
        assert not re.search(r"^error:", result["output"], re.MULTILINE), result


def _check_list_builder(result, case, expected):
    """NULL cases validate the dispatcher, not native HAL NULL handling."""
    if case.label in {"NULL-service", "NULL-instance", "NULL-list"}:
        assert expected == -1, "Dispatcher NULL rejection must not expect success"
        assert field(result["output"], "status") == -1, result
        assert result["returncode"] == 1, result
        assert _text(result["output"], "error") == "dispatcher rejected NULL argument", result
        assert _text(result["output"], "reason") == "native API not called", result
    else:
        _check(result, expected)


def _write_target(case):
    """Exact HAL parameter name mutated by a setter case (None for non-writes)."""
    if case.kind not in ("write", "overlong"):
        return None
    if case.api == compat.LEGACY_SEND_JSON:
        return case.parameters.get("name")
    return case.parameters.get("HalName", case.parameters.get("pName"))


_APPROVED_WRITES = None


@pytest.fixture(scope="module", autouse=True)
def _approved_writes(request):
    """Resolve the approved write targets once per module.

    The profile's l1_writable_parameters list is always honoured. With
    --allow-dut-state-changes every parameter that has a getter record in the
    HAL profile is approved as well, because only those can be snapshotted
    before the write and restored afterwards by _restore_parameter().
    """
    global _APPROVED_WRITES
    approved = OPTIONS.get("l1_writable_parameters", [])
    assert isinstance(approved, list) and all(isinstance(item, str) for item in approved), (
        "l1_writable_parameters must be an exact-name list; wildcards are not supported")
    approved = set(approved)
    if request.config.getoption("--allow-dut-state-changes"):
        approved |= {PREFIX + row["name"] for row in INVENTORY}
    _APPROVED_WRITES = frozenset(approved)
    try:
        yield _APPROVED_WRITES
    finally:
        _APPROVED_WRITES = None


def _approved():
    assert _APPROVED_WRITES is not None, "Write approvals are resolved by the _approved_writes fixture"
    return _APPROVED_WRITES


def _expected(case):
    announce_source(case.source)
    if case.reason:
        pytest.skip(case.reason)
    values = OPTIONS.get("l1_expected_status", {})
    assert isinstance(values, dict), (
        "l1_expected_status must map a parameter name or API/category/Case_ID to 0 or -1")
    assert all(isinstance(key, str) and (key.count("/") == 2 or key.startswith("Device."))
               for key in values), (
        "Use exact parameter names or API/category/Case_ID keys in l1_expected_status; "
        "global numeric keys are not supported")
    target = _write_target(case)
    configured = values.get(case.identity)
    if configured is None and target is not None:
        configured = values.get(target)
    if case.expected is not None:
        if configured is not None:
            assert type(configured) is int and configured == case.expected, (
                f"{case.identity}: cannot override a fixed contract ({case.expected})")
        return case.expected
    if configured is None and case.kind == "write" and case.category == "valid":
        if target in _approved():
            # Approval (profile list or --allow-dut-state-changes with a getter
            # record) asserts that the HAL supports reversible writes to this
            # name, so a valid write is expected to succeed unless the DUT
            # options override it.
            configured = 0
    if configured is None:
        pytest.skip(f"{case.identity}: approve {target or 'this case'} in l1_writable_parameters, "
                    "run with --allow-dut-state-changes, or set a DUT-specific "
                    "l1_expected_status (0 or -1)")
    assert type(configured) is int and configured in (0, -1), (
        f"{case.identity}: l1_expected_status must be the integer 0 or -1")
    return configured


def _json_safe(parameters):
    """The deployed C parser rejects quotes, escapes, and control characters."""
    for value in parameters.values():
        if isinstance(value, str) and any(
            char in '"\\' or ord(char) < 32 or ord(char) > 126 for char in value
        ):
            return False
    return True


def _request_kwargs(api, parameters, output_pointer=None):
    """Prepare faithful transport inputs without executing the API."""
    kwargs = {
        "timeout_seconds": OPTIONS.get(
            "init_timeout_seconds" if api == "TelcoVoiceMgrHal_Init"
            else "request_timeout_seconds", 150),
    }
    if output_pointer:
        kwargs["output_pointer"] = output_pointer
        # The CLI forbids mixing --json with named fields, including the
        # dispatcher's --output-pointer selector. These pointer tests use
        # nonempty string tokens, so send their inputs through field mode.
        # Never turn a JSON null, empty string, or whitespace into a token.
        if not all(isinstance(value, str) and value
                   and not value.startswith("--")
                   and not any(char.isspace() for char in value)
                   and _json_safe({key: value})
                   for key, value in parameters.items()):
            pytest.skip("Pointer-test input cannot be represented faithfully by field transport")
        kwargs["parameters"] = dict(parameters)
        return kwargs
    if api == "TelcoVoiceMgrHal_InitData":
        # InitData is registered only in the dispatcher's named-field table.
        kwargs["parameters"] = dict(parameters)
        return kwargs
    if parameters:
        if parameters.get("uValue") == "ULONG_MAX":
            # Resolve ULONG_MAX on the DUT, never using the controller's ABI.
            kwargs["parameters"] = parameters
        else:
            # firewallRuleData uses the json-c dispatcher, not the legacy
            # flat-string parser. Permit quoting/escapes for printable recorder
            # messages only; retain the conservative guard for every other API.
            recorder_json = (
                api == "eventcb_FirewallRuleData"
                and set(parameters) == {"msg", "len"}
                and isinstance(parameters["msg"], str)
                and all(32 <= ord(char) <= 126 for char in parameters["msg"])
                and type(parameters["len"]) is int
            )
            if not _json_safe(parameters) and not recorder_json:
                pytest.skip("Input cannot be represented faithfully by the deployed JSON adapter")
            payload = json.dumps(parameters, separators=(",", ":"), ensure_ascii=True)
            if len(payload.encode("utf-8")) > 3000:
                pytest.skip("Input exceeds the conservative IPC payload budget; HAL not exercised")
            kwargs["parameters_json"] = payload
    return kwargs


def _invoke(raft_env, api, parameters, output_pointer=None):
    """Transport used by snapshot and restoration operations."""
    return run(
        COMPONENT, raft_env, api,
        **_request_kwargs(api, parameters, output_pointer),
    )


def _read(raft_env, name, dm_type):
    result = _invoke(raft_env, GET, {"name": name})
    _check(result, 0)
    assert _text(result["output"], "name") == name, result
    assert field(result["output"], "type") == TYPED[dm_type][2], result
    if dm_type == "string":
        document = compat._envelope(result.get("raw_output") or "")
        if document is not None:
            params = document.get("params", document.get("Params"))
            if isinstance(params, list) and len(params) == 1 and isinstance(params[0], dict):
                value = params[0].get("value", params[0].get("Value"))
                if isinstance(value, str):
                    return value
    return _text(result["output"], "value")


def _restore_value(value, dm_type):
    if dm_type == "string":
        if len(value.encode("utf-8")) >= 2048:
            pytest.skip("Snapshot exceeds the dispatcher's string restoration limit")
        return value
    if dm_type == "bool":
        assert value.lower() in ("true", "false", "0", "1"), "Invalid boolean snapshot"
        return 1 if value.lower() in ("true", "1") else 0
    number = int(value)
    assert (-2147483648 <= number <= 2147483647) if dm_type == "int" else number >= 0
    return number


@contextmanager
def _restore_parameter(raft_env, case, parameters):
    """Approve and snapshot a known parameter, restoring it on every exit."""
    name = parameters.get("HalName", parameters.get("pName"))
    known = {PREFIX + row["name"] for row in INVENTORY}
    if name not in known:
        if SCHEMA is not None:
            pytest.skip(f"Schema write to {name} has no getter for safe snapshot/restore")
        emit("RESTORE", f"none: {name} has no getter record in {PROFILE_NAME}; "
             "the write cannot be snapshotted or restored", "warning")
        yield
        return

    if case.kind in ("rejected-write", "malformed-write"):
        # No mutation is expected, but a changed value still needs recovery.
        original = _read(raft_env, name, case.dm_type)
        restore_api, restore_key, _ = TYPED[case.dm_type]
        restore = {"HalName": name, restore_key: _restore_value(original, case.dm_type)}
        if not _json_safe(restore) or len(json.dumps(restore).encode("utf-8")) > 3000:
            pytest.skip("Snapshot cannot be restored faithfully through the deployed adapter")
        emit("RESTORE", f"armed if changed: {name}={original!r}; the DUT is expected "
             "to reject the write, leaving the value unchanged")
        try:
            yield
        finally:
            try:
                changed = _read(raft_env, name, case.dm_type) != original
                if changed:
                    _check(_invoke(raft_env, restore_api, restore), 0)
                    assert _read(raft_env, name, case.dm_type) == original, (
                        f"{case.identity}: rejected-write restoration readback mismatch for {name}")
            except BaseException:
                from framework.raft.execution import _mark_unrecovered
                _mark_unrecovered(f"{case.identity}: rejected-write cleanup could not verify {name}")
                raise
            assert not changed, f"{case.identity}: rejected write changed {name}; snapshot restored"
            emit("RESTORE", f"done: {name} still {original!r} after the rejected write")
        return

    if name not in _approved():
        emit("RESTORE", f"not armed: {name} is not listed in l1_writable_parameters "
             "and --allow-dut-state-changes is not set", "warning")
        pytest.skip(f"{case.identity}: approve reversible writes to {name} explicitly")
    # This proves both snapshot readability and the runtime type before mutation.
    original = _read(raft_env, name, case.dm_type)
    restore_api, restore_key, _ = TYPED[case.dm_type]
    restore = {"HalName": name, restore_key: _restore_value(original, case.dm_type)}
    if not _json_safe(restore) or len(json.dumps(restore).encode("utf-8")) > 3000:
        pytest.skip("Snapshot cannot be restored faithfully through the deployed adapter")
    emit("RESTORE", f"armed: snapshot {name}={original!r}; restored via {restore_api} "
         "with readback after the test")
    try:
        yield
    finally:
        # Restore even on unexpected HAL success/failure or assertion failure.
        try:
            _check(_invoke(raft_env, restore_api, restore), 0)
            assert _read(raft_env, name, case.dm_type) == original, (
                f"{case.identity}: restoration readback mismatch for {name}")
        except BaseException:
            from framework.raft.execution import _mark_unrecovered
            _mark_unrecovered(f"{case.identity}: parameter cleanup could not restore {name}")
            raise
        emit("RESTORE", f"done: {name} restored to {original!r} and verified by readback")


@pytest.mark.feature(name="init")
@pytest.mark.parametrize("case_type, expected_status", [
    pytest.param("valid", 0, marks=pytest.mark.hal_case(
        api="TelcoVoiceMgrHal_Init", case_type="valid", case_id=1, source="static")),
])
def test_01_telcovoice_init(raft_env, case_type, expected_status):
    """Call JSON HAL init; retain the legacy selector and write approval gate."""
    announce_source("static")
    emit("RESTORE", "none: init establishes the baseline state every later test relies on")
    result = run(
        COMPONENT, raft_env, "init",
        **_request_kwargs("TelcoVoiceMgrHal_Init", {}),
    )
    _check(result, expected_status)


@pytest.mark.feature(name="voice_services")
@pytest.mark.parametrize("case_type, expected_status", [
    pytest.param("valid", 0, marks=pytest.mark.hal_case(
        api="TelcoVoiceMgrHal_GetVoiceServices", case_type="valid", case_id=1,
        source="static")),
])
def test_02_telcovoice_get_voice_services(raft_env, case_type, expected_status):
    """Call GetVoiceServices(void) and check its reported status."""
    announce_source("static")
    result = run(
        COMPONENT, raft_env, "TelcoVoiceMgrHal_GetVoiceServices",
        **_request_kwargs("TelcoVoiceMgrHal_GetVoiceServices", {}),
    )
    _check(result, expected_status)


@pytest.mark.feature(name="init_data")
@pytest.mark.parametrize("case_type, expected_status", [
    pytest.param("valid", 0, marks=pytest.mark.hal_case(
        api="TelcoVoiceMgrHal_GetInitData", case_type="valid", case_id=1, source="static")),
])
def test_03_telcovoice_get_init_data(raft_env, case_type, expected_status):
    """Call GetInitData(void) and check its reported status."""
    announce_source("static")
    result = run(
        COMPONENT, raft_env, "TelcoVoiceMgrHal_GetInitData",
        **_request_kwargs("TelcoVoiceMgrHal_GetInitData", {}),
    )
    _check(result, expected_status)


@pytest.mark.feature(name="init_data")
@pytest.mark.parametrize("case_type, b_status, expected_status", [
    pytest.param("valid", 1, 0, marks=pytest.mark.hal_case(
        api="TelcoVoiceMgrHal_InitData", case_type="valid", case_id=1, source="static")),
    pytest.param("valid", 0, 0, marks=pytest.mark.hal_case(
        api="TelcoVoiceMgrHal_InitData", case_type="valid", case_id=2, source="static")),
])
def test_04_telcovoice_init_data(raft_env, case_type, b_status, expected_status):
    """Pass only the declared bStatus Boolean input; retain the write gate.

    bStatus=0 flags the HAL as de-initialised, so that case re-asserts
    bStatus=1 afterwards (even when the assertion fails) to leave the
    initialised baseline the rest of the suite depends on.
    """
    announce_source("static")
    if b_status:
        emit("RESTORE", "none: bStatus=1 re-asserts the initialised baseline state")
    else:
        emit("RESTORE", "armed: bStatus=1 is re-issued after the test to restore "
             "the initialised baseline")
    try:
        result = run(
            COMPONENT, raft_env, "TelcoVoiceMgrHal_InitData",
            **_request_kwargs("TelcoVoiceMgrHal_InitData", {"bStatus": b_status}),
        )
        _check(result, expected_status)
    finally:
        if not b_status:
            try:
                restored = run(
                    COMPONENT, raft_env, "TelcoVoiceMgrHal_InitData",
                    **_request_kwargs("TelcoVoiceMgrHal_InitData", {"bStatus": 1}),
                )
                _check(restored, 0)
            except BaseException:
                from framework.raft.execution import _mark_unrecovered
                _mark_unrecovered("InitData(true) cleanup did not restore the HAL baseline")
                raise
            emit("RESTORE", "done: InitData bStatus=1 re-asserted after bStatus=0")


@pytest.mark.feature(name="parameters")
@pytest.mark.parametrize("case", tuple(_params(SET)))
def test_05_telcovoice_set_param(raft_env, case):
    """Set a generic typed value and restore any known target parameter."""
    expected = _expected(case)
    parameters = dict(case.parameters)
    with _restore_parameter(raft_env, case, parameters):
        result = run(
            COMPONENT, raft_env, "TelcoVoiceMgrHal_SetParam",
            **_request_kwargs("TelcoVoiceMgrHal_SetParam", parameters),
        )
        if case.kind == "malformed-write":
            _check_malformed_setter(result)
        else:
            _check(result, expected)


def _check_malformed_setter(result):
    """A dispatcher validation error is distinct from a vendor HAL rejection."""
    assert field(result["output"], "status") == -1, result
    assert result["returncode"] == 2, result
    assert _text(result["output"], "error") == "invalid params array", result


@pytest.mark.feature(name="string_parameters")
@pytest.mark.parametrize("case", tuple(_params(SET + "String")))
def test_06_telcovoice_set_param_string(raft_env, case):
    """Check string candidates, using only confirmed overlength boundaries."""
    expected = _expected(case)
    parameters = dict(case.parameters)
    if case.kind == "overlong":
        name = parameters["HalName"]
        limits = OPTIONS.get("l1_string_limits", {})
        assert isinstance(limits, dict), "l1_string_limits must map exact names to byte limits"
        limit = limits.get(name)
        if limit is None:
            pytest.skip(f"{case.identity}: configure confirmed l1_string_limits[{name!r}]")
        assert type(limit) is int and 0 <= limit <= 2048, "Unsupported string boundary"
        parameters["sValue"] = "X" * (limit + 1)
    with _restore_parameter(raft_env, case, parameters):
        result = run(
            COMPONENT, raft_env, "TelcoVoiceMgrHal_SetParamString",
            **_request_kwargs("TelcoVoiceMgrHal_SetParamString", parameters),
        )
        _check(result, expected)


@pytest.mark.feature(name="bool_parameters")
@pytest.mark.parametrize("case", tuple(_params(SET + "Bool")))
def test_07_telcovoice_set_param_bool(raft_env, case):
    """Check boolean inputs with typed snapshot and restoration readback."""
    expected = _expected(case)
    parameters = dict(case.parameters)
    with _restore_parameter(raft_env, case, parameters):
        result = run(
            COMPONENT, raft_env, "TelcoVoiceMgrHal_SetParamBool",
            **_request_kwargs("TelcoVoiceMgrHal_SetParamBool", parameters),
        )
        _check(result, expected)


@pytest.mark.feature(name="ulong_parameters")
@pytest.mark.parametrize("case", tuple(_params(SET + "ULong")))
def test_08_telcovoice_set_param_ulong(raft_env, case):
    """Check unsigned boundaries, resolving symbolic ULONG_MAX on the DUT."""
    expected = _expected(case)
    parameters = dict(case.parameters)
    with _restore_parameter(raft_env, case, parameters):
        result = run(
            COMPONENT, raft_env, "TelcoVoiceMgrHal_SetParamULong",
            **_request_kwargs("TelcoVoiceMgrHal_SetParamULong", parameters),
        )
        _check(result, expected)


@pytest.mark.feature(name="int_parameters")
@pytest.mark.parametrize("case", tuple(_params(SET + "Int")))
def test_09_telcovoice_set_param_int(raft_env, case):
    """Check signed integer boundaries and restore the original typed value."""
    expected = _expected(case)
    parameters = dict(case.parameters)
    with _restore_parameter(raft_env, case, parameters):
        result = run(
            COMPONENT, raft_env, "TelcoVoiceMgrHal_SetParamInt",
            **_request_kwargs("TelcoVoiceMgrHal_SetParamInt", parameters),
        )
        _check(result, expected)


@pytest.mark.feature(name="parameters")
@pytest.mark.parametrize("case", tuple(_params(GET)))
def test_10_telcovoice_get_single_parameter(raft_env, case):
    """Validate status, returned name, runtime type, and one value field."""
    expected = _expected(case)
    result = run(
        COMPONENT, raft_env, "TelcoVoiceHal_GetSingleParameter",
        **_request_kwargs(
            "TelcoVoiceHal_GetSingleParameter", case.parameters, case.output_pointer,
        ),
    )
    _check(result, expected)
    if case.category == "valid" and expected == 0:
        response = result["output"]
        assert _text(response, "name") == case.parameters["name"], result
        assert field(response, "type") == TYPED[case.dm_type][2], result
        # JSON baseline values are observations, not fixed-value oracles.
        _text(response, "value")


def _check_call_log_reply(result, parameters, expected):
    """Validate generic leaf coverage; this is not native DML conformance."""
    _check(result, expected)
    if expected != 0:
        return
    name = parameters.get("ParamName", parameters.get("param_name"))
    row = next((row for row in INVENTORY if PREFIX + row["name"] == name), None)
    assert row is not None, f"Call-log leaf is absent from the selected scalar schema: {name}"
    raw = result.get("raw_output", result["output"])
    validated = compat.adapt_response(
        compat.LEGACY_SEND_JSON,
        {"returncode": result["returncode"], "output": raw},
        request={"action": compat.GENERIC_GET, "name": name,
                 "type": TYPED[row["type"]][2]},
    )
    assert validated["returncode"] == 0, (
        f"Call-log generic JSON validation failed for {name}: "
        f"{validated.get('compat_reason', 'unsuccessful response')}"
    )


def _require_call_log_session(raft_env, case, expected):
    """Resolve a live session leaf, then verify it before the original getter.

    Discover the required leaf under CallLog unless call_log_parameters maps
    the API to a verified exact path (for vendors without subtree expansion).
    Empty exact reads fail: they cannot establish absence of a fixture or
    satisfy the positive getter contract. Subtree discovery remains advisory.
    """
    if case.category != "valid" or expected != 0:
        return dict(case.parameters)
    parameters = dict(case.parameters)
    session_counts = {}
    name = case.parameters.get("ParamName", case.parameters.get("param_name"))
    match = re.fullmatch(
        r"(Device\.Services\.VoiceService\.\d+\.CallLog\.\d+\.Session\.\d+\.).+",
        name or "",
    )
    assert match, "Positive call-log fixture requires an exact session parameter path"
    if CALL_LOG_SMOKE_PARAMETERS is not None:
        assert name in CALL_LOG_SMOKE_PARAMETERS, "Unselected CallLog smoke path"
        assert not OPTIONS.get("call_log_parameters"), (
            "Remove call_log_parameters overrides for smoke mode; smoke paths are exact")
        emit("COVERAGE",
             f"Implementation smoke: exact read of {name}; no discovery or index substitution. "
             "Unselected schema leaves are not covered; this is not native conformance.")
        return parameters
    root = name.split(".CallLog.", 1)[0] + ".CallLog."
    suffix = name[len(match.group(1)):]
    overrides = OPTIONS.get("call_log_parameters", {})
    assert isinstance(overrides, dict), "call_log_parameters must map API names to exact leaf paths"
    override = overrides.get(case.api)
    if override is not None:
        assert isinstance(override, str) and re.fullmatch(
            re.escape(root) + r"\d+\.Session\.\d+\." + re.escape(suffix), override
        ), "Call-log override must name the same service and leaf with exact instance indexes"
        name = override
    else:
        emit("PREREQUISITE", f"Discovering call-log fixture under {root}")
        pending, visited, observed = [root], set(), set()
        leaf_pattern = re.escape(root) + r"\d+\.Session\.\d+\." + re.escape(suffix)
        candidates = []
        while pending:
            query = pending.pop(0)
            if query in visited:
                continue
            assert len(visited) < 64, (
                "Call-log discovery exceeded 64 subtree queries; configure an exact path override")
            visited.add(query)
            emit("PREREQUISITE", f"Enumerating call-log subtree: {query}")
            discovery = run(
                COMPONENT, raft_env, compat.GENERIC_GET,
                parameters_json=json.dumps({"params": [{"name": query}]}),
                timeout_seconds=150,
            )
            _check(discovery, 0)
            document = compat._envelope(discovery["output"])
            assert document is not None, "Call-log discovery reply has no JSON envelope"
            assert document.get("action") == "getParametersResponse", "Unexpected discovery action"
            assert compat._reply_error(document, compat.GENERIC_GET) is None, "Call-log discovery failed"
            status = compat._result_status(document)
            assert status is None or status in compat.SUCCESS_STATUS, "Call-log discovery status failed"
            entries = document.get("params")
            assert isinstance(entries, list), "Call-log discovery reply has no params array"
            assert all(
                isinstance(entry, dict) and isinstance(entry.get("name"), str)
                and entry["name"].startswith(query)
                and ("value" in entry or entry["name"].endswith("."))
                for entry in entries
            ), "Call-log discovery contains malformed or unrelated entries"
            names = [entry["name"] for entry in entries]
            assert len(names) == len(set(names)), "Call-log discovery contains duplicate parameters"
            observed.update(names)
            candidates = sorted(n for n in observed if re.fullmatch(leaf_pattern, n))
            if candidates:
                break
            branches = set()
            for entry in entries:
                path = entry["name"]
                # A count advertises its table, never the indexes within it.
                count = re.fullmatch(
                    re.escape(root) + r"(\d+)\.SessionNumberOfEntries", path)
                if count:
                    value = entry.get("value")
                    assert type(value) is int and value >= 0, (
                        f"Invalid session count in call-log discovery: {path}")
                    session_counts[path] = value
                    branches.add(root + count.group(1) + ".Session.")
                # Follow only advertised ancestors of the required leaf.
                instance = re.match(
                    re.escape(root) + r"\d+\.Session\.\d+\.", path)
                if instance:
                    prefix = instance.group(0)
                    remainder = path[len(prefix):]
                    if remainder.endswith(".") and suffix.startswith(remainder):
                        branches.add(path)
                    elif not remainder:
                        branches.add(prefix)
                    elif suffix.startswith(remainder.split(".", 1)[0] + "."):
                        branches.add(prefix + remainder.split(".", 1)[0] + ".")
                    branches.add(prefix)
                elif re.fullmatch(
                    re.escape(root) + r"\d+\.(?:Session\.)?", path):
                    branches.add(path)
            pending.extend(sorted(branches - visited - set(pending)))
        if not candidates:
            emit("PREREQUISITE",
                 f"Enumeration found no {suffix}; probing the declared exact leaf {name}")
        else:
            name = name if name in candidates else candidates[0]
    key = "ParamName" if "ParamName" in parameters else "param_name"
    parameters[key] = name
    emit("PREREQUISITE", f"Checking exact call-log parameter: {name}")
    result = run(
        COMPONENT, raft_env, compat.GENERIC_GET,
        parameters_json=json.dumps({"params": [{"name": name}]}),
        timeout_seconds=150,
    )
    _check(result, 0)
    document = compat._envelope(result["output"])
    assert document is not None, "Call-log prerequisite reply has no JSON envelope"
    assert document.get("action") == "getParametersResponse", (
        "Call-log prerequisite reply has an unexpected action")
    reason = compat._reply_error(document, compat.GENERIC_GET)
    assert reason is None, f"Call-log prerequisite query failed: {reason}"
    status = compat._result_status(document)
    assert status is None or status in compat.SUCCESS_STATUS, (
        "Call-log prerequisite query returned an unsuccessful vendor status")
    entries = document.get("params")
    assert isinstance(entries, list), "Call-log prerequisite reply has no params array"
    assert all(
        isinstance(entry, dict)
        and isinstance(entry.get("name"), str)
        and entry["name"] == name
        and "value" in entry
        for entry in entries
    ), "Call-log prerequisite reply contains malformed or unexpected parameter entries"
    assert len(entries) <= 1, "Call-log prerequisite reply contains duplicate parameter entries"
    if not entries:
        reason = (
            f"Call-log exact-read validation failed: {name} returned params=[]. "
            f"Advertised session counts: {json.dumps(session_counts, sort_keys=True)}. "
            "Expected one matching parameter with a value; CLI success alone is insufficient. "
            "A session count does not identify session indexes. Verify actual indexes, "
            "call/session provisioning, and the vendor leaf getter. "
            "This response does not prove an absent fixture or unsupported getter; "
            "the original positive getter was not exercised."
        )
        emit("PREREQUISITE", reason, "error")
        raise AssertionError(reason)
    emit("PREREQUISITE", "Exact call-log parameter is observable; checking the original getter")
    return parameters


@pytest.mark.feature(name="call_log")
@pytest.mark.parametrize("case", tuple(_params("TelcoVoiceMgrHal_GetCallLogData")))
def test_11_telcovoice_get_call_log_data(raft_env, case):
    """Generic CallLog leaf/adapter coverage, not native DML-object conformance."""
    emit("COVERAGE", "GetCallLogData uses getParameters; native DML updates are not tested")
    expected = _expected(case)
    parameters = _require_call_log_session(raft_env, case, expected)
    result = run(
        COMPONENT, raft_env, "TelcoVoiceMgrHal_GetCallLogData",
        **_request_kwargs("TelcoVoiceMgrHal_GetCallLogData", parameters),
    )
    _check_call_log_reply(result, parameters, expected)


@pytest.mark.feature(name="call_log")
@pytest.mark.parametrize("case", tuple(_params("TelcoVoiceHal_GetCallLogStats")))
def test_12_telcovoice_get_call_log_stats(raft_env, case):
    """Generic CallLog statistics/adapter coverage, not native API conformance."""
    emit("COVERAGE", "GetCallLogStats uses getParameters; native API execution is not tested")
    expected = _expected(case)
    parameters = _require_call_log_session(raft_env, case, expected)
    result = run(
        COMPONENT, raft_env, "TelcoVoiceHal_GetCallLogStats",
        **_request_kwargs(
            "TelcoVoiceHal_GetCallLogStats", parameters, case.output_pointer,
        ),
    )
    _check_call_log_reply(result, parameters, expected)


@pytest.mark.feature(name="line_stats")
@pytest.mark.parametrize("case", tuple(_params("TelcoVoiceHal_GetLineStats")))
def test_13_telcovoice_get_line_stats(raft_env, case):
    """Check line-statistics rejection contracts and the NULL-output path."""
    expected = _expected(case)
    result = run(
        COMPONENT, raft_env, "TelcoVoiceHal_GetLineStats",
        **_request_kwargs(
            "TelcoVoiceHal_GetLineStats", case.parameters, case.output_pointer,
        ),
    )
    _check(result, expected)


@pytest.mark.feature(name="call_control")
@pytest.mark.parametrize("case", tuple(_params("TelcoVoiceMgrHal_AddCallCtrlOutMap")))
def test_14_telcovoice_add_call_ctrl_out_map(raft_env, case):
    """Check native valid calls and dispatcher-only rejection of NULL inputs."""
    expected = _expected(case)
    result = run(
        COMPONENT, raft_env, "TelcoVoiceMgrHal_AddCallCtrlOutMap",
        **_request_kwargs("TelcoVoiceMgrHal_AddCallCtrlOutMap", case.parameters),
    )
    _check_list_builder(result, case, expected)


@pytest.mark.feature(name="call_control")
@pytest.mark.parametrize("case", tuple(_params("TelcoVoiceMgrHal_AddCallCtrlNumberingPlan")))
def test_15_telcovoice_add_call_ctrl_numbering_plan(raft_env, case):
    """Check native valid calls and dispatcher-only rejection of NULL inputs."""
    expected = _expected(case)
    result = run(
        COMPONENT, raft_env, "TelcoVoiceMgrHal_AddCallCtrlNumberingPlan",
        **_request_kwargs("TelcoVoiceMgrHal_AddCallCtrlNumberingPlan", case.parameters),
    )
    _check_list_builder(result, case, expected)


@pytest.mark.feature(name="parameters")
@pytest.mark.parametrize("case", tuple(_params("TelcoVoiceMgrHal_DelParam")))
def test_16_telcovoice_del_param(raft_env, case):
    """Check invalid delete paths; real deletion requires a disposable object."""
    expected = _expected(case)
    result = run(
        COMPONENT, raft_env, "TelcoVoiceMgrHal_DelParam",
        **_request_kwargs("TelcoVoiceMgrHal_DelParam", case.parameters),
    )
    _check(result, expected)


@pytest.mark.feature(name="link")
@pytest.mark.parametrize("case", tuple(_params("TelcoVoiceMgrHal_SetLinkUp")))
def test_17_telcovoice_set_link_up(raft_env, case):
    """Exercise the native SDK call with a complete, verified state snapshot."""
    expected = _expected(case)
    # Resolve deployed capability before any mutation or fixture work.
    try:
        compat.build_command(REGISTRATION, case.api,
                             parameters_json=json.dumps({
                                 **case.parameters, "dns_server_address": None}))
    except compat.UnsupportedByDeployedVL as exc:
        pytest.skip(str(exc))
    with _restore_link_state(raft_env) as original:
        parameters = dict(case.parameters)
        if parameters.get("dns_server_address") == "CONFIGURED_DNS":
            parameters["dns_server_address"] = original["X_RDK_DnsServers"]
        _check(_invoke(raft_env, case.api, parameters), expected)


@contextmanager
def _restore_link_state(raft_env):
    """Snapshot before mutation; attempt every restore, enabling last.

    Contract: rdkcentral/telco-voice-manager, main at
    7192e3da17af1563459182395b1f54d3ee986e4c,
    source/TR-181/middle_layer_src/telcovoicemgr_dml_hal.c, SetLinkUp.
    The collection hook requires hardware/write approval and a DML build.
    """
    targets = (
        ("X_RDK_DnsServers", "string"),
        ("X_RDK_BoundIpAddr", "string"),
        ("X_RDK_IpAddressFamily", "string"),
        ("X_RDK_Enable", "string"),
    )
    original = {leaf: _read(raft_env, PREFIX + leaf, kind)
                for leaf, kind in targets}
    restores = []
    for leaf, kind in targets:
        api, key, _ = TYPED[kind]
        payload = {"HalName": PREFIX + leaf,
                   key: _restore_value(original[leaf], kind)}
        if not _json_safe(payload) or len(json.dumps(payload).encode("utf-8")) > 3000:
            pytest.skip(f"Cannot faithfully restore link snapshot: {leaf}")
        restores.append((leaf, kind, api, payload))
    try:
        yield original
    finally:
        errors = []
        for leaf, kind, api, payload in restores:
            try:
                _check(_invoke(raft_env, api, payload), 0)
            except (Exception, pytest.skip.Exception, pytest.fail.Exception) as exc:
                errors.append(f"{leaf}: restore failed: {exc}")
        for leaf, kind, _, _ in restores:
            try:
                assert _read(raft_env, PREFIX + leaf, kind) == original[leaf]
            except (Exception, pytest.skip.Exception, pytest.fail.Exception) as exc:
                errors.append(f"{leaf}: restoration readback failed: {exc}")
        if errors:
            from framework.raft.execution import _mark_unrecovered
            _mark_unrecovered("Link-state cleanup failed: " + "; ".join(errors))
        assert not errors, "Link-state cleanup failed: " + "; ".join(errors)


def _run_capabilities_case(raft_env, case, expected):
    """Validate the subtree, or schema leaves when recursive reads return empty."""
    import logging

    result = run(
        COMPONENT, raft_env, "TelcoVoiceMgrHal_GetCapabilities",
        **_request_kwargs("TelcoVoiceMgrHal_GetCapabilities", case.parameters),
    )
    document = compat._envelope(result.get("raw_output") or "")
    empty_subtree = (
        expected == 0
        and case.parameters.get("output", "VALID") == "VALID"
        and result.get("compat_reason", "").startswith("VL reply carries no ")
        and document is not None
        and document.get("params", document.get("Params")) == []
        and compat._reply_error(document, compat.GENERIC_GET) is None
        and compat._result_status(document) in (None, *compat.SUCCESS_STATUS)
    )
    if empty_subtree:
        index, valid, _ = compat._object_read_request(None, case.parameters)
        prefix = compat.CAPABILITIES_OBJECT.format(vs=index)
        leaves = [
            row for row in INVENTORY
            if (PREFIX + row["name"]).startswith(prefix)
            and PREFIX + row["name"] != prefix
        ] if SCHEMA is not None and valid else []
        assert leaves, (
            f"Capabilities subtree returned params=[] and no schema-declared scalar "
            f"getters exist under {prefix}; verify the DUT schema and vendor HAL "
            f"capability support. Original result: {result}"
        )
        logging.getLogger(__name__).warning(
            "Capabilities subtree returned no entries; checking %d schema-declared "
            "exact leaves under %s", len(leaves), prefix)
        for row in leaves:
            _read(raft_env, PREFIX + row["name"], row["type"])
        return
    _check(result, expected)


@pytest.mark.feature(name="capabilities")
@pytest.mark.parametrize("case", tuple(_params("TelcoVoiceMgrHal_GetCapabilities")))
def test_18_telcovoice_get_capabilities(raft_env, case):
    """Require capability data, using exact schema leaves if recursion is empty."""
    _run_capabilities_case(raft_env, case, _expected(case))


@pytest.mark.feature(name="voice_profile")
@pytest.mark.parametrize("case", tuple(_params("TelcoVoiceMgrHal_GetVoiceProfile")))
def test_19_telcovoice_get_voice_profile(raft_env, case):
    """Require the version-specific voice-profile output-structure adapter."""
    expected = _expected(case)
    result = run(
        COMPONENT, raft_env, "TelcoVoiceMgrHal_GetVoiceProfile",
        **_request_kwargs("TelcoVoiceMgrHal_GetVoiceProfile", case.parameters),
    )
    _check(result, expected)


@pytest.mark.feature(name="phy_interface")
@pytest.mark.parametrize("case", tuple(_params("TelcoVoiceMgrHal_GetPhyInterface")))
def test_20_telcovoice_get_phy_interface(raft_env, case):
    """A valid vsIndex reads the line's POTS.FXS.1 parameters (status 0); the
    NULL-output variant is not expressible on the json-hal VL and skips."""
    expected = _expected(case)
    result = run(
        COMPONENT, raft_env, "TelcoVoiceMgrHal_GetPhyInterface",
        **_request_kwargs("TelcoVoiceMgrHal_GetPhyInterface", case.parameters),
    )
    _check(result, expected)


@pytest.mark.feature(name="events")
@pytest.mark.parametrize("case", tuple(_params("TelcoVoiceMgrHal_EventSubscribe")))
def test_21_telcovoice_event_subscribe(raft_env, case):
    """Valid subscriptions are accepted (status 0); NULL callback/name and unknown
    notification types are rejected by the VL (status -1)."""
    expected = _expected(case)
    result = run(
        COMPONENT, raft_env, "TelcoVoiceMgrHal_EventSubscribe",
        **_request_kwargs("TelcoVoiceMgrHal_EventSubscribe", case.parameters),
    )
    _check(result, expected)


@pytest.mark.feature(name="firewall")
@pytest.mark.parametrize("case", tuple(_params("eventcb_FirewallRuleData")))
def test_22_telcovoice_firewall_rule_data(raft_env, case):
    """Check VL recorder transport/bounds, not manager firewall processing."""
    expected = _expected(case)
    result = run(
        COMPONENT, raft_env, "eventcb_FirewallRuleData",
        **_request_kwargs("eventcb_FirewallRuleData", case.parameters),
    )
    _check(result, expected)
    _check_firewall_recording(result, case.parameters)


def _check_firewall_recording(result, parameters):
    """Validate the recorder's snapshot without assuming a fresh event counter."""
    count = field(result["output"], "events")
    assert type(count) is int and count >= 1, result
    message, length = parameters["msg"], parameters["len"]
    expected = message[:length] if message is not None and length > 0 else ""
    assert _text(result["output"], "last_msg") == expected, result


@pytest.mark.feature(name="json_request")
@pytest.mark.parametrize("case", tuple(_params("TelcoVoiceMgrHal_SendJsonRequest")))
def test_23_telcovoice_send_json_request(raft_env, case):
    """Check JSON reads and reversible writes; subscriptions remain isolated."""
    expected = _expected(case)
    _run_json_case(raft_env, case, expected)


def _run_json_case(raft_env, case, expected):
    if case.parameters.get("action") == compat.GENERIC_SET:
        name = case.parameters["name"]
        assert name not in ACTION_PARAMETERS, "JSON writes cannot trigger action parameters"
        assert name in CONFIRMED_WRITABLE_PARAMETERS, "JSON target is not confirmed writable"
        assert name in {PREFIX + row["name"] for row in INVENTORY}, (
            "JSON target requires a getter for snapshot/restore")
        with _restore_parameter(raft_env, case, {"pName": name}):
            result = _invoke(raft_env, case.api, case.parameters)
            _check(result, expected)
            if expected == 0:
                written = compat._json_value(case.parameters["type"], case.parameters["value"])
                assert written is not None, "JSON write value must be a supported scalar"
                observed = _read(raft_env, name, case.dm_type)
                assert observed == compat._flat_value(written), (
                    f"{case.identity}: JSON write readback mismatch for {name}; "
                    "original value will be restored")
        return
    result = run(
        COMPONENT, raft_env, "TelcoVoiceMgrHal_SendJsonRequest",
        **_request_kwargs("TelcoVoiceMgrHal_SendJsonRequest", case.parameters),
    )
    _check(result, expected)
    if expected == 0 and case.parameters.get("action") == compat.GENERIC_GET:
        document = compat._envelope(result["output"])
        assert document is not None, "Generic JSON read requires a response object"
        reason = compat._generic_json_reply_error(document, case.parameters)
        assert reason is None, reason
        row = next((row for row in INVENTORY
                    if PREFIX + row["name"] == case.parameters["name"]), None)
        if row is not None:
            assert compat._type_code(document["params"][0]) == TYPED[row["type"]][2], (
                "Generic JSON read type differs from schema inventory")


# --------------------------------------------------------------------------
# DUT tooling CLI (formerly utils/*.py). Run from the repository root with the
# same environment as the L1 run, e.g.
#
#   RAFT_CONFIG=configs/rack.yml TELCOVOICE_VL_DUT_CLI=... TELCOVOICE_VL_DUT_SERVER=... \
#   TELCOVOICE_VL_SOCKET_PATH=... .venv/bin/python tests/L1/telcovoice/test_telcovoice_l1.py <command>
#
#   get <name>                       read one parameter (TelcoVoiceHal_GetSingleParameter)
#   set <name> <bool|int|uint|string> <value>   write one parameter (TelcoVoiceMgrHal_SetParam<Type>)
#   probe-getters [--batch N] [--names-file F] [--no-schema]
#       ask the DUT which getter names it returns -> logs/dut_param_support/<ts>/report.{md,json}
#   probe-setters [--api Bool|Int|ULong|String] [--names-file F] [--allow-dut-state-changes]
#       same-value setParameters write-back per typed setter name
#       -> logs/dut_setter_support/<ts>/report.{md,json}
#   reclassify-getters --report R | --dut-output F [--dry-run]
#   reclassify-setters --report R | --dut-output F [--dry-run]
#       move profile cases between valid/invalid from the probe verdicts
# --------------------------------------------------------------------------
_JSON_SPAN = re.compile(r"\{.*\}", re.DOTALL)
_SUCCESS_STATUS = {"success", "ok", "succeeded"}
_VERDICT_LINE = re.compile(r"^\s*(SUPPORTED|NOT_SUPPORTED|HAL_ERROR|NOT_READABLE|READABLE)\s+(\S+)")
_SETTER_NOTE = ("Setter inputs contain only the 205 names confirmed writable by supplied "
                "metadata, not HAL write approval.")


def _cli_log(message):
    from datetime import datetime
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {message}", flush=True)


def _cli_envelope(output):
    """Decode the json-hal JSON object embedded in the CLI text, else None."""
    match = _JSON_SPAN.search(output or "")
    if not match:
        return None
    try:
        document = json.loads(match.group(0))
    except ValueError:
        return None
    return document if isinstance(document, dict) else None


def _cli_context(config):
    from framework.raft.execution import RaftEnvironment
    config = config or "configs/rack.yml"
    return RaftEnvironment(config, COMPONENT)


def _cli_exchange(env, operation, payload, timeout):
    result = run(COMPONENT, env, operation, parameters_json=payload,
                 timeout_seconds=timeout)
    output, rc = result.get("output", ""), result.get("returncode")
    return output, rc, _cli_envelope(output)


@pytest.mark.parametrize("voice_service_index", [1, 3])
def test_getter_fixed_negatives_are_defined_in_python(monkeypatch, voice_service_index):
    from copy import deepcopy

    module = sys.modules[__name__]
    prefix = f"Device.Services.VoiceService.{voice_service_index}."
    profile = deepcopy(PROFILE)
    profile[GET]["valid"]["cases"] = []
    profile[GET]["invalid"]["cases"] = [{
        "Case_ID": 1,
        "parameters": {"name": prefix + "WriteOnly", "type": 3, "value": ""},
    }]
    monkeypatch.setattr(module, "PROFILE", profile)
    monkeypatch.setattr(module, "PREFIX", prefix)
    monkeypatch.setattr(module, "INVENTORY", (
        {"name": "Readable", "type": "string", "observed": ""},
    ))
    cases = [case for case in _build_cases() if case.api == GET]
    assert len(cases) == 6
    assert cases[0].parameters == {"name": prefix + "Readable"}
    assert cases[0].expected == 0
    assert cases[0].source == "dynamic"
    fixed = cases[1:5]
    assert [case.label for case in fixed] == [
        "NULL-struct", "NULL-name-member", "unknown-parameter", "nonexistent-instance",
    ]
    assert [case.parameters for case in fixed] == [
        {"name": prefix + "Alias"}, {}, {"name": prefix + "Unknown.Parameter"},
        {"name": prefix + "CallControl.NumberingPlan.999999.Alias"},
    ]
    assert [case.case_id for case in fixed] == [1, 2, 3, 4]
    assert all(case.category == "invalid" and case.expected == -1
               and case.source == "static" for case in fixed)
    assert fixed[0].output_pointer == "NULL_PARAM"
    assert [bool(case.reason) for case in fixed] == [False, True, False, False]
    assert cases[-1].parameters == {"name": prefix + "WriteOnly"}
    assert cases[-1].case_id == 5
    assert cases[-1].category == "invalid"
    assert cases[-1].expected == -1
    assert cases[-1].source == "dynamic"


def test_host_only_import_does_not_discover_schema(monkeypatch):
    import runpy

    def unexpected_schema(*args, **kwargs):
        raise AssertionError("Host-only import must not discover a DUT schema")

    monkeypatch.setenv("TELCOVOICE_L1_HOST_ONLY", "1")
    monkeypatch.setenv("RAFT_CONFIG", "/nonexistent/host-only-rack.yml")
    monkeypatch.setenv("TELCOVOICE_HAL_SCHEMA", "/nonexistent/host-only-schema.json")
    monkeypatch.setattr(compat, "load_schema", unexpected_schema)
    namespace = runpy.run_path(str(Path(__file__)))
    assert namespace["HOST_ONLY"] is True
    assert namespace["SCHEMA"] is None
    assert isinstance(namespace["CASES"], tuple)
    from inspect import signature
    dut_tests = [
        test for name, test in namespace.items()
        if name.startswith("test_") and "raft_env" in signature(test).parameters
    ]
    assert dut_tests
    assert all(test.__test__ is False for test in dut_tests)
    assert getattr(namespace["test_diagnostic_exchange_uses_shared_execution"],
                   "__test__", True) is not False


@pytest.mark.parametrize("config_args,environment,expected", [
    (["--config", "selected.yml"], None, "selected.yml"),
    (["--config=selected.yml"], "other.yml", "selected.yml"),
    ([], "environment.yml", "environment.yml"),
    ([], None, "configs/rack.yml"),
])
def test_cli_schema_and_execution_use_selected_config(
        monkeypatch, config_args, environment, expected):
    from types import SimpleNamespace
    from framework.raft import execution

    module = sys.modules[__name__]
    if environment is None:
        monkeypatch.delenv("RAFT_CONFIG", raising=False)
    else:
        monkeypatch.setenv("RAFT_CONFIG", environment)
    monkeypatch.delenv("TELCOVOICE_HAL_SCHEMA", raising=False)
    monkeypatch.delitem(OPTIONS, "hal_schema_path", raising=False)
    monkeypatch.setattr(module, "HOST_ONLY", False)
    selected = _parse_cli_config([*config_args, "get", "Alias"])
    assert selected == expected
    connections, commands, executions = [], [], []
    schema = {"definitions": {}}

    def read_remote(command, timeout):
        commands.append((command, timeout))
        document = ({"hal_schema_path": "/tmp/selected-schema.json"}
                    if len(commands) == 1 else schema)
        return {"returncode": 0, "output": json.dumps(document)}

    def environment_factory(config, component):
        connections.append((config, component))
        return SimpleNamespace(run_command_result=read_remote)

    monkeypatch.setattr(execution, "RaftEnvironment", environment_factory)
    assert _load_schema_for_config(selected) == schema
    assert connections == [(expected, COMPONENT)]
    assert commands == [
        ("cat " + shlex.quote(OPTIONS["conf_file"]), 120),
        ("cat /tmp/selected-schema.json", 120),
    ]
    monkeypatch.setattr(module, "CLI_CONFIG", selected)
    monkeypatch.setattr(module, "cli_param", lambda args: executions.append(args.config))
    main([*config_args, "get", "Alias"])
    assert executions == [expected]


def test_normal_import_still_requires_schema(monkeypatch):
    import runpy

    monkeypatch.delenv("TELCOVOICE_L1_HOST_ONLY", raising=False)
    monkeypatch.setattr(compat, "load_schema", lambda *args, **kwargs: None)
    with pytest.raises(ValueError, match="requires a HAL schema"):
        runpy.run_path(str(Path(__file__)))


@pytest.mark.parametrize("index", [1, 3])
def test_fixed_negative_fixtures_are_python_owned(monkeypatch, index):
    from copy import deepcopy

    raw = json.loads((ROOT / "configs/telcovoice_hal.json").read_text())
    assert all(not section["invalid"]["cases"]
               for section in raw.values() if isinstance(section, dict) and "invalid" in section)
    original = deepcopy(raw)
    module = sys.modules[__name__]
    monkeypatch.setattr(module, "HOST_ONLY", True)
    monkeypatch.setattr(module, "VS", index)
    monkeypatch.setattr(module, "load_profile", lambda *_: raw)
    loaded = _load_inputs()
    fixtures = _fixed_negative_fixtures()
    assert sum(map(len, fixtures.values())) == 33
    for api, records in fixtures.items():
        assert loaded[api]["invalid"]["cases"] == _resolve_inputs(records, index)
        assert [row["Case_ID"] for row in records] == list(
            range(4 if api == SET else 1, (4 if api == SET else 1) + len(records)))
    params = loaded["TelcoVoiceMgrHal_GetCapabilities"]["invalid"]["cases"][0]["parameters"]
    assert params == {"vsIndex": index, "output": None}
    assert raw == original
    loaded[SET]["invalid"]["cases"][0]["parameters"]["pType"] = -123
    assert _fixed_negative_fixtures()[SET][0]["parameters"]["pType"] == 999
    assert _load_inputs()[SET]["invalid"]["cases"][0]["parameters"]["pType"] == 999


def test_empty_profile_sections_are_constructed_in_python():
    from copy import deepcopy

    raw = json.loads((ROOT / "configs/telcovoice_hal.json").read_text())
    original = deepcopy(raw)
    assert all(section["valid"]["cases"] or section["invalid"]["cases"]
               for section in raw.values() if isinstance(section, dict) and "columns" in section)
    initialized = compat.initialize_profile_sections(raw)
    generated = set(initialized) - set(raw)
    assert generated == {
        SET, GET, *(entry[0] for entry in TYPED.values()),
        "TelcoVoiceMgrHal_GetCallLogData", "TelcoVoiceHal_GetCallLogStats",
        "TelcoVoiceHal_GetLineStats", "TelcoVoiceMgrHal_DelParam",
        "TelcoVoiceMgrHal_EventSubscribe",
    }
    for api in generated:
        assert initialized[api]["columns"]
        assert initialized[api]["valid"] == {"cases": []}
        assert initialized[api]["invalid"] == {"cases": []}
    assert initialized[SET]["columns"] == ["pName", "pType", "pValue"]
    assert initialized[GET]["columns"] == ["name", "type", "value"]
    assert compat.initialize_profile_sections(initialized) == initialized
    assert all(initialized[key] == value for key, value in raw.items())
    initialized[SET]["valid"]["cases"].append({"Case_ID": 1})
    assert initialized[GET]["valid"]["cases"] == []
    assert compat.initialize_profile_sections(raw)[SET]["valid"]["cases"] == []
    initialized["TelcoVoiceMgrHal_InitData"]["valid"]["cases"].clear()
    assert raw == original
    optional = {**raw, "schema_required": False}
    assert compat.apply_schema(optional, None) == compat.initialize_profile_sections(optional)


def test_fixed_negative_json_duplicates_are_rejected(monkeypatch):
    raw = compat.initialize_profile_sections(
        json.loads((ROOT / "configs/telcovoice_hal.json").read_text()))
    raw[SET]["invalid"]["cases"] = _fixed_negative_fixtures()[SET]
    monkeypatch.setattr(sys.modules[__name__], "load_profile", lambda *_: raw)
    with pytest.raises(ValueError, match="fixed negative fixtures belong in the Python"):
        _load_inputs()


@pytest.mark.parametrize("index", [1, 3])
@pytest.mark.parametrize("with_optional_inputs", [True, False])
def test_remaining_valid_inputs_are_schema_derived(monkeypatch, index, with_optional_inputs):
    from copy import deepcopy

    prefix = f"Device.Services.VoiceService.{index}."
    readable = {prefix + "SchemaString": (3, "schema-value")}
    if with_optional_inputs:
        readable.update({
            prefix + "CallLog.1.Session.1.Source.RTP.Counter": (2, 0),
            prefix + "CallLog.1.StartTime": (3, ""),
            prefix + "CallControl.Line.1.Stats.Counter": (2, 0),
            prefix + "CallControl.Line.1.Enable": (0, 1),
        })
    inventory = {"get": readable, "set": {prefix + "SchemaString": (3, "schema-value")},
                 "excluded": set()}
    monkeypatch.setattr(compat, "schema_inventory", lambda schema, index: inventory)
    schema = {"definitions": {
        "subscribeEventSupportedList": {"anyOf": [{
            "properties": {"name": {
                "pattern": r"^Device\.Services\.VoiceService\.\d+\.SchemaEvent$"}}
        }] if with_optional_inputs else []},
        "notificationType": {"enum": ["onChange", "interval", "onChange"]},
    }}
    original = deepcopy(PROFILE)
    for record in original[compat.LEGACY_SEND_JSON]["valid"]["cases"]:
        if record["parameters"]["action"] == "getParameters":
            record["parameters"]["name"] = "Device.Services.VoiceService.1.SchemaString"
    unchanged = deepcopy(original)
    expanded = compat.apply_schema(original, schema, index)
    assert original == unchanged
    assert expanded[SET]["valid"]["cases"] == []
    for api, key, fragment in (
        ("TelcoVoiceMgrHal_GetCallLogData", "ParamName", "CallLog."),
        ("TelcoVoiceHal_GetCallLogStats", "param_name", "CallLog."),
        ("TelcoVoiceHal_GetLineStats", "param_name", "CallControl.Line.1.Stats."),
    ):
        cases = expanded[api]["valid"]["cases"]
        assert len(cases) == int(with_optional_inputs)
        assert all(row["parameters"][key].startswith(prefix + fragment) for row in cases)
        assert expanded[api]["invalid"] == original[api]["invalid"]
    events = expanded["TelcoVoiceMgrHal_EventSubscribe"]["valid"]["cases"]
    assert len(events) == (2 if with_optional_inputs else 0)
    assert all(row["parameters"]["event_name"] == prefix + "SchemaEvent" for row in events)
    raw = {row["parameters"]["action"]: row["parameters"] for row in
           expanded["TelcoVoiceMgrHal_SendJsonRequest"]["valid"]["cases"]}
    assert raw["getParameters"]["name"] == prefix + "SchemaString"
    assert raw["getParameters"]["type"] == "string"
    assert raw["setParameters"]["name"] == prefix + "SchemaString"
    assert raw["setParameters"]["value"] == "schema-value"
    assert raw["getSchema"]["name"] is None
    assert raw["getActiveSubscriptions"]["name"] is None
    generic = expanded[SET]["invalid"]["cases"]
    assert len(generic) == 3
    assert [row["parameters"]["pType"] for row in generic] == [999, 3, 0]


@pytest.mark.parametrize("target", [None, "", " ", 7, "Missing",
                                   "Device.Services.VoiceService.9.SchemaString"])
def test_generic_json_smoke_target_rejects_invalid_configuration(monkeypatch, target):
    from copy import deepcopy
    profile = deepcopy(PROFILE)
    for record in profile[compat.LEGACY_SEND_JSON]["valid"]["cases"]:
        if record["parameters"]["action"] == "getParameters":
            record["parameters"]["name"] = target
    monkeypatch.setattr(compat, "schema_inventory", lambda schema, index: {
        "get": {"Device.Services.VoiceService.1.SchemaString": (3, "")},
        "set": {}, "excluded": set(),
    })
    with pytest.raises(ValueError, match="SendJsonRequest getParameters"):
        compat.apply_schema(profile, {"definitions": {}}, 1)


def test_schema_inventory_excludes_unsigned_long():
    def leaf(name, wire_type, value):
        return {"properties": {
            "name": {"const": PREFIX + name},
            "type": {"const": wire_type},
            "value": {"const": value},
        }}

    definitions = {}
    for operation in ("get", "set"):
        definitions[operation + "ParameterSupportedList"] = {"anyOf": [
            leaf("Counter32", "unsignedInt", 1),
            leaf("Counter64", "unsignedLong", 4294967296),
        ]}
        definitions[operation + "ParameterOptionalList"] = {"anyOf": []}
    with pytest.warns(UserWarning, match="cannot represent unsignedLong"):
        inventory = compat.schema_inventory({"definitions": definitions}, VS)
    assert inventory["excluded"] == {PREFIX + "Counter64"}
    for operation in ("get", "set"):
        assert inventory[operation] == {PREFIX + "Counter32": (2, 1)}


def test_positive_setter_inventory_excludes_rejected_names():
    source = Path(__file__).read_text()
    construction = source[
        source.index("INVENTORY = _inventory()"):
        source.index('if not {PREFIX + row["name"] for row in SETTER_INVENTORY}')
    ]
    valid = {"name": "Alias", "type": "string", "observed": "voice"}
    rejected = {"name": "ReadOnlyLeaf", "type": "string", "observed": "fixed"}

    def inventory(*, setters=False, category="valid"):
        if not setters:
            return (valid, rejected)
        return (rejected,) if category == "invalid" else (valid,)

    namespace = {
        "_inventory": inventory, "PREFIX": PREFIX, "SETTER_PREFIX": PREFIX,
    }
    exec(compile(construction, str(Path(__file__)), "exec"), namespace)

    assert namespace["SETTER_INVENTORY"] == (valid,)
    assert namespace["_rejected_rows"] == (rejected,)
    assert PREFIX + rejected["name"] in namespace["CONFIRMED_WRITABLE_PARAMETERS"]
    assert PREFIX + rejected["name"] in namespace["DUT_REJECTED_SETTERS"]


@pytest.mark.parametrize("fixtures,raft_marked,skipped", [
    ([], False, False),
    (["raft_env"], False, True),
    ([], True, True),
])
def test_hardware_approval_policy_only_applies_to_dut(
        monkeypatch, fixtures, raft_marked, skipped):
    from types import SimpleNamespace

    markers = {"component": pytest.mark.component("telcovoice")}
    if raft_marked:
        markers["raft"] = pytest.mark.raft
    added = []
    item = SimpleNamespace(
        fixturenames=fixtures, get_closest_marker=markers.get,
        add_marker=added.append,
    )
    component = SimpleNamespace(options={**OPTIONS, "hardware_approved": False})
    monkeypatch.setattr(compat, "get_settings", lambda: SimpleNamespace(
        components={"telcovoice": component}))
    config = SimpleNamespace(getoption=lambda option: False)

    compat.pytest_collection_modifyitems(config, [item])

    assert bool(added) is skipped
    if skipped:
        assert len(added) == 1
        assert added[0].name == "skip"
        assert "hardware_approved" in added[0].kwargs["reason"]


def test_diagnostic_exchange_uses_shared_execution(monkeypatch):
    env = object()
    payload = '{"params":[{"name":"Device.Services.VoiceService.1.Enable"}]}'
    calls = []
    reply = {"action": "getParametersResponse", "params": []}

    def invoke(*args, **kwargs):
        calls.append((args, kwargs))
        return {"output": json.dumps(reply), "returncode": 0}

    monkeypatch.setattr(sys.modules[__name__], "run", invoke)
    output, rc, document = _cli_exchange(env, "getParameters", payload, 60)
    assert (rc, document) == (0, reply)
    assert output == json.dumps(reply)
    assert calls == [((COMPONENT, env, "getParameters"),
                      {"parameters_json": payload, "timeout_seconds": 60})]


def test_diagnostic_exchange_does_not_retry_after_recovery_failure(monkeypatch):
    calls = []

    def invoke(*args, **kwargs):
        calls.append((args, kwargs))
        raise RuntimeError("exchange lost; backend recovery completed")

    monkeypatch.setattr(sys.modules[__name__], "run", invoke)
    with pytest.raises(RuntimeError, match="exchange lost"):
        _cli_exchange(object(), "setParameters", "{}", 60)
    assert len(calls) == 1


@pytest.mark.parametrize("operation", ["get", "set"])
def test_diagnostic_parameter_prepares_backend_and_keeps_recovery(monkeypatch, capsys, operation):
    from types import SimpleNamespace
    from framework.dut import dut_control
    env = object()
    calls = []
    monkeypatch.setattr(sys.modules[__name__], "_cli_context", lambda _: env)
    monkeypatch.setitem(OPTIONS, "writes_approved", True)
    monkeypatch.setattr(dut_control, "ensure_backend",
                        lambda actual: calls.append(("prepare", actual)))

    def invoke(*args, **kwargs):
        calls.append(("run", args, kwargs))
        return {"output": "status: 0\n", "returncode": 0}

    monkeypatch.setattr(sys.modules[__name__], "run", invoke)
    args = SimpleNamespace(config=None, command=operation,
                           name="Device.Services.VoiceService.1.Enable",
                           type="bool", value="true")
    assert cli_param(args) == 0
    assert calls[0] == ("prepare", env)
    assert calls[1][0] == "run"
    assert calls[1][1][:2] == (COMPONENT, env)
    assert calls[1][2].get("infra_recovery", True) is True
    assert capsys.readouterr().out == "status: 0\n"


def _cli_get_parameters(env, names, timeout):
    """getParameters for names -> (output, rc, {returned name: entry} or None)."""
    payload = json.dumps({"params": [{"name": n} for n in names]}, separators=(",", ":"))
    output, rc, doc = _cli_exchange(env, "getParameters", payload, timeout)
    result = (doc or {}).get("Result", (doc or {}).get("result"))
    status = result.get("Status", result.get("status")) if isinstance(result, dict) else None
    if (rc != 0 or doc is None or
            (status is not None and str(status).lower() not in _SUCCESS_STATUS) or
            str(doc.get("action", doc.get("Action", ""))).lower() != "getparametersresponse" or
            any(key in doc for key in ("error", "Error", "fault", "Fault")) or
            not isinstance(doc.get("params"), list)):
        return output, rc, None
    returned = {e["name"]: e for e in doc["params"]
                if isinstance(e, dict) and isinstance(e.get("name"), str)
                and "value" in e
                and not any(key in e for key in ("error", "Error", "fault", "Fault"))}
    return output, rc, returned


def _cli_set_parameter(env, name, label, value, timeout):
    payload = json.dumps({"params": [{"name": name, "value": value, "type": label}]},
                         separators=(",", ":"))
    return _cli_exchange(env, "setParameters", payload, timeout)


def _cli_json_value(kind, label, value):
    """Coerce the DUT-reported value to the JSON type the dispatcher validates."""
    if label == "boolean" or kind == "bool":
        return value if isinstance(value, bool) else str(value).strip().lower() in ("true", "1")
    if label in ("int", "unsignedInt", "unsignedLong") or kind in ("int", "uint"):
        return int(value) if isinstance(value, (bool, int)) else int(str(value).strip())
    return value if isinstance(value, str) else json.dumps(value)


def _cli_classify_write(output, rc, doc):
    """Return (support, detail) for one setParameters exchange."""
    text = (output or "").strip()
    if rc != 0:
        return "hal_error", f"exchange failed (rc={rc}): {text[:200]}"
    if re.search(r"\b(?:not[\s_-]*supported|unsupported)\b", text, re.IGNORECASE):
        return "not_supported", text[:300]
    if doc is not None:
        result = doc.get("Result", doc.get("result"))
        status = result.get("Status", result.get("status")) if isinstance(result, dict) else None
        for key in ("error", "Error", "fault", "Fault"):
            if key in doc:
                return "hal_error", f"VL reply carries {key}: {doc[key]!r}"[:300]
        if isinstance(status, str):
            if status.lower() in _SUCCESS_STATUS:
                return "supported", f"Result.Status={status}"
            return "hal_error", f"VL reported result status {status!r}"
        action = doc.get("action", doc.get("Action"))
        if isinstance(action, str) and action.lower() == "setparametersresponse" and rc == 0:
            return "supported", f"action={action}"
    if re.search(r"^status: 0\s*$", text, re.MULTILINE) and rc == 0:
        return "supported", "status: 0"
    if re.search(r"^status: -1\s*$", text, re.MULTILINE) or re.search(r"^error:", text, re.MULTILINE):
        error = re.search(r"^error: ?(.*)$", text, re.MULTILINE)
        return "hal_error", (error.group(1) if error else text)[:300]
    return "hal_error", f"no decodable setParameters reply (rc={rc}): {text[:200]}"


@pytest.mark.parametrize("output,rc,doc,expected", [
    ('{"Result":{"Status":"Success"}}', 0, {"Result": {"Status": "Success"}}, "supported"),
    ('{"error":"Not Supported"}', 0, {"error": "Not Supported"}, "not_supported"),
    ('{"error":"initialization failed"}', 0, {"error": "initialization failed"}, "hal_error"),
    ('{"Result":{"Status":"Failure"}}', 0, {"Result": {"Status": "Failure"}}, "hal_error"),
    ("unsupported", 1, None, "hal_error"),
    ("timeout", 1, None, "hal_error"),
])
def test_live_write_verdict_requires_conclusive_reply(output, rc, doc, expected):
    assert _cli_classify_write(output, rc, doc)[0] == expected


@pytest.mark.parametrize("rc,doc,expected", [
    (0, {"action": "getParametersResponse", "params": [{"name": "A", "value": False}]}, {"A"}),
    (1, {"action": "getParametersResponse", "params": [{"name": "A", "value": 1}]}, None),
    (0, {"action": "otherResponse", "params": []}, None),
    (0, {"action": "getParametersResponse", "Result": {"Status": "Failure"}, "params": []}, None),
    (0, {"action": "getParametersResponse", "params": [{"name": "A"}]}, set()),
    (0, {"action": "getParametersResponse", "params": [{"name": "A", "value": 1,
                                                       "error": "vendor failure"}]}, set()),
])
def test_live_getter_requires_successful_value(monkeypatch, rc, doc, expected):
    monkeypatch.setattr(sys.modules[__name__], "_cli_exchange",
                        lambda *args: (json.dumps(doc), rc, doc))
    _, _, returned = _cli_get_parameters(None, ["A"], 60)
    assert (None if returned is None else set(returned)) == expected


@pytest.mark.parametrize("probe_failure,cleanup_failure", [
    ("none", None),
    ("normalized", None),
    ("write", None),
    ("read", None),
    ("missing", None),
    ("none", "write"),
    ("none", "read"),
    ("none", "mismatch"),
    ("write", "mismatch"),
    ("rejected", None),
    ("rejected", "read"),
    ("rejected", "mismatch"),
    ("rejected", "missing"),
])
def test_setter_probe_always_restores_snapshot(
        monkeypatch, tmp_path, probe_failure, cleanup_failure):
    from types import SimpleNamespace
    from framework.raft import execution

    module = sys.modules[__name__]
    monkeypatch.setattr(execution, "_UNRECOVERED", [])
    monkeypatch.setitem(OPTIONS, "hardware_approved", True)
    monkeypatch.setitem(OPTIONS, "writes_approved", True)
    monkeypatch.setattr(module, "_cli_prepare", lambda *_: (
        SimpleNamespace(config="mock-rack.yml"), "mock-time", tmp_path))
    monkeypatch.setattr(module, "_cli_log", lambda *_: None)
    monkeypatch.setattr(module, "_inventory", lambda **kwargs: (
        ({"name": "Alias", "type": "string"},) if kwargs["category"] == "valid" else ()))
    name = SETTER_PREFIX + "Alias"
    state, writes, verified = ["original"], [], []

    def write(env, target, label, value, timeout):
        writes.append((target, label, value))
        if len(writes) == 1:
            state[0] = "normalized"
            if probe_failure == "write":
                raise RuntimeError("probe write failed")
            if probe_failure in ("none", "rejected"):
                state[0] = value
        else:
            if cleanup_failure == "write":
                raise RuntimeError("cleanup write failed")
            state[0] = "changed" if cleanup_failure == "mismatch" else value
        if probe_failure == "rejected":
            return "vendor rejected", 1, {"Result": {"Status": "Failure"}}
        return "status: 0", 0, None

    def read(env, names, timeout):
        if len(writes) == 1:
            if probe_failure == "read":
                raise RuntimeError("probe read failed")
            if probe_failure == "missing":
                return "", 1, None
        elif len(writes) == 2:
            verified.append(True)
            if cleanup_failure == "read":
                raise RuntimeError("cleanup read failed")
            if cleanup_failure == "missing":
                return "", 1, None
        return "", 0, {name: {"type": "string", "value": state[0]}}

    monkeypatch.setattr(module, "_cli_set_parameter", write)
    monkeypatch.setattr(module, "_cli_get_parameters", read)
    args = SimpleNamespace(
        allow_dut_state_changes=True, api=None, names_file=None, timeout=1)
    if cleanup_failure or probe_failure in ("write", "read", "missing"):
        with pytest.raises(RuntimeError):
            cli_probe_setters(args)
    else:
        assert cli_probe_setters(args) == 0
    assert writes == [(name, "string", "original")] * 2
    assert bool(verified) is (cleanup_failure != "write")
    assert bool(execution.unrecovered_reason()) is bool(cleanup_failure)
    if not cleanup_failure:
        assert state[0] == "original"
        if probe_failure not in ("write", "read", "missing"):
            assert (tmp_path / "report.json").exists()


def _cli_prepare(args, subdir):
    from datetime import datetime, timezone
    from framework.dut.dut_control import ensure_backend
    env = _cli_context(args.config)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
    out_dir = ROOT / "logs" / subdir / stamp
    out_dir.mkdir(parents=True, exist_ok=True)
    _cli_log(f"DUT config: {env.config}")
    _cli_log("Preparing DUT voice backend (telcovoice_vl) ...")
    _cli_log("  " + ensure_backend(env).strip().replace("\n", "\n  "))
    return env, stamp, out_dir


def _cli_names_file(path):
    for line in open(path):
        line = line.strip()
        if line and not line.startswith("#"):
            yield line.split()


def cli_param(args):
    """get/set one parameter through the legacy API (TelcoVoiceHal_GetSingleParameter /
    TelcoVoiceMgrHal_SetParam<Type>); exit status is the HAL status."""
    from framework.dut.dut_control import ensure_backend
    env = _cli_context(args.config)
    timeout = OPTIONS.get("request_timeout_seconds", 150)
    if args.command == "get":
        ensure_backend(env)
        result = run(COMPONENT, env, GET, parameters={"name": args.name},
                     timeout_seconds=timeout)
    else:
        if not OPTIONS.get("writes_approved", False):
            raise SystemExit("telcovoice writes_approved is false in the DUT profile")
        api, key, _ = TYPED[args.type]
        value = args.value
        if args.type == "bool":
            if value.strip().lower() not in ("true", "false", "0", "1"):
                raise SystemExit(f"bool value must be true/false/1/0, got {value!r}")
            value = 1 if value.strip().lower() in ("true", "1") else 0
        elif args.type in ("int", "uint"):
            value = int(value)
            if args.type == "uint" and value < 0:
                raise SystemExit("uint value must not be negative")
        ensure_backend(env)
        result = run(COMPONENT, env, api, parameters={"HalName": args.name, key: value},
                     timeout_seconds=timeout)
    sys.stdout.write(result["output"])
    if result.get("raw_output"):
        sys.stdout.write("--- raw VL reply ---\n" + result["raw_output"].rstrip() + "\n")
    return int(result["returncode"])


def cli_probe_getters(args):
    """Probe getter candidates, including supported and optional schema leaves.
    Returned values prove support; explicit unsupported replies prove rejection.
    Missing names and other failures are unresolved, retried individually."""
    import shlex
    import time
    env, stamp, out_dir = _cli_prepare(args, "dut_param_support")
    schema_names = None
    if not args.no_schema:
        _cli_log("Asking DUT: getSchema")
        output, rc, doc = _cli_exchange(env, "getSchema", None, args.timeout)
        schema_text = f"=== getSchema (rc={rc}) ===\n{output}\n"
        info = (doc or {}).get("SchemaInfo") or (doc or {}).get("schemaInfo") or {}
        path = info.get("FilePath") or info.get("filePath") or info.get("path") if isinstance(info, dict) else None
        if path:
            _cli_log(f"Reading schema file on DUT: {path}")
            result = env.run_command_result(f"cat {shlex.quote(str(path))}", timeout=args.timeout)
            content, rc2 = result.get("output", ""), result.get("returncode")
            schema_text += f"\n=== {path} (rc={rc2}) ===\n{content}\n"
            if rc2 == 0:
                found = set(re.findall(r"Device\.Services\.VoiceService\.[A-Za-z0-9_.{}\-$]+", content))
                schema_names = sorted(found) or None
        (out_dir / "schema.txt").write_text(schema_text)

    names = sorted({
        case["parameters"]["name"]
        for category in ("valid", "invalid")
        for case in PROFILE[GET][category]["cases"]
        if isinstance(case["parameters"].get("name"), str)
        and case["parameters"]["name"].startswith(PREFIX)
        and type(case["parameters"].get("type")) is int
    })
    if args.names_file:
        for parts in _cli_names_file(args.names_file):
            if parts[0] not in names:
                names.append(parts[0])
    _cli_log(f"Probing {len(names)} parameter names on the DUT in batches of {args.batch}")

    def classify(chunk, returned):
        return {name: ({"support": "supported", "type": returned[name].get("type"),
                        "value": returned[name].get("value")} if name in returned else
                       {"support": "hal_error",
                        "detail": "omission alone does not prove unsupported"})
                for name in chunk}

    verdicts, raw, started = {}, [], time.time()
    for i in range(0, len(names), args.batch):
        chunk = names[i:i + args.batch]
        output, rc, returned = _cli_get_parameters(env, chunk, args.timeout)
        raw.append({"names": chunk, "rc": rc, "output": output})
        if returned is not None and all(name in returned for name in chunk):
            verdicts.update(classify(chunk, returned))
            _cli_log(f"  [{i + len(chunk)}/{len(names)}] ok")
            continue
        _cli_log(f"  [{i + len(chunk)}/{len(names)}] batch error (rc={rc}) -> re-asking each name")
        for name in chunk:
            output, rc, returned = _cli_get_parameters(env, [name], args.timeout)
            raw.append({"names": [name], "rc": rc, "output": output})
            if returned is not None:
                verdicts.update(classify([name], returned))
            else:
                explicit = rc == 0 and re.search(
                    r"\b(?:not[\s_-]*supported|unsupported)\b", output, re.IGNORECASE)
                verdicts[name] = {"support": "not_supported" if explicit else "hal_error",
                                  "detail": f"no decodable getParametersResponse (rc={rc}): "
                                            f"{output.strip()[:200]}"}
    _cli_log(f"Probe finished in {time.time() - started:.0f}s")

    groups = {"supported": [], "not_supported": [], "hal_error": []}
    for name in names:
        groups[verdicts[name]["support"]].append(name)
    md = [f"# TelcoVoice DUT parameter support (live probe {stamp} UTC)", "",
          f"DUT config: `{env.config}`  ", f"Voice service index: {VS}  ",
          f"Names probed: {len(names)}", "", "| Verdict | Count |", "|---|---|",
          f"| Supported (DUT returned a value) | {len(groups['supported'])} |",
          f"| Not supported (explicit DUT rejection) | {len(groups['not_supported'])} |",
          f"| Unresolved (missing value, transport or HAL error) | {len(groups['hal_error'])} |", ""]
    if schema_names is not None:
        md += [f"DUT schema file declares {len(schema_names)} VoiceService paths (see schema.txt).", ""]
    for key, title in (("not_supported", "Not supported by DUT"), ("hal_error", "HAL/vendor error"),
                       ("supported", "Supported by DUT")):
        md += [f"## {title} ({len(groups[key])})", ""]
        by_obj = {}
        for n in groups[key]:
            by_obj.setdefault(n[len(PREFIX):].split(".")[0], []).append(n)
        for obj, items in sorted(by_obj.items(), key=lambda kv: -len(kv[1])):
            md.append(f"### {obj} ({len(items)})")
            for n in items:
                v = verdicts[n]
                extra = (f"  = `{v.get('value')}` ({v.get('type')})" if key == "supported"
                         else f"  - {v.get('detail')}" if key == "hal_error" else "")
                md.append(f"- {n}{extra}")
            md.append("")
    (out_dir / "report.md").write_text("\n".join(md))
    json.dump({"timestamp": stamp, "config": str(env.config), "voice_service_index": VS,
               "verdicts": verdicts, "raw_exchanges": raw, "schema_names": schema_names},
              open(out_dir / "report.json", "w"), indent=1)
    print("\n" + "\n".join(md[:12]) + f"\n\nFull report: {out_dir / 'report.md'}")
    print("DUT support report is diagnostic; schema supported/optional entries remain valid.")
    return 0


def cli_probe_setters(args):
    """Live probe: which typed setter names does the DUT accept?  Per name: read
    (absent -> NOT_READABLE, never written), write the SAME value back with the
    DUT-reported type (Result.Status Success -> SUPPORTED, rejection ->
    NOT_SUPPORTED, undecodable -> HAL_ERROR), read back (original rewritten if
    the DUT normalised it).  Writes need --allow-dut-state-changes."""
    import time
    if args.allow_dut_state_changes and not (
            OPTIONS.get("hardware_approved", False) and OPTIONS.get("writes_approved", False)):
        raise SystemExit("Setter probes require hardware_approved and writes_approved")
    env, stamp, out_dir = _cli_prepare(args, "dut_setter_support")
    names = {}
    for group in ("valid", "invalid"):
        for row in _inventory(setters=True, category=group):
            api = TYPED[row["type"]][0]
            if args.api and api != SET + args.api:
                continue
            names.setdefault(SETTER_PREFIX + row["name"],
                             {"kind": row["type"], "api": api, "profile_group": group})
    if args.names_file:
        for parts in _cli_names_file(args.names_file):
            name = parts[0] if parts[0].startswith("Device.") else PREFIX + parts[0]
            kind = parts[1] if len(parts) > 1 and parts[1] in TYPED else "string"
            names.setdefault(name, {"kind": kind, "api": TYPED[kind][0], "profile_group": "extra"})
    mode = "write-back" if args.allow_dut_state_changes else "read-only"
    _cli_log(f"Probing {len(names)} setter names on the DUT ({mode})")
    if not args.allow_dut_state_changes:
        _cli_log("  --allow-dut-state-changes not given: no setParameters will be sent")

    verdicts, raw, started = {}, [], time.time()
    for index, (name, info) in enumerate(names.items(), 1):
        kind = info["kind"]
        verdict = dict(support=None, **info)
        output, rc, returned = _cli_get_parameters(env, [name], args.timeout)
        raw.append({"step": "read", "name": name, "rc": rc, "output": output})
        entry = (returned or {}).get(name)
        if entry is None:
            verdict.update(support="not_readable",
                           detail=f"name absent from DUT getParametersResponse (rc={rc}); "
                                  "cannot be snapshotted, write not attempted")
            verdicts[name] = verdict
            _cli_log(f"  [{index}/{len(names)}] {name}: NOT_READABLE")
            continue
        label = entry.get("type") or compat.TYPE_LABELS[TYPED[kind][2]]
        current = entry.get("value")
        verdict.update(type=label, value=current)
        if not args.allow_dut_state_changes:
            verdict.update(support="readable", detail="read-only run; write not attempted")
            verdicts[name] = verdict
            _cli_log(f"  [{index}/{len(names)}] {name}: readable = {current!r} ({label})")
            continue
        try:
            value = _cli_json_value(kind, label, current)
        except (TypeError, ValueError) as exc:
            verdict.update(support="hal_error",
                           detail=f"DUT value {current!r} cannot be re-encoded as {label}: {exc}")
            verdicts[name] = verdict
            _cli_log(f"  [{index}/{len(names)}] {name}: HAL_ERROR (value encoding)")
            continue
        if name in ACTION_PARAMETERS:
            verdict.update(support="readable", detail="Action parameter requires an isolated trigger/cleanup fixture")
            verdicts[name] = verdict
            _cli_log(f"  [{index}/{len(names)}] {name}: skipped action parameter")
            continue
        try:
            output, rc, doc = _cli_set_parameter(env, name, label, value, args.timeout)
            raw.append({"step": "write", "name": name, "value": value, "type": label, "rc": rc, "output": output})
            support, detail = _cli_classify_write(output, rc, doc)
            verdict.update(support=support, detail=detail)
            output, rc, returned = _cli_get_parameters(env, [name], args.timeout)
            raw.append({"step": "readback", "name": name, "rc": rc, "output": output})
            after = (returned or {}).get(name)
            if rc != 0 or after is None:
                verdict["readback"] = "name missing or readback failed after the write"
                raise RuntimeError(f"Cannot verify state after setter probe: {name}; stop probing")
            verdict["readback"] = ("unchanged" if str(after.get("value")) == str(current)
                                   else f"value changed {current!r} -> {after.get('value')!r}; original rewritten")
        finally:
            try:
                output, rc, doc = _cli_set_parameter(env, name, label, value, args.timeout)
                raw.append({"step": "restore", "name": name, "rc": rc, "output": output})
                # A rejected same-value setter may reject restoration too.
                # Only independent readback can prove the snapshot is intact.
                output, restore_rc, restored = _cli_get_parameters(env, [name], args.timeout)
                raw.append({"step": "restore-readback", "name": name,
                            "rc": restore_rc, "output": output})
                if (restore_rc != 0 or name not in (restored or {}) or
                        str(restored[name].get("value")) != str(current)):
                    raise RuntimeError(f"Setter probe restoration failed: {name}; stop probing")
            except BaseException:
                from framework.raft.execution import _mark_unrecovered
                _mark_unrecovered(f"Setter probe cleanup could not restore {name}")
                raise
        verdicts[name] = verdict
        _cli_log(f"  [{index}/{len(names)}] {name}: {support.upper()} ({detail[:60]})")
    _cli_log(f"Probe finished in {time.time() - started:.0f}s")

    groups = {"supported": [], "not_supported": [], "hal_error": [], "not_readable": [], "readable": []}
    for name, verdict in verdicts.items():
        groups[verdict["support"]].append(name)
    md = [f"# TelcoVoice DUT setter support (live probe {stamp} UTC, {mode})", "",
          f"DUT config: `{env.config}`  ", f"Names probed: {len(names)}", "",
          "| Verdict | Count |", "|---|---|",
          f"| Supported (same-value setParameters accepted) | {len(groups['supported'])} |",
          f"| Not supported (explicit unsupported reply) | {len(groups['not_supported'])} |",
          f"| HAL error (undecodable reply / value not re-encodable) | {len(groups['hal_error'])} |",
          f"| Not readable (getter dropped the name; write not attempted) | {len(groups['not_readable'])} |",
          f"| Readable only (read-only run) | {len(groups['readable'])} |", ""]
    for key, title in (("not_supported", "Not supported by DUT (write rejected)"),
                       ("hal_error", "HAL/vendor error"),
                       ("not_readable", "Not readable (no snapshot possible)"),
                       ("readable", "Readable (write not attempted)"),
                       ("supported", "Supported by DUT (write accepted)")):
        if not groups[key]:
            continue
        md += [f"## {title} ({len(groups[key])})", ""]
        by_api = {}
        for n in groups[key]:
            by_api.setdefault(verdicts[n]["api"], []).append(n)
        for api, items in sorted(by_api.items()):
            md.append(f"### {api} ({len(items)})")
            for n in items:
                v = verdicts[n]
                extra = f"  = `{v.get('value')}` ({v.get('type')})" if "value" in v else ""
                if key in ("not_supported", "hal_error", "not_readable"):
                    extra += f"  - {v.get('detail')}"
                if v.get("readback") and v["readback"] != "unchanged":
                    extra += f"  [readback: {v['readback']}]"
                md.append(f"- {n}{extra}")
            md.append("")
    (out_dir / "report.md").write_text("\n".join(md))
    json.dump({"timestamp": stamp, "config": str(env.config), "mode": mode,
               "voice_service_index": VS,
               "verdicts": verdicts, "raw_exchanges": raw},
              open(out_dir / "report.json", "w"), indent=1)
    print("\n" + "\n".join(md[:13]) + f"\n\nFull report: {out_dir / 'report.md'}")
    if args.allow_dut_state_changes:
        print("DUT support report is diagnostic; schema supported/optional entries remain valid.")
    return 0


def _cli_short(name):
    return name[len("Device.Services.VoiceService.1."):] if name.startswith("Device.") else name


def _cli_load_verdicts(args):
    """{short name: supported?} from a probe report.json and/or 'VERDICT name' lines."""
    support, stamp = {}, ""
    if args.report:
        data = json.loads(Path(args.report).read_text())
        stamp = data.get("timestamp", "")
        for name, verdict in data["verdicts"].items():
            if verdict.get("support") in ("supported", "not_supported"):
                support[_cli_short(name)] = verdict["support"] == "supported"
    if args.dut_output:
        for line in Path(args.dut_output).read_text(errors="replace").splitlines():
            m = _VERDICT_LINE.match(line)
            if m and m.group(1) in ("SUPPORTED", "NOT_SUPPORTED"):
                support[_cli_short(m.group(2))] = m.group(1) == "SUPPORTED"
    print(f"verdicts loaded : {len(support)} (supported={sum(support.values())}, "
          f"not_supported={len(support) - sum(support.values())})")
    return support, stamp


def _cli_dump_case(case):
    return "      " + json.dumps(case, separators=(",", ":"))


def _cli_renumber(cases):
    return [{"Case_ID": i, "parameters": dict(c["parameters"])} for i, c in enumerate(cases, 1)]


def _cli_write_profile(args, new_text):
    json.loads(new_text)  # must still be valid JSON
    if args.dry_run:
        print("dry run: profile not written")
        return 0
    Path(args.json).write_text(new_text)
    print(f"wrote {args.json}")
    return 0


def cli_reclassify_getters(args):
    """Move TelcoVoiceHal_GetSingleParameter cases: SUPPORTED -> valid,
    NOT_SUPPORTED -> invalid (after the hand-written invalid cases); Case_IDs are
    renumbered from 1 per group.  Only the GET section text is rewritten."""
    support, _ = _cli_load_verdicts(args)
    text = Path(args.json).read_text()
    section = json.loads(text)[GET]
    invalid_cases = section["invalid"]["cases"]
    static_invalid = [c for c in invalid_cases if c["parameters"].get("type") is None]
    moved_back = [c for c in invalid_cases if c["parameters"].get("type") is not None]
    new_valid, new_invalid, unknown = [], [], []
    for case in section["valid"]["cases"] + moved_back:
        name = _cli_short(case["parameters"]["name"])
        if name not in support:
            unknown.append(name)
            new_valid.append(case)
        elif support[name]:
            new_valid.append(case)
        else:
            new_invalid.append(case)
    new_valid = _cli_renumber(new_valid)
    new_invalid = _cli_renumber(static_invalid + new_invalid)
    print(f"valid (supported): {len(new_valid)}")
    print(f"invalid          : {len(new_invalid)} ({len(static_invalid)} static + "
          f"{len(new_invalid) - len(static_invalid)} unsupported)")
    if unknown:
        print(f"no verdict (kept valid): {len(unknown)}", file=sys.stderr)
    rendered = "\n".join([
        '  "%s": {' % GET, '    "columns":["name","type","value"],', '    "valid":{"cases":[',
        ",\n".join(_cli_dump_case(c) for c in new_valid), '    ]},', '    "invalid":{"cases":[',
        ",\n".join(_cli_dump_case(c) for c in new_invalid), '    ]}', '  },'])
    start = text.index('  "%s": {' % GET)
    end = text.index('  "TelcoVoiceMgrHal_InitData"', start)
    return _cli_write_profile(args, text[:start] + rendered + "\n" + text[end:])


def cli_reclassify_setters(args):
    """Move typed setter cases (SetParamBool/Int/ULong/String): SUPPORTED ->
    valid, NOT_SUPPORTED -> invalid; other verdicts keep their group.  Case_IDs
    are renumbered from 1 per group; the generic SetParam section is untouched."""
    support, stamp = _cli_load_verdicts(args)
    text = Path(args.json).read_text()
    profile = json.loads(text)
    new_text, totals = text, {"valid": 0, "invalid": 0}
    for kind, (api, key, _) in TYPED.items():
        section = profile[api]
        new_valid, new_invalid, unknown = [], [], []
        for case in section["valid"]["cases"] + section["invalid"]["cases"]:
            name = _cli_short(case["parameters"]["HalName"])
            if name not in support:
                unknown.append(name)
                (new_valid if case in section["valid"]["cases"] else new_invalid).append(case)
            elif support[name]:
                new_valid.append(case)
            else:
                new_invalid.append(case)
        new_valid, new_invalid = _cli_renumber(new_valid), _cli_renumber(new_invalid)
        totals["valid"] += len(new_valid)
        totals["invalid"] += len(new_invalid)
        print(f"{api}: valid {len(section['valid']['cases'])} -> {len(new_valid)}, "
              f"invalid {len(section['invalid']['cases'])} -> {len(new_invalid)}"
              + (f", no verdict {len(unknown)}" if unknown else ""))
        lines = ['  "%s": {' % api, '    "columns":["HalName","%s"],' % key, '    "valid":{"cases":[',
                 ",\n".join(_cli_dump_case(c) for c in new_valid)]
        if new_invalid:
            lines += ['    ]},"invalid":{"cases":[', ",\n".join(_cli_dump_case(c) for c in new_invalid), '    ]}']
        else:
            lines.append('    ]},"invalid":{"cases":[]}')
        lines.append('  },')
        start = new_text.index('  "%s": {' % api)
        end = new_text.index('\n  "', start + 1) + 1
        new_text = new_text[:start] + "\n".join(lines) + "\n" + new_text[end:]
    if _SETTER_NOTE in new_text:
        when = f"{stamp[:4]}-{stamp[4:6]}-{stamp[6:8]}" if len(stamp) >= 8 else "live probe"
        new_text = new_text.replace(_SETTER_NOTE, _SETTER_NOTE + (
            " Typed setter valid cases are the names the DUT accepted on a same-value "
            f"setParameters write (live probe, {when}); typed setter invalid cases are the "
            "names the DUT rejected (expected -1, no state change)."))
    print(f"typed setters: {totals['valid']} valid, {totals['invalid']} invalid")
    return _cli_write_profile(args, new_text)


# =============================================================================
# Offline tests (no DUT needed) for configs/telcovoice_settings.py.
# These never request raft_env, so they skip DUT preparation and are
# deselected by --api/--case-id filters (no hal_case marker).
# =============================================================================


def _offline_component(registered):
    """Keep host checks independent of live discovery and other test cases."""
    from copy import deepcopy
    from dataclasses import replace

    options = deepcopy(registered.options)
    options.pop("deployed_apis", None)
    return replace(registered, options=options)


@pytest.fixture
def component():
    try:
        get_settings()
    except RuntimeError:
        configure(create_settings())
    return _offline_component(get_settings().components["telcovoice"])


def test_offline_component_does_not_inherit_or_mutate_live_state(component):
    from dataclasses import replace

    live = replace(component, options={
        **component.options, "deployed_apis": frozenset({"getParameters"}),
        "nested_fixture": {"values": [1]},
    })
    isolated = _offline_component(live)
    assert isolated is not live
    assert "deployed_apis" not in isolated.options
    isolated.options["deployed_apis"] = frozenset({"addCallCtrlOutMap"})
    isolated.options["nested_fixture"]["values"].append(2)
    assert live.options["deployed_apis"] == frozenset({"getParameters"})
    assert live.options["nested_fixture"]["values"] == [1]
    assert "deployed_apis" not in _offline_component(live).options


def _args(command):
    return shlex.split(command)


@pytest.mark.parametrize("null_key", [None, "dns_server_address", "ipAddrFamily", "wanIpAddress"])
def test_link_up_native_transport_preserves_null(component, monkeypatch, null_key):
    monkeypatch.setitem(component.options, "deployed_apis", {"setLinkUp"})
    payload = {"uVsIndex": 1, "dns_server_address": "2001:db8::53",
               "ipAddrFamily": "IPv6", "wanIpAddress": "2001:db8::1"}
    if null_key:
        payload[null_key] = None
    command = compat.build_command(component, "TelcoVoiceMgrHal_SetLinkUp",
                                   parameters_json=json.dumps(payload))
    args = _args(command)
    assert "--api=setLinkUp" in args
    assert json.loads(next(a[7:] for a in args if a.startswith("--json="))) == payload


def test_link_up_requires_deployed_capability(component, monkeypatch):
    monkeypatch.setitem(component.options, "deployed_apis", {"setParameters"})
    with pytest.raises(compat.UnsupportedByDeployedVL, match="does not list setLinkUp"):
        compat.build_command(component, "TelcoVoiceMgrHal_SetLinkUp", parameters={
            "uVsIndex": 1, "dns_server_address": None,
            "ipAddrFamily": "IPv6", "wanIpAddress": "2001:db8::1"})


@pytest.mark.parametrize("cleanup_failure", [False, True, "skip", "readback"])
def test_link_up_restores_every_parameter_after_failure(monkeypatch, cleanup_failure):
    from framework.raft import execution
    monkeypatch.setattr(execution, "_UNRECOVERED", [])
    module = sys.modules[__name__]
    values = {"X_RDK_DnsServers": "2001:db8::53", "X_RDK_BoundIpAddr": "2001:db8::1",
              "X_RDK_IpAddressFamily": "IPv6", "X_RDK_Enable": "1"}
    writes, reads = [], []

    def read(env, name, kind):
        assert kind == "string"
        reads.append(name)
        if cleanup_failure == "readback" and len(reads) > 4:
            return "changed"
        return values[name.removeprefix(PREFIX)]

    def invoke(env, api, payload):
        writes.append((api, payload))
        if cleanup_failure in (True, "skip") and len(writes) == 1:
            if cleanup_failure == "skip":
                pytest.skip("injected cleanup skip")
            raise RuntimeError("injected cleanup failure")
        return {"returncode": 0, "output": "status: 0\n"}

    monkeypatch.setattr(module, "_read", read)
    monkeypatch.setattr(module, "_invoke", invoke)
    error = AssertionError if cleanup_failure else RuntimeError
    match = "Link-state cleanup failed" if cleanup_failure else "body failure"
    with pytest.raises(error, match=match):
        with _restore_link_state(None) as original:
            assert original == values
            raise RuntimeError("body failure")
    assert [p["HalName"] for _, p in writes] == [PREFIX + leaf for leaf in values]
    assert writes[-1] == (SET + "String", {"HalName": PREFIX + "X_RDK_Enable", "sValue": "1"})
    assert len(reads) == 8
    assert bool(execution.unrecovered_reason()) is bool(cleanup_failure)


@pytest.mark.parametrize("rejected", [False, True])
@pytest.mark.parametrize("failure_mode", ["none", "write", "read", "mismatch", "skip", "fail"])
def test_parameter_cleanup_marks_unrecovered(monkeypatch, rejected, failure_mode):
    from types import SimpleNamespace
    from framework.raft import execution

    monkeypatch.setattr(execution, "_UNRECOVERED", [])
    module = sys.modules[__name__]
    name = PREFIX + "Alias"
    case = SimpleNamespace(
        kind="rejected-write" if rejected else "write",
        dm_type="string", identity="cleanup-regression",
    )
    monkeypatch.setattr(module, "INVENTORY", ({"name": "Alias"},))
    monkeypatch.setattr(module, "_approved", lambda: {name})
    monkeypatch.setattr(module, "_check", lambda *_: None)
    reads = []

    def read(*args):
        reads.append(args)
        if len(reads) > 1:
            if failure_mode == "read":
                raise RuntimeError("read failed")
            if failure_mode == "mismatch":
                return "changed"
            if rejected and failure_mode == "skip":
                pytest.skip("read unavailable")
            if rejected and failure_mode == "fail":
                pytest.fail("read failed")
        return "original"

    def invoke(*args):
        if failure_mode == "write":
            raise RuntimeError("restore failed")
        if failure_mode == "skip":
            pytest.skip("restore unavailable")
        if failure_mode == "fail":
            pytest.fail("restore failed")
        return {}

    monkeypatch.setattr(module, "_read", read)
    monkeypatch.setattr(module, "_invoke", invoke)
    failed = failure_mode != "none" and not (rejected and failure_mode == "write")
    if failed:
        error = (pytest.skip.Exception if failure_mode == "skip" else
                 pytest.fail.Exception if failure_mode == "fail" else
                 AssertionError if failure_mode == "mismatch" else RuntimeError)
        with pytest.raises(error):
            with _restore_parameter(None, case, {"HalName": name}):
                pass
    else:
        with _restore_parameter(None, case, {"HalName": name}):
            pass
    assert bool(execution.unrecovered_reason()) is failed
    if failed:
        assert name in execution.unrecovered_reason()


@pytest.mark.parametrize("cleanup_failure", [None, "write", "readback"])
def test_rejected_write_recovers_unexpected_mutation(monkeypatch, cleanup_failure):
    from types import SimpleNamespace
    from framework.raft import execution

    module = sys.modules[__name__]
    monkeypatch.setattr(execution, "_UNRECOVERED", [])
    monkeypatch.setattr(module, "INVENTORY", ({"name": "Alias"},))
    case = SimpleNamespace(kind="rejected-write", dm_type="string", identity="rejected")
    name = PREFIX + "Alias"
    state, writes = ["live snapshot"], []

    def restore(env, api, payload):
        writes.append((api, payload))
        if cleanup_failure == "write":
            raise RuntimeError("restore failed")
        if cleanup_failure != "readback":
            state[0] = payload["sValue"]
        return {"returncode": 0, "output": "status: 0\n"}

    monkeypatch.setattr(module, "_read", lambda *_: state[0])
    monkeypatch.setattr(module, "_invoke", restore)
    error = RuntimeError if cleanup_failure == "write" else AssertionError
    with pytest.raises(error):
        with _restore_parameter(None, case, {"HalName": name}):
            state[0] = "unexpected fixture value"
            raise AssertionError("rejected write unexpectedly succeeded")
    assert writes == [(SET + "String", {"HalName": name, "sValue": "live snapshot"})]
    assert bool(execution.unrecovered_reason()) is bool(cleanup_failure)
    if cleanup_failure is None:
        assert state[0] == "live snapshot"


@pytest.mark.parametrize("capitalized", [False, True, None])
def test_string_snapshot_uses_preserved_envelope(monkeypatch, capitalized):
    name = PREFIX + "Alias"
    value = "first\nsecond" if capitalized is not None else "plain"
    result = {
        "returncode": 0,
        "output": f"status: 0\nname: {name}\ntype: 3\nvalue: {value}\n",
    }
    if capitalized is not None:
        params_key, value_key = ("Params", "Value") if capitalized else ("params", "value")
        result["raw_output"] = json.dumps({params_key: [{"name": name, value_key: value}]})
    monkeypatch.setattr(sys.modules[__name__], "_invoke", lambda *_: result)
    assert _read(None, name, "string") == value


@pytest.mark.parametrize("value,allowed", [
    ("x" * 2047, True),
    ("x" * 2048, False),
    ("é" * 1024, False),
])
def test_string_snapshot_dispatcher_byte_limit(value, allowed):
    if allowed:
        assert _restore_value(value, "string") == value
    else:
        with pytest.raises(pytest.skip.Exception, match="Snapshot exceeds"):
            _restore_value(value, "string")


@pytest.mark.parametrize("mode", ["write", "rejected-write", "link"])
@pytest.mark.parametrize("value", ["first\nsecond", "x" * 2048, "é" * 1024])
def test_unsafe_string_snapshot_prevents_mutation(monkeypatch, mode, value):
    from types import SimpleNamespace

    module = sys.modules[__name__]
    monkeypatch.setattr(module, "INVENTORY", ({"name": "Alias"},))
    monkeypatch.setattr(module, "_approved", lambda: {PREFIX + "Alias"})
    calls = []

    def invoke(env, api, parameters):
        calls.append(api)
        assert api == GET, "Attempted write with an unrestorable snapshot"
        name = parameters["name"]
        return {
            "returncode": 0,
            "output": f"status: 0\nname: {name}\ntype: 3\nvalue: {value}\n",
            "raw_output": json.dumps({"params": [{"name": name, "value": value}]}),
        }

    monkeypatch.setattr(module, "_invoke", invoke)
    case = SimpleNamespace(kind=mode, dm_type="string", identity="unsafe-snapshot")
    context = (_restore_link_state(None) if mode == "link" else
               _restore_parameter(None, case, {"HalName": PREFIX + "Alias"}))
    with pytest.raises(pytest.skip.Exception, match="(?i)snapshot"):
        with context:
            pytest.fail("Entered mutation scope with an unrestorable snapshot")
    assert calls and all(api == GET for api in calls)


def test_rejected_write_requires_restorable_snapshot(monkeypatch):
    from types import SimpleNamespace

    module = sys.modules[__name__]
    monkeypatch.setattr(module, "INVENTORY", ({"name": "Alias"},))
    monkeypatch.setattr(module, "_read", lambda *_: "x" * 3001)
    case = SimpleNamespace(kind="rejected-write", dm_type="string", identity="rejected")
    with pytest.raises(pytest.skip.Exception, match="Snapshot exceeds"):
        with _restore_parameter(None, case, {"HalName": PREFIX + "Alias"}):
            pytest.fail("Entered mutation scope with an unrestorable snapshot")


def test_link_up_snapshot_failure_never_writes(monkeypatch):
    module = sys.modules[__name__]
    def unreadable(*args):
        raise RuntimeError("snapshot unavailable")
    def unexpected_write(*args):
        pytest.fail("Write attempted without complete snapshot")
    monkeypatch.setattr(module, "_read", unreadable)
    monkeypatch.setattr(module, "_invoke", unexpected_write)
    with pytest.raises(RuntimeError, match="snapshot unavailable"):
        with _restore_link_state(None):
            pytest.fail("Entered mutation scope without snapshot")


def test_component_registers_compat_hooks(component):
    assert component.command_builder is compat.build_command
    assert component.response_adapter is compat.adapt_response
    assert component.options["api_aliases"][compat.LEGACY_GET] == "getParameters"


def test_single_read_is_translated_to_getparameters(component):
    name = "Device.Services.VoiceService.1.X_RDK_Enable"
    cmd = compat.build_command(component, compat.LEGACY_GET, json.dumps({"name": name}),
                               timeout_seconds=20)
    args = _args(cmd)
    assert "--api=getParameters" in args
    payload = json.loads(next(a for a in args if a.startswith("--json="))[len("--json="):])
    assert payload == {"params": [{"name": name}]}
    assert "--timeout=20" in args


def test_flat_parameters_read_is_translated(component):
    cmd = compat.build_command(component, compat.LEGACY_GET, parameters={"name": "A.B"})
    assert "--api=getParameters" in _args(cmd)


@pytest.mark.parametrize("kwargs", [
    {"parameters_json": json.dumps({"name": "A", "extra": 1})},
    {"parameters_json": json.dumps({"name": 5})},
    {"parameters_json": "not json"},
])
def test_untranslatable_reads_raise(component, kwargs):
    with pytest.raises(compat.UnsupportedByDeployedVL):
        compat.build_command(component, compat.LEGACY_GET, **kwargs)


WITHOUT_NULL_OUTPUT = frozenset({"init", "terminate", "getParameters", "setParameters"})
WITH_NULL_OUTPUT = WITHOUT_NULL_OUTPUT | {compat.GENERIC_NULL_OUTPUT}


@pytest.mark.parametrize("api, kwargs, names", [
    (compat.LEGACY_GET, {"parameters": {"name": "Device.Services.VoiceService.1.Enable"}},
     ["Device.Services.VoiceService.1.Enable"]),
    (compat.LEGACY_GET, {"parameters_json": json.dumps({"name": "A.B"})}, ["A.B"]),
    ("TelcoVoiceHal_GetLineStats", {"parameters": {"param_name": "A.Stats"}}, ["A.Stats"]),
    ("TelcoVoiceHal_GetCallLogStats", {"parameters": {"param_name": "A.Stats"}}, ["A.Stats"]),
    (compat.LEGACY_GET_VOICE_SERVICES, {}, ["Device.Services.VoiceService."]),
    (compat.LEGACY_GET_INIT_DATA, {"parameters": {}}, ["Device.Services.VoiceService."]),
    (compat.LEGACY_GET_PHY_INTERFACE, {"parameters": {"vsIndex": "3"}},
     ["Device.Services.VoiceService.3.POTS.FXS.1." + leaf
      for leaf in compat.PHY_INTERFACE_LEAVES]),
])
def test_null_output_reads_forward_to_null_output_operation(component, monkeypatch,
                                                            api, kwargs, names):
    monkeypatch.setitem(component.options, "deployed_apis", WITH_NULL_OUTPUT)
    cmd = compat.build_command(component, api, output_pointer="NULL_OUT", timeout_seconds=15,
                               **kwargs)
    args = _args(cmd)
    assert "--api=nullOutput" in args
    assert not any(a.startswith("--output-pointer") for a in args)
    assert _json_arg(cmd) == {"api": "getParameters",
                              "params": [{"name": name} for name in names]}
    assert "--timeout=15" in args
    # Discovery unavailable: the request is attempted and fails visibly on the DUT.
    monkeypatch.delitem(component.options, "deployed_apis", raising=False)
    assert "--api=nullOutput" in _args(
        compat.build_command(component, api, output_pointer="NULL_OUT", **kwargs))
    # Discovery proved the operation absent: honest skip.
    monkeypatch.setitem(component.options, "deployed_apis", WITHOUT_NULL_OUTPUT)
    with pytest.raises(compat.UnsupportedByDeployedVL, match="nullOutput"):
        compat.build_command(component, api, output_pointer="NULL_OUT", **kwargs)


def test_get_phy_interface_null_output_field_forwards(component, monkeypatch):
    api = compat.LEGACY_GET_PHY_INTERFACE
    monkeypatch.setitem(component.options, "deployed_apis", WITH_NULL_OUTPUT)
    cmd = compat.build_command(component, api,
                               json.dumps({"vsIndex": "1", "output": None}))
    assert "--api=nullOutput" in _args(cmd)
    assert _json_arg(cmd)["api"] == "getParameters"
    assert _json_arg(cmd)["params"][0]["name"].startswith(
        "Device.Services.VoiceService.1.POTS.FXS.1.")
    monkeypatch.setitem(component.options, "deployed_apis", WITHOUT_NULL_OUTPUT)
    with pytest.raises(compat.UnsupportedByDeployedVL, match="nullOutput"):
        compat.build_command(component, api, parameters={"vsIndex": 1, "output": None})


@pytest.mark.parametrize("api, request_", [
    (compat.LEGACY_GET, {"name": "A.B"}),
    ("TelcoVoiceHal_GetLineStats", {"param_name": "A.Stats"}),
    (compat.LEGACY_GET_VOICE_SERVICES, {}),
    (compat.LEGACY_GET_PHY_INTERFACE, {"vsIndex": "1", "output": None}),
])
def test_null_output_reply_is_the_dispatcher_failure_contract(api, request_):
    result = {"output": "status: -1\nerror: HAL operation failed\n"
                        "reason: NULL output pointer rejected before the json-hal exchange\n",
              "returncode": 1}
    assert compat.adapt_response(api, result, request=request_) is result


def test_null_output_with_invalid_input_keeps_shape_rejection(component, monkeypatch):
    # A NULL name under a NULL output is forwarded; the dispatcher's shape
    # rejection is normalised like any other deliberate NULL-name read.
    monkeypatch.setitem(component.options, "deployed_apis", WITH_NULL_OUTPUT)
    cmd = compat.build_command(component, compat.LEGACY_GET, parameters={"name": None},
                               output_pointer="NULL_PARAM")
    assert _json_arg(cmd) == {"api": "getParameters", "params": [{"name": None}]}
    out = compat.adapt_response(compat.LEGACY_GET, dict(REJECTION), request={"name": None})
    assert out["output"] == "status: -1\nerror: HAL operation failed\n"
    assert out["returncode"] == 1


def test_other_apis_pass_through_unchanged(component):
    cmd = compat.build_command(component, "init")
    assert _args(cmd)[1:] == ["--component=telcovoice",
                              f"--socket={component.socket_path}", "--api=init"]


def test_get_voice_services_is_translated_to_subtree_read(component):
    for kwargs in ({}, {"parameters_json": "{}"}, {"parameters": {}}):
        cmd = compat.build_command(component, compat.LEGACY_GET_VOICE_SERVICES, **kwargs)
        args = _args(cmd)
        assert "--api=getParameters" in args
        payload = json.loads(next(a for a in args if a.startswith("--json="))[len("--json="):])
        assert payload == {"params": [{"name": "Device.Services.VoiceService."}]}


@pytest.mark.parametrize("kwargs", [
    {"parameters_json": json.dumps({"extra": 1})},
    {"parameters_json": "not json"},
])
def test_untranslatable_get_voice_services_raise(component, kwargs):
    with pytest.raises(compat.UnsupportedByDeployedVL):
        compat.build_command(component, compat.LEGACY_GET_VOICE_SERVICES, **kwargs)


def test_get_phy_interface_is_translated_to_fxs_read(component):
    api = compat.LEGACY_GET_PHY_INTERFACE
    prefix = "Device.Services.VoiceService.2.POTS.FXS.1."
    for kwargs in ({"parameters_json": json.dumps({"vsIndex": 2, "output": "VALID"})},
                   {"parameters": {"vsIndex": "2"}}):
        cmd = compat.build_command(component, api, **kwargs)
        assert "--api=getParameters" in _args(cmd)
        assert _json_arg(cmd) == {"params": [
            {"name": prefix + leaf} for leaf in compat.PHY_INTERFACE_LEAVES]}
    for kwargs in ({"parameters": {"vsIndex": 0}},
                   {"parameters": {"vsIndex": 1, "extra": 1}},
                   {"parameters": {"vsIndex": 1, "output": "OTHER"}}):
        with pytest.raises(compat.UnsupportedByDeployedVL):
            compat.build_command(component, api, **kwargs)


def test_get_phy_interface_reply_adapts_to_status():
    api = compat.LEGACY_GET_PHY_INTERFACE
    prefix = "Device.Services.VoiceService.1.POTS.FXS.1."
    reply = {"action": "getParametersResponse",
             "params": [{"name": prefix + "Enable", "type": "boolean", "value": False},
                        {"name": prefix + "VoiceProcessing.TransmitGain", "type": "int",
                         "value": 0}]}
    out = compat.adapt_response(api, {"output": json.dumps(reply), "returncode": 0},
                                request={"vsIndex": 1, "output": "VALID"})
    assert out["returncode"] == 0
    assert out["output"].startswith("status: 0\nparameters: 2\n")
    empty = compat.adapt_response(api, {"output": json.dumps({**reply, "params": []}),
                                        "returncode": 0}, request={"vsIndex": 1})
    assert empty["output"] == "status: -1\nerror: HAL operation failed\n"
    other = compat.adapt_response(api, {"output": json.dumps(reply), "returncode": 0},
                                  request={"vsIndex": 2})
    assert other["output"] == "status: -1\nerror: HAL operation failed\n"


@pytest.mark.parametrize("api, obj", [
    (compat.LEGACY_GET_CAPABILITIES, "Device.Services.VoiceService.{vs}.Capabilities."),
    (compat.LEGACY_GET_VOICE_PROFILE, "Device.Services.VoiceService.{vs}.VoIPProfile."),
])
def test_capabilities_and_voice_profile_are_subtree_reads(component, monkeypatch, api, obj):
    cmd = compat.build_command(component, api,
                               json.dumps({"vsIndex": "2", "output": "VALID"}))
    assert "--api=getParameters" in _args(cmd)
    assert _json_arg(cmd) == {"params": [{"name": obj.format(vs=2)}]}
    monkeypatch.setitem(component.options, "deployed_apis", WITH_NULL_OUTPUT)
    null = compat.build_command(component, api, parameters={"vsIndex": 2, "output": None})
    assert "--api=nullOutput" in _args(null)
    assert _json_arg(null) == {"api": "getParameters",
                               "params": [{"name": obj.format(vs=2)}]}
    with pytest.raises(compat.UnsupportedByDeployedVL):
        compat.build_command(component, api, parameters={"vsIndex": 0})
    reply = {"action": "getParametersResponse",
             "params": [{"name": obj.format(vs=2) + "Leaf", "type": "string", "value": "x"}]}
    out = compat.adapt_response(api, {"output": json.dumps(reply), "returncode": 0},
                                request={"vsIndex": "2", "output": "VALID"})
    assert out["output"].startswith("status: 0\nparameters: 1\n")
    wrong = compat.adapt_response(api, {"output": json.dumps(reply), "returncode": 0},
                                  request={"vsIndex": 3})
    assert wrong["output"] == "status: -1\nerror: HAL operation failed\n"


@pytest.mark.parametrize("leaf_reply", ["valid", "empty", "wrong-name", "wrong-type", "error"])
def test_capabilities_empty_subtree_checks_exact_schema_leaves(monkeypatch, leaf_reply):
    from types import SimpleNamespace

    module = sys.modules[__name__]
    monkeypatch.setattr(module, "SCHEMA", {"definitions": {}})
    monkeypatch.setattr(module, "INVENTORY", [
        {"name": "Capabilities.MaxLineCount", "type": "uint", "observed": "2"},
        {"name": "Capabilities.SIP.Role", "type": "string", "observed": "UserAgent"},
        {"name": "Alias", "type": "string", "observed": "unrelated"},
    ])
    requests = []

    def fake_run(component, env, api, **kwargs):
        request = json.loads(kwargs["parameters_json"])
        requests.append((api, request))
        reply = {"action": "getParametersResponse", "params": []}
        if api == GET:
            name = request["name"]
            string_leaf = name.endswith(".Role")
            entry = {"name": name, "type": "string" if string_leaf else "unsignedInt",
                     "value": "UserAgent" if string_leaf else 2}
            if leaf_reply == "wrong-name":
                entry["name"] = PREFIX + "Alias"
            if leaf_reply == "wrong-type":
                entry["type"] = "boolean"
            if leaf_reply != "empty":
                reply["params"] = [entry]
            if leaf_reply == "error":
                reply["error"] = "vendor failure"
        return compat.adapt_response(
            api, {"output": "status: 0\n" + json.dumps(reply), "returncode": 0},
            request=request)

    monkeypatch.setattr(module, "run", fake_run)
    case = SimpleNamespace(parameters={
        "vsIndex": int(PREFIX.rstrip(".").rsplit(".", 1)[1]), "output": "VALID"})
    if leaf_reply == "valid":
        _run_capabilities_case(None, case, 0)
        assert requests == [
            (compat.LEGACY_GET_CAPABILITIES, case.parameters),
            (GET, {"name": PREFIX + "Capabilities.MaxLineCount"}),
            (GET, {"name": PREFIX + "Capabilities.SIP.Role"}),
        ]
    else:
        with pytest.raises(AssertionError):
            _run_capabilities_case(None, case, 0)
        assert len(requests) == 2


@pytest.mark.parametrize("schema,rows", [
    (None, [{"name": "Capabilities.MaxLineCount", "type": "uint"}]),
    ({"definitions": {}}, []),
    ({"definitions": {}}, [{"name": "Alias", "type": "string"}]),
])
def test_capabilities_empty_without_schema_leaves_fails(monkeypatch, schema, rows):
    from types import SimpleNamespace

    module = sys.modules[__name__]
    monkeypatch.setattr(module, "SCHEMA", schema)
    monkeypatch.setattr(module, "INVENTORY", rows)
    case = SimpleNamespace(parameters={
        "vsIndex": int(PREFIX.rstrip(".").rsplit(".", 1)[1]), "output": "VALID"})
    reply = compat.adapt_response(
        compat.LEGACY_GET_CAPABILITIES,
        {"output": json.dumps({"action": "getParametersResponse", "params": []}),
         "returncode": 0}, request=case.parameters)
    monkeypatch.setattr(module, "run", lambda *args, **kwargs: reply)
    with pytest.raises(AssertionError, match="no schema-declared scalar getters"):
        _run_capabilities_case(None, case, 0)


@pytest.mark.parametrize("failure", ["transport", "vendor", "wrong-action", "malformed", "null"])
def test_capabilities_errors_never_retry_leaves(monkeypatch, failure):
    from types import SimpleNamespace

    module = sys.modules[__name__]
    document = {"action": "getParametersResponse", "params": []}
    result = {"returncode": 0, "output": ""}
    if failure == "vendor":
        document["error"] = "vendor failure"
    elif failure == "wrong-action":
        document["action"] = "setParametersResponse"
    elif failure == "malformed":
        document["params"] = {}
    result["output"] = json.dumps(document)
    if failure == "transport":
        result["returncode"] = 1
    elif failure == "null":
        result = {"returncode": 1, "output": "status: -1\nerror: HAL operation failed\n"}
    case = SimpleNamespace(parameters={
        "vsIndex": int(PREFIX.rstrip(".").rsplit(".", 1)[1]),
        "output": None if failure == "null" else "VALID"})
    result = compat.adapt_response(
        compat.LEGACY_GET_CAPABILITIES, result, request=case.parameters)
    monkeypatch.setattr(module, "run", lambda *args, **kwargs: result)

    def forbidden_read(*args):
        pytest.fail("An error or NULL-output request must not retry scalar reads")

    monkeypatch.setattr(module, "_read", forbidden_read)
    if failure == "null":
        _run_capabilities_case(None, case, -1)
    else:
        with pytest.raises(AssertionError):
            _run_capabilities_case(None, case, 0)


def test_settings_import_without_execution_exception_alias(monkeypatch):
    import runpy
    from framework.core.configuration import UnsupportedRequestError

    monkeypatch.delattr(compat.execution, "UnsupportedRequestError", raising=False)
    namespace = runpy.run_path(str(ROOT / "configs" / "telcovoice_settings.py"))
    assert namespace["UnsupportedByDeployedVL"].__bases__ == (UnsupportedRequestError,)
    assert issubclass(compat.UnsupportedByDeployedVL, UnsupportedRequestError)


def test_get_call_log_data_reads_param_name(component, monkeypatch):
    api = compat.LEGACY_GET_CALL_LOG_DATA
    name = "Device.Services.VoiceService.1.CallLog.1.Session.1.Source.RTP.PacketsReceived"
    cmd = compat.build_command(component, api,
                               json.dumps({"handle": "LIVE_HANDLE", "ParamName": name}))
    assert "--api=getParameters" in _args(cmd)
    assert _json_arg(cmd) == {"params": [{"name": name}]}
    # NULL ParamName is forwarded for the VL to reject, and the rejection is normalised.
    null_name = compat.build_command(component, api,
                                     parameters={"handle": "LIVE_HANDLE", "ParamName": None})
    assert _json_arg(null_name) == {"params": [{"name": None}]}
    rejected = compat.adapt_response(
        api, {"output": "status: -1\nerror: invalid params array\n", "returncode": 2},
        request={"handle": "LIVE_HANDLE", "ParamName": None})
    assert rejected["output"] == "status: -1\nerror: HAL operation failed\n"
    assert rejected["returncode"] == 1
    # NULL handle is the NULL-output contract.
    monkeypatch.setitem(component.options, "deployed_apis", WITH_NULL_OUTPUT)
    null = compat.build_command(component, api, parameters={"handle": "NULL", "ParamName": name})
    assert "--api=nullOutput" in _args(null)
    assert _json_arg(null) == {"api": "getParameters", "params": [{"name": name}]}
    with pytest.raises(compat.UnsupportedByDeployedVL):
        compat.build_command(component, api, parameters={"ParamName": name})
    reply = {"action": "getParametersResponse",
             "params": [{"name": name, "type": "unsignedInt", "value": 7}]}
    out = compat.adapt_response(api, {"output": json.dumps(reply), "returncode": 0},
                                request={"handle": "LIVE_HANDLE", "ParamName": name})
    assert out["output"] == f"status: 0\nname: {name}\ntype: 2\nvalue: 7\n" or \
        out["output"].startswith(f"status: 0\nname: {name}\n")
    other = compat.adapt_response(api, {"output": json.dumps(reply), "returncode": 0},
                                  request={"handle": "LIVE_HANDLE", "ParamName": name + "X"})
    assert other["output"] == "status: -1\nerror: HAL operation failed\n"


def test_del_param_uses_dispatcher_operation(component, monkeypatch):
    api = compat.LEGACY_DEL_PARAM
    name = "Device.Services.VoiceService.1.Unknown.Parameter"
    for param_name in (name, "", None):
        cmd = compat.build_command(component, api, parameters={"param_name": param_name})
        assert "--api=delParam" in _args(cmd)
        assert _json_arg(cmd) == {"name": param_name}
    for request_ in ({"param_name": None}, {"param_name": ""}):
        rejected = compat.adapt_response(
            api, {"output": "status: -1\nerror: invalid params array\n", "returncode": 2},
            request=request_)
        assert rejected["output"] == "status: -1\nerror: HAL operation failed\n"
        assert rejected["returncode"] == 1
    # A real name's rejection is never relabeled; the dispatcher reply is kept.
    kept = {"output": "status: -1\nerror: HAL operation failed\nreason: object not found\n",
            "returncode": 1}
    assert compat.adapt_response(api, kept, request={"param_name": name}) is kept
    with pytest.raises(compat.UnsupportedByDeployedVL):
        compat.build_command(component, api, parameters={"param_name": name, "x": 1})
    monkeypatch.setitem(component.options, "deployed_apis", WITHOUT_NULL_OUTPUT)
    with pytest.raises(compat.UnsupportedByDeployedVL, match="delParam"):
        compat.build_command(component, api, parameters={"param_name": name})


@pytest.mark.parametrize("api, operation, list_key", [
    (compat.LEGACY_ADD_CALL_CTRL_OUT_MAP, "addCallCtrlOutMap", "CallCtrlOutMapList"),
    (compat.LEGACY_ADD_CALL_CTRL_NUMBERING_PLAN, "addCallCtrlNumberingPlan",
     "CallCtrlNumPlanList"),
])
def test_add_call_ctrl_uses_dispatcher_operation(component, monkeypatch, api, operation,
                                                 list_key):
    monkeypatch.setitem(component.options, "deployed_apis", frozenset({operation}))
    live = {"pVoiceService": "LIVE_HANDLE", "pInsNumber": "INSTANCE_POINTER",
            list_key: "LIVE_LIST"}
    cmd = compat.build_command(component, api, parameters=live)
    assert f"--api={operation}" in _args(cmd)
    assert _json_arg(cmd) == {"service": True, "instance": True, "list": True}
    for column, key in (("pVoiceService", "service"), ("pInsNumber", "instance"),
                        (list_key, "list")):
        cmd = compat.build_command(component, api, parameters={**live, column: None})
        flags = _json_arg(cmd)
        assert flags[key] is None and all(flags[k] for k in flags if k != key)
    # Concrete values and output pointers cannot be marshalled to the VL.
    with pytest.raises(compat.UnsupportedByDeployedVL):
        compat.build_command(component, api, parameters={**live, "pVoiceService": "0x1"})
    with pytest.raises(compat.UnsupportedByDeployedVL):
        compat.build_command(component, api, parameters=live, output_pointer="NULL")
    monkeypatch.setitem(component.options, "deployed_apis", WITHOUT_NULL_OUTPUT)
    with pytest.raises(compat.UnsupportedByDeployedVL, match=operation):
        compat.build_command(component, api, parameters=live)


def test_get_voice_services_reply_with_entries_is_success():
    reply = {"module": "voicehal", "action": "getParametersResponse",
             "params": [{"name": "Device.Services.VoiceService.1.Enable", "value": True},
                        {"name": "Device.Services.VoiceService.1.SIP.Client.1.Enable",
                         "value": False}]}
    result = {"output": "status: 0\n" + json.dumps(reply) + "\n", "returncode": 0}
    out = compat.adapt_response(compat.LEGACY_GET_VOICE_SERVICES, result, request={})
    assert out["output"] == "status: 0\nparameters: 2\n"
    assert out["returncode"] == 0
    assert out["raw_output"] == result["output"]


@pytest.mark.parametrize("reply", [
    {"Result": {"Status": "Failure"}},
    {"action": "getParametersResponse", "error": "no such node"},
    {"action": "getParametersResponse", "params": []},
    {"action": "getParametersResponse"},
])
def test_get_voice_services_failure_replies_are_negative(reply):
    out = compat.adapt_response(compat.LEGACY_GET_VOICE_SERVICES,
                                {"output": json.dumps(reply), "returncode": 0})
    assert out["output"] == "status: -1\nerror: HAL operation failed\n"
    assert out["returncode"] == 1


def test_get_voice_services_non_json_reply_is_left_untouched():
    result = {"output": "status: -1\nerror: unknown API; use --list-apis\n", "returncode": 1}
    assert compat.adapt_response(compat.LEGACY_GET_VOICE_SERVICES, result) is result


def _json_arg(cmd):
    return json.loads(next(a for a in _args(cmd) if a.startswith("--json="))[len("--json="):])


@pytest.mark.parametrize("observed", ["", "TEST", "other", "OVERLONG"])
def test_string_candidates_are_unique_without_losing_boundaries(observed):
    candidates = list(_string_candidates(observed))
    normal = [(label, value) for label, value in candidates
              if label not in ("NULL-value", "overlong")]
    assert len({value for _, value in normal}) == len(normal)
    assert normal[0] == ("observed", observed)
    assert {value for _, value in normal} == {observed, "", "TEST"}
    assert ("NULL-value", None) in candidates
    assert ("overlong", "OVERLONG") in candidates


@pytest.mark.parametrize("index", [1, 3])
@pytest.mark.parametrize("has_target", [True, False])
def test_malformed_setter_cases_remain_collected(monkeypatch, index, has_target):
    module = sys.modules[__name__]
    prefix = f"Device.Services.VoiceService.{index}."
    rows = ({"name": "SchemaString", "type": "string", "observed": ""},) if has_target else ()
    monkeypatch.setattr(module, "SCHEMA", {})
    monkeypatch.setattr(module, "PREFIX", prefix)
    monkeypatch.setattr(module, "SETTER_INVENTORY", rows)
    monkeypatch.setattr(module, "_writable_rows", rows)
    monkeypatch.setattr(module, "CONFIRMED_WRITABLE_PARAMETERS",
                        frozenset({prefix + "SchemaString"}) if has_target else frozenset())
    monkeypatch.setattr(module, "CASES", _build_cases())
    collected = [param for param in _params(SET)
                 if param.values[0].kind == "malformed-write"]
    assert len(collected) == 3
    cases = [param.values[0] for param in collected]
    assert {case.label for case in cases} == {
        "invalid-type", "NULL-value", "mismatched-type"}
    assert len({case.identity for case in cases}) == 3
    assert all(case.category == "invalid" and case.expected == -1 for case in cases)
    assert all(bool(case.reason) == (not has_target) for case in cases)
    assert all(any(mark.name == "skip" for mark in param.marks) == (not has_target)
               for param in collected)
    if has_target:
        assert all(case.parameters["pName"] == prefix + "SchemaString" for case in cases)


@pytest.mark.parametrize("code,value,label", [
    (999, "TEST", "invalid"), (3, None, "string"), (0, "TEST", "boolean"),
])
def test_malformed_setter_transport_preserves_invalid_input(component, code, value, label):
    name = PREFIX + "X_RDK_BoundIfName"
    request = {"pName": name, "pType": code, "pValue": value}
    for kwargs in ({"parameters": request}, {"parameters_json": json.dumps(request)}):
        command = compat.build_command(component, SET, **kwargs)
        assert "--api=setParameters" in _args(command)
        assert _json_arg(command) == {
            "params": [{"name": name, "type": label, "value": value}]}
    result = {"output": "status: -1\nerror: invalid params array\n", "returncode": 2}
    assert compat.adapt_response(SET, result, request=request) is result
    _check_malformed_setter(result)


@pytest.mark.parametrize("result", [
    {"output": "status: 0\n", "returncode": 0},
    {"output": "status: -1\nerror: HAL operation failed\n", "returncode": 1},
    {"output": "status: -1\nerror: unknown API\n", "returncode": 2},
    {"output": "status: -1\nerror: invalid params array\n", "returncode": 1},
])
def test_malformed_setter_does_not_accept_unrelated_failures(result):
    with pytest.raises(AssertionError):
        _check_malformed_setter(result)


@pytest.mark.parametrize("api, request_, expected", [
    ("TelcoVoiceMgrHal_SetParamBool", {"HalName": "A.Enable", "bValue": 1},
     {"name": "A.Enable", "value": True, "type": "boolean"}),
    ("TelcoVoiceMgrHal_SetParamBool", {"HalName": "A.Enable", "bValue": 0},
     {"name": "A.Enable", "value": False, "type": "boolean"}),
    ("TelcoVoiceMgrHal_SetParamInt", {"HalName": "A.I", "iValue": -5},
     {"name": "A.I", "value": -5, "type": "int"}),
    ("TelcoVoiceMgrHal_SetParamULong", {"HalName": "A.U", "uValue": 7},
     {"name": "A.U", "value": 7, "type": "unsignedInt"}),
    ("TelcoVoiceMgrHal_SetParamString", {"HalName": "A.S", "sValue": "x y"},
     {"name": "A.S", "value": "x y", "type": "string"}),
    ("TelcoVoiceMgrHal_SetParam", {"pName": "A.Enable", "pType": 0, "pValue": "true"},
     {"name": "A.Enable", "value": True, "type": "boolean"}),
    ("TelcoVoiceMgrHal_SetParam", {"pName": "A.S", "pType": "string", "pValue": "v"},
     {"name": "A.S", "value": "v", "type": "string"}),
])
def test_setters_are_translated_to_setparameters(component, api, request_, expected):
    cmd = compat.build_command(component, api, json.dumps(request_), timeout_seconds=9)
    assert "--api=setParameters" in _args(cmd)
    assert _json_arg(cmd) == {"params": [expected]}
    assert "--timeout=9" in _args(cmd)
    flat = compat.build_command(component, api, parameters=request_)
    assert _json_arg(flat) == {"params": [expected]}


@pytest.mark.parametrize("api, kwargs", [
    ("TelcoVoiceMgrHal_SetParamBool", {"parameters_json": json.dumps({"HalName": "A", "bValue": 2})}),
    ("TelcoVoiceMgrHal_SetParamBool", {"parameters_json": json.dumps({"HalName": "A", "bValue": None})}),
    ("TelcoVoiceMgrHal_SetParamBool", {"parameters_json": json.dumps({"HalName": "A", "bValue": 1}),
                                       "output_pointer": "NULL"}),
    ("TelcoVoiceMgrHal_SetParamULong", {"parameters": {"HalName": "A", "uValue": "ULONG_MAX"}}),
    ("TelcoVoiceMgrHal_SetParamULong", {"parameters": {"HalName": "A", "uValue": -1}}),
    ("TelcoVoiceMgrHal_SetParamString", {"parameters": {"HalName": "A", "sValue": None}}),
    ("TelcoVoiceMgrHal_SetParam", {"parameters": {"pName": "A", "pType": 9, "pValue": "1"}}),
    ("TelcoVoiceMgrHal_SetParam", {"parameters": {"pName": "A", "pValue": "1"}}),
])
def test_untranslatable_writes_raise(component, api, kwargs):
    with pytest.raises(compat.UnsupportedByDeployedVL):
        compat.build_command(component, api, **kwargs)


@pytest.mark.parametrize("reply", [
    {"module": "telcovoice", "action": "setParameters", "Result": {"Status": "Success"}},
    # Observed on HUB6: the flashed VL echoes only the response action.
    {"module": "voicehal", "version": "0.0.1", "reqId": "00000103",
     "action": "setParametersResponse"},
])
def test_set_success_reply_becomes_status_zero(reply):
    result = {"output": "status: 0\n" + json.dumps(reply) + "\n", "returncode": 0}
    out = compat.adapt_response("TelcoVoiceMgrHal_SetParamBool", result,
                                request={"HalName": "A", "bValue": 1})
    assert out["output"] == "status: 0\n"
    assert out["returncode"] == 0
    assert out["raw_output"] == result["output"]


@pytest.mark.parametrize("reply", [
    {"Result": {"Status": "Failure"}},
    {"module": "voicehal", "action": "setParametersResponse", "error": "write refused"},
    {"module": "voicehal", "action": "setParameters"},
])
def test_set_failure_or_statusless_reply_is_negative(reply):
    out = compat.adapt_response("TelcoVoiceMgrHal_SetParam",
                                {"output": json.dumps(reply), "returncode": 0})
    assert out["output"] == "status: -1\nerror: HAL operation failed\n"
    assert out["returncode"] == 1


def test_set_non_json_reply_is_left_untouched():
    result = {"output": "status: -1\nerror: unknown API; use --list-apis\n", "returncode": 1}
    assert compat.adapt_response("TelcoVoiceMgrHal_SetParamBool", result) is result
    flat = {"output": "status: -1\nerror: invalid params array\n", "returncode": 1}
    assert compat.adapt_response("TelcoVoiceMgrHal_SetParamBool", flat) is flat


def test_get_reply_observed_on_hub6_is_flattened():
    reply = {"module": "voicehal", "version": "0.0.1", "reqId": "00000102",
             "action": "getParametersResponse",
             "params": [{"name": "Device.Services.VoiceService.1.SIP.Client.1.Enable",
                         "type": "boolean", "value": True}]}
    result = {"output": "Response received (207 bytes)\n\n=== RESPONSE ===\nstatus: 0\n"
              + json.dumps(reply) + "\n\n=== END ===\n", "returncode": 0}
    out = compat.adapt_response(compat.LEGACY_GET, result,
                                request={"name": "Device.Services.VoiceService.1.SIP.Client.1.Enable"})
    assert out["output"] == ("status: 0\nname: Device.Services.VoiceService.1.SIP.Client.1.Enable\n"
                             "type: 0\nvalue: true\n")


def test_success_reply_is_flattened():
    reply = {"module": "telcovoice", "action": "getParameters",
             "params": [{"name": "A.B", "value": True, "type": "boolean"}],
             "Result": {"Status": "Success"}}
    result = {"output": "status: 0\n" + json.dumps(reply) + "\n", "returncode": 0}
    out = compat.adapt_response(compat.LEGACY_GET, result, request={"name": "A.B"})
    assert out["output"] == "status: 0\nname: A.B\ntype: 0\nvalue: true\n"
    assert out["returncode"] == 0
    assert out["raw_output"] == result["output"]


@pytest.mark.parametrize("label, code", [("int", 1), ("unsignedInt", 2), ("string", 3)])
def test_type_labels_map_to_suite_codes(label, code):
    reply = {"params": [{"name": "N", "value": "7", "type": label}],
             "Result": {"Status": "Success"}}
    out = compat.adapt_response(compat.LEGACY_GET, {"output": json.dumps(reply), "returncode": 0})
    assert f"type: {code}\n" in out["output"]


def test_unknown_type_omits_type_field():
    reply = {"params": [{"name": "N", "value": "x", "type": "mystery"}],
             "Result": {"Status": "Success"}}
    out = compat.adapt_response(compat.LEGACY_GET, {"output": json.dumps(reply), "returncode": 0})
    assert "type:" not in out["output"]
    assert "value: x\n" in out["output"]


def test_hal_failure_reply_becomes_negative_contract():
    reply = {"params": [], "Result": {"Status": "Failure"}}
    out = compat.adapt_response(compat.LEGACY_GET, {"output": json.dumps(reply), "returncode": 0})
    assert out["output"] == "status: -1\nerror: HAL operation failed\n"
    assert out["returncode"] == 1


def test_wrong_parameter_name_is_not_success():
    reply = {"params": [{"name": "Other", "value": 1}], "Result": {"Status": "Success"}}
    out = compat.adapt_response(compat.LEGACY_GET, {"output": json.dumps(reply), "returncode": 0},
                                request={"name": "Wanted"})
    assert "status: -1" in out["output"]


def test_non_json_replies_are_left_untouched():
    result = {"output": "status: -1\nerror: unknown API; use --list-apis\n", "returncode": 1}
    assert compat.adapt_response(compat.LEGACY_GET, result) is result


def test_other_apis_are_left_untouched():
    result = {"output": '{"Result":{"Status":"Failure"}}', "returncode": 0}
    assert compat.adapt_response("init", result) is result


def test_parse_api_list_accepts_both_formats():
    assert parse_api_list("status: 0\napi: init\napi: getEvents\n") == {"init", "getEvents"}
    generic = "status: 0\ninit terminate getParameters setParameters getSchema subscribeEvent getEvents clearEvents\n"
    assert parse_api_list(generic) == {
        "init", "terminate", "getParameters", "setParameters", "getSchema",
        "subscribeEvent", "getEvents", "clearEvents"}
    assert parse_api_list("apis: init, getEvents") == {"init", "getEvents"}
    assert parse_api_list("status: 0\n") == set()
    # As printed by telcovoice_cli on HUB6: banner words are not API names.
    banner = ("Response received (102 bytes)\n\n=== RESPONSE ===\nstatus: 0\n"
              "init terminate getParameters setParameters getSchema subscribeEvent "
              "getEvents clearEvents\n\n=== END ===\n")
    assert parse_api_list(banner) == {
        "init", "terminate", "getParameters", "setParameters", "getSchema",
        "subscribeEvent", "getEvents", "clearEvents"}


def test_expand_aliases_uses_only_supplied_component_mapping():
    deployed = {"readState", "probe"}
    aliases = {"LegacyRead": "readState", "LegacyWrite": "writeState"}
    assert expand_aliases(deployed, aliases) == frozenset({
        "readState", "probe", "LegacyRead",
    })
    assert deployed == {"readState", "probe"}
    assert expand_aliases(deployed, {}) == frozenset(deployed)
    assert expand_aliases({"getParameters"}, {}) == frozenset({"getParameters"})


def test_expand_aliases_marks_legacy_names_deployed():
    deployed = expand_aliases({"init", "getParameters", "getEvents"}, compat.API_ALIASES)
    assert compat.LEGACY_GET in deployed
    assert compat.LEGACY_GET_VOICE_SERVICES in deployed
    assert "TelcoVoiceMgrHal_Init" in deployed
    assert compat.LEGACY_INIT_DATA not in deployed
    assert compat.LEGACY_INIT_DATA in expand_aliases({"initData"}, compat.API_ALIASES)
    assert compat.LEGACY_GET_INIT_DATA in deployed
    assert set(compat.LEGACY_STAT_GETTERS) <= deployed
    assert compat.LEGACY_EVENT_SUBSCRIBE not in deployed
    assert "TelcoVoiceMgrHal_SetParam" not in deployed
    with_set = expand_aliases({"setParameters"}, compat.API_ALIASES)
    assert {"TelcoVoiceMgrHal_SetParam", "TelcoVoiceMgrHal_SetParamBool",
            "TelcoVoiceMgrHal_SetParamInt", "TelcoVoiceMgrHal_SetParamULong",
            "TelcoVoiceMgrHal_SetParamString"} <= with_set
    assert compat.LEGACY_EVENT_SUBSCRIBE in expand_aliases({"subscribeEvent"}, compat.API_ALIASES)


@pytest.mark.parametrize("request_", [{"bStatus": 1}, {"bStatus": True}, {"bStatus": "1"}])
def test_init_data_true_is_translated_to_initdata(component, request_):
    cmd = compat.build_command(component, compat.LEGACY_INIT_DATA, json.dumps(request_),
                               timeout_seconds=30)
    args = _args(cmd)
    assert "--api=initData" in args
    assert _json_arg(cmd) == {"status": True}
    assert "--timeout=30" in args
    assert "--api=initData" in _args(compat.build_command(
        component, compat.LEGACY_INIT_DATA, parameters=request_))


@pytest.mark.parametrize("kwargs", [
    {"parameters_json": json.dumps({"bStatus": 1, "extra": 1})},
    {"parameters_json": json.dumps({"bStatus": 1}), "output_pointer": "NULL"},
    {"parameters_json": json.dumps({"bStatus": 2})},
    {"parameters_json": "not json"},
])
def test_untranslatable_init_data_raises(component, kwargs):
    with pytest.raises(compat.UnsupportedByDeployedVL):
        compat.build_command(component, compat.LEGACY_INIT_DATA, **kwargs)


@pytest.mark.parametrize("kwargs", [
    {"parameters_json": json.dumps({"bStatus": 0})},
    {"parameters": {"bStatus": False}},
    {"parameters": {"bStatus": "0"}},
])
def test_init_data_false_uses_initdata_when_deployed(component, kwargs, monkeypatch):
    monkeypatch.setitem(component.options, "deployed_apis",
                        frozenset({"init", "initData", "getParameters"}))
    cmd = compat.build_command(component, compat.LEGACY_INIT_DATA, timeout_seconds=30, **kwargs)
    args = _args(cmd)
    assert "--api=initData" in args
    assert _json_arg(cmd) == {"status": False}
    assert "--timeout=30" in args
    # Discovery unavailable: the request is attempted and fails visibly on the DUT.
    monkeypatch.delitem(component.options, "deployed_apis", raising=False)
    assert "--api=initData" in _args(
        compat.build_command(component, compat.LEGACY_INIT_DATA, **kwargs))


@pytest.mark.parametrize("state", [0, 1])
def test_init_data_skips_without_deployed_initdata(component, monkeypatch, state):
    monkeypatch.setitem(component.options, "deployed_apis",
                        frozenset({"init", "terminate", "getParameters", "setParameters"}))
    with pytest.raises(compat.UnsupportedByDeployedVL, match="initData"):
        compat.build_command(component, compat.LEGACY_INIT_DATA, parameters={"bStatus": state})


def test_dispatcher_init_data_writes_both_states():
    source = _host_source("dispatcher/src/telcovoicehal_apis.c")
    branch = source.split("static int call_initData(", 1)[1].split(
        "static int call_terminate(", 1)[0]
    assert "write_hal_init(status, 0)" in branch
    assert "!status &&" not in branch


@pytest.mark.parametrize("cleanup_error", [
    RuntimeError("restore failed"), pytest.skip.Exception("restore unavailable"),
    AssertionError("restore status failed"),
])
def test_init_data_cleanup_failure_blocks_later_tests(monkeypatch, cleanup_error):
    from framework.raft import execution
    monkeypatch.setattr(execution, "_UNRECOVERED", [])
    monkeypatch.setattr(sys.modules[__name__], "announce_source", lambda *_: None)
    monkeypatch.setattr(sys.modules[__name__], "_request_kwargs", lambda *_: {})
    monkeypatch.setattr(sys.modules[__name__], "_check", lambda *_: None)
    calls = []

    def invoke(*args, **kwargs):
        calls.append(args)
        if len(calls) == 2:
            raise cleanup_error
        return {"output": "status: 0\n", "returncode": 0}

    monkeypatch.setattr(sys.modules[__name__], "run", invoke)
    with pytest.raises(type(cleanup_error)):
        test_04_telcovoice_init_data(object(), "valid", 0, 0)
    assert len(calls) == 2
    assert "InitData(true)" in execution.unrecovered_reason()


def test_init_data_flat_reply_is_left_untouched():
    result = {"output": "status: 0\ninitialized: true\n", "returncode": 0}
    assert compat.adapt_response(compat.LEGACY_INIT_DATA, result, request={"bStatus": 1}) is result


def test_get_init_data_is_translated_to_subtree_read(component):
    cmd = compat.build_command(component, compat.LEGACY_GET_INIT_DATA)
    assert "--api=getParameters" in _args(cmd)
    assert _json_arg(cmd) == {"params": [{"name": "Device.Services.VoiceService."}]}
    with pytest.raises(compat.UnsupportedByDeployedVL):
        compat.build_command(component, compat.LEGACY_GET_INIT_DATA, parameters={"x": 1})
    reply = {"action": "getParametersResponse",
             "params": [{"name": "Device.Services.VoiceService.1.Enable", "value": True}]}
    out = compat.adapt_response(compat.LEGACY_GET_INIT_DATA,
                                {"output": json.dumps(reply), "returncode": 0}, request={})
    assert out["output"] == "status: 0\nparameters: 1\n"


@pytest.mark.parametrize("api", compat.LEGACY_STAT_GETTERS)
def test_stat_getters_are_translated_to_single_read(component, api):
    name = "Device.Services.VoiceService.1.CallControl.Line.1.Stats.RTP.PacketsReceived"
    cmd = compat.build_command(component, api, json.dumps({"param_name": name}))
    assert "--api=getParameters" in _args(cmd)
    assert _json_arg(cmd) == {"params": [{"name": name}]}
    # A NULL name is forwarded as JSON null (the VL rejects it); the wrong key is not.
    assert _json_arg(compat.build_command(
        component, api, parameters={"param_name": None})) == {"params": [{"name": None}]}
    for kwargs in ({"parameters": {"name": name}},
                   {"parameters": {"param_name": name, "extra": 1}}):
        with pytest.raises(compat.UnsupportedByDeployedVL):
            compat.build_command(component, api, **kwargs)
    reply = {"action": "getParametersResponse",
             "params": [{"name": name, "type": "unsignedInt", "value": 42}]}
    out = compat.adapt_response(api, {"output": json.dumps(reply), "returncode": 0},
                                request={"param_name": name})
    assert out["output"] == f"status: 0\nname: {name}\ntype: 2\nvalue: 42\n"
    wrong = compat.adapt_response(api, {"output": json.dumps(reply), "returncode": 0},
                                  request={"param_name": "Other"})
    assert wrong["output"] == "status: -1\nerror: HAL operation failed\n"


@pytest.mark.parametrize("kind", compat.NOTIFICATION_TYPES)
def test_event_subscribe_is_translated_to_subscribe_event(component, kind):
    name = "Device.Services.VoiceService.1.X_RDK_Firewall_Rule_Data"
    request_ = {"callback": "ENABLE", "event_name": name, "event_notification_type": kind}
    cmd = compat.build_command(component, compat.LEGACY_EVENT_SUBSCRIBE, json.dumps(request_))
    assert "--api=subscribeEvent" in _args(cmd)
    assert _json_arg(cmd) == {"name": name, "notificationType": kind}
    result = {"output": "status: 0\nsubscription submitted\n", "returncode": 0}
    assert compat.adapt_response(compat.LEGACY_EVENT_SUBSCRIBE, result, request=request_) is result


REJECTION = {"output": "status: -1\nerror: invalid params array\n", "returncode": 2}
SUBSCRIBE_REJECTION = {"output": "status: -1\nerror: invalid or unknown API fields\n",
                       "returncode": 2}


@pytest.mark.parametrize("api", compat.LEGACY_STAT_GETTERS + (compat.LEGACY_GET,))
def test_null_name_read_is_forwarded_and_rejection_is_hal_failure(component, api):
    key = compat._read_key(api)
    cmd = compat.build_command(component, api, json.dumps({key: None}))
    assert "--api=getParameters" in _args(cmd)
    assert _json_arg(cmd) == {"params": [{"name": None}]}
    adapted = compat.adapt_response(api, REJECTION, request={key: None})
    assert adapted["output"] == "status: -1\nerror: HAL operation failed\n"
    assert adapted["returncode"] == 1
    assert "NULL" in adapted["compat_reason"]
    # A string name never qualifies: the same reply stays untouched.
    assert compat.adapt_response(api, REJECTION, request={key: "Device.Services.X"}) is REJECTION
    assert compat.adapt_response(api, REJECTION) is REJECTION


@pytest.mark.parametrize("request_", [
    {"callback": None, "event_name": "Device.Services.VoiceService.1.X_RDK_Firewall_Rule_Data",
     "event_notification_type": "onChange"},
    {"callback": "ENABLE", "event_name": None, "event_notification_type": "onChange"},
    {"callback": "ENABLE", "event_name": "Device.Services.VoiceService.1.X_RDK_Firewall_Rule_Data",
     "event_notification_type": "bogus"},
])
def test_event_subscribe_parameter_rejection_is_hal_failure(request_):
    adapted = compat.adapt_response(compat.LEGACY_EVENT_SUBSCRIBE, SUBSCRIBE_REJECTION,
                                    request=request_)
    assert adapted["output"] == "status: -1\nerror: HAL operation failed\n"
    assert adapted["returncode"] == 1
    good = {"callback": "ENABLE", "event_notification_type": "onChange",
            "event_name": "Device.Services.VoiceService.1.X_RDK_Firewall_Rule_Data"}
    assert compat.adapt_response(compat.LEGACY_EVENT_SUBSCRIBE, SUBSCRIBE_REJECTION,
                                 request=good) is SUBSCRIBE_REJECTION


def test_firewall_recorder_cases_are_runnable_and_preserve_inputs(component):
    cases = [case for case in CASES if case.api == compat.LEGACY_FIREWALL_CB]
    assert len(cases) == 4
    assert [(case.category, case.case_id) for case in cases] == [
        ("valid", 1), ("valid", 2), ("invalid", 1), ("invalid", 2),
    ]
    for case in cases:
        assert not case.reason
        assert case.expected == 0
        kwargs = _request_kwargs(case.api, case.parameters)
        command = compat.build_command(component, case.api, kwargs["parameters_json"])
        assert _json_arg(command) == case.parameters
    message = cases[0].parameters["msg"]
    assert json.loads(message) == {"recorder_probe": 'quoted "value" and \\path'}
    assert cases[0].parameters["len"] == len(message.encode("utf-8"))


@pytest.mark.parametrize("case", [
    case for case in CASES if case.api == compat.LEGACY_FIREWALL_CB
])
def test_firewall_recorder_snapshot_assertions(case):
    message, length = case.parameters["msg"], case.parameters["len"]
    recorded = message[:length] if message is not None and length > 0 else ""
    result = {"output": f"status: 0\nevents: 7\nlast_msg: {recorded}\n",
              "returncode": 0}
    _check_firewall_recording(result, case.parameters)
    with pytest.raises(AssertionError):
        _check_firewall_recording(
            {**result, "output": "status: 0\nevents: 7\nlast_msg: corrupted\n"},
            case.parameters)
    with pytest.raises(AssertionError):
        _check_firewall_recording(
            {**result, "output": f"status: 0\nevents: 0\nlast_msg: {recorded}\n"},
            case.parameters)


@pytest.mark.parametrize("request_", [{"msg": None, "len": 0},
                                      {"msg": "not-json", "len": 8},
                                      {"msg": "{}", "len": -1}])
def test_firewall_callback_is_translated_to_firewall_rule_data(component, request_):
    cmd = compat.build_command(component, compat.LEGACY_FIREWALL_CB, json.dumps(request_))
    assert "--api=firewallRuleData" in _args(cmd)
    assert _json_arg(cmd) == request_
    result = {"output": "status: 0\nevents: 1\nlast_msg: \n", "returncode": 0}
    assert compat.adapt_response(compat.LEGACY_FIREWALL_CB, result, request=request_) is result
    assert compat.LEGACY_FIREWALL_CB in expand_aliases({"firewallRuleData"}, compat.API_ALIASES)


@pytest.mark.parametrize("request_", [{"msg": 5, "len": 0}, {"msg": "x"},
                                      {"msg": "x", "len": "8"}, {"msg": "x", "len": True}])
def test_firewall_callback_rejects_unrepresentable_shapes(component, request_):
    with pytest.raises(compat.UnsupportedByDeployedVL):
        compat.build_command(component, compat.LEGACY_FIREWALL_CB, json.dumps(request_))


@pytest.mark.parametrize("request_", [
    {"callback": "DISABLE", "event_name": "Device.Services.VoiceService.1.X_RDK_Firewall_Rule_Data",
     "event_notification_type": "onChange"},
    {"callback": "ENABLE", "event_name": 7, "event_notification_type": "onChange"},
    {"callback": "ENABLE", "event_name": "Device.Services.VoiceService.1.X_RDK_Firewall_Rule_Data"},
])
def test_untranslatable_event_subscribe_raises(component, request_):
    with pytest.raises(compat.UnsupportedByDeployedVL):
        compat.build_command(component, compat.LEGACY_EVENT_SUBSCRIBE, parameters=request_)


@pytest.mark.parametrize("request_, payload", [
    ({"callback": "NULL", "event_name": "Device.Services.VoiceService.1.X_RDK_Firewall_Rule_Data",
      "event_notification_type": "onChange"},
     {"name": "Device.Services.VoiceService.1.X_RDK_Firewall_Rule_Data",
      "notificationType": "onChange", "callback": None}),
    ({"callback": "ENABLE", "event_name": None, "event_notification_type": "onChange"},
     {"name": None, "notificationType": "onChange"}),
    ({"callback": "ENABLE", "event_name": "Device.Services.VoiceService.1.X_RDK_Firewall_Rule_Data",
      "event_notification_type": "invalid"},
     {"name": "Device.Services.VoiceService.1.X_RDK_Firewall_Rule_Data",
      "notificationType": "invalid"}),
])
def test_rejectable_event_subscribe_is_forwarded_to_the_vl(component, request_, payload):
    """NULL callback/name and unknown notification types reach subscribeEvent so
    the dispatcher answers status -1 instead of the host skipping the case."""
    cmd = compat.build_command(component, compat.LEGACY_EVENT_SUBSCRIBE, parameters=request_)
    args = _args(cmd)
    assert "--api=subscribeEvent" in args
    sent = next(a for a in args if a.startswith("--json="))[len("--json="):]
    assert json.loads(sent) == payload


_FIREWALL = "Device.Services.VoiceService.1.X_RDK_Firewall_Rule_Data"


def test_send_json_request_alias_follows_getparameters():
    assert compat.LEGACY_SEND_JSON in expand_aliases({"getParameters"}, compat.API_ALIASES)
    assert compat.LEGACY_SEND_JSON not in expand_aliases({"init"}, compat.API_ALIASES)


def test_send_json_getparameters_is_translated(component):
    request_ = {"action": "getParameters", "name": _FIREWALL, "type": None, "value": None}
    cmd = compat.build_command(component, compat.LEGACY_SEND_JSON, json.dumps(request_))
    assert "--api=getParameters" in _args(cmd)
    assert _json_arg(cmd) == {"params": [{"name": _FIREWALL}]}


def test_send_json_getschema_is_argumentless(component, monkeypatch):
    monkeypatch.setitem(component.options, "deployed_apis", frozenset({"getSchema"}))
    request_ = {"action": "getSchema", "name": _FIREWALL, "type": None, "value": None}
    cmd = compat.build_command(component, compat.LEGACY_SEND_JSON, parameters=request_)
    assert "--api=getSchema" in _args(cmd)
    assert not any(arg.startswith("--json") for arg in _args(cmd))


def test_send_json_action_absent_on_deployed_vl_raises(component, monkeypatch):
    monkeypatch.setitem(component.options, "deployed_apis",
                        frozenset({"getParameters", "getSchema"}))
    with pytest.raises(compat.UnsupportedByDeployedVL):
        compat.build_command(component, compat.LEGACY_SEND_JSON,
                             parameters={"action": "getActiveSubscriptions", "name": _FIREWALL})


@pytest.mark.parametrize("request_", [
    {"action": None, "name": None, "type": None, "value": None},
    {},
    {"action": "unknownAction"},
    {"action": "setParameters", "name": _FIREWALL, "type": None, "value": None},
    {"action": "subscribeEvent", "name": _FIREWALL, "type": None, "value": None},
    {"action": "getParameters", "name": None},
    {"action": "getParameters", "name": _FIREWALL, "type": "string", "value": "x"},
])
def test_untranslatable_send_json_raises(component, request_):
    with pytest.raises(compat.UnsupportedByDeployedVL):
        compat.build_command(component, compat.LEGACY_SEND_JSON, parameters=request_)
    with pytest.raises(compat.UnsupportedByDeployedVL):
        compat.build_command(component, compat.LEGACY_SEND_JSON, parameters=request_,
                             output_pointer="NULL")


def test_send_json_validated_reply_is_left_untouched():
    reply = {"action": "getParametersResponse",
             "params": [{"name": _FIREWALL, "type": "string", "value": ""}]}
    result = {"output": "status: 0\n" + json.dumps(reply) + "\n", "returncode": 0}
    assert compat.adapt_response(
        compat.LEGACY_SEND_JSON, result,
        request={"action": "getParameters", "name": _FIREWALL}) is result


@pytest.mark.parametrize("reply", [
    {"action": "result", "Result": {"Status": "Failure"}},
    {"action": "getParametersResponse", "error": "no such parameter"},
])
def test_send_json_failed_reply_is_negative(reply):
    result = {"output": "status: 0\n" + json.dumps(reply) + "\n", "returncode": 0}
    adapted = compat.adapt_response(
        compat.LEGACY_SEND_JSON, result,
        request={"action": "getParameters", "name": _FIREWALL})
    assert adapted["output"] == "status: -1\nerror: HAL operation failed\n"
    assert adapted["returncode"] == 1


@pytest.mark.parametrize("params", [
    [], None, {}, [None],
    [{"name": _FIREWALL, "type": "string", "value": ""}] * 2,
    [{"name": _FIREWALL + ".wrong", "type": "string", "value": ""}],
    [{"name": _FIREWALL, "value": ""}],
    [{"name": _FIREWALL, "type": "string"}],
    [{"name": _FIREWALL, "type": "string", "value": None}],
    [{"name": _FIREWALL, "type": "string", "value": {}}],
    [{"name": _FIREWALL, "type": "boolean", "value": "false"}],
    [{"name": _FIREWALL, "type": "int", "value": True}],
    [{"name": _FIREWALL, "type": "int", "value": 2147483648}],
    [{"name": _FIREWALL, "type": "unsignedInt", "value": -1}],
    [{"name": _FIREWALL, "type": "unsignedInt", "value": 4294967296}],
    [{"name": _FIREWALL, "type": "unknown", "value": ""}],
])
def test_generic_json_read_rejects_invalid_entries(params):
    reply = {"action": "getParametersResponse", "params": params}
    result = {"output": "status: 0\n" + json.dumps(reply), "returncode": 0}
    adapted = compat.adapt_response(
        compat.LEGACY_SEND_JSON, result,
        request={"action": "getParameters", "name": _FIREWALL})
    assert adapted["returncode"] == 1
    assert adapted["output"] == "status: -1\nerror: invalid JSON HAL response\n"
    assert adapted["raw_output"] == result["output"]
    assert adapted["compat_reason"]
    with pytest.raises(AssertionError):
        _check(adapted, -1)  # Malformed responses are not expected HAL rejection.


@pytest.mark.parametrize("kind,value", [
    ("boolean", False), ("int", -2147483648), ("int", 2147483647),
    ("unsignedInt", 0), ("unsignedInt", 4294967295), ("string", ""),
])
def test_generic_json_read_accepts_typed_scalars(kind, value):
    request = {"action": "getParameters", "name": _FIREWALL, "type": kind}
    reply = {"action": "getParametersResponse",
             "params": [{"name": _FIREWALL, "type": kind, "value": value}]}
    result = {"output": "status: 0\n" + json.dumps(reply), "returncode": 0}
    assert compat.adapt_response(compat.LEGACY_SEND_JSON, result, request=request) is result
    request["type"] = "boolean" if kind != "boolean" else "string"
    assert compat.adapt_response(
        compat.LEGACY_SEND_JSON, result, request=request)["returncode"] == 1


@pytest.mark.parametrize("operation,reply,valid", [
    ("getSchema", {"action": "getSchemaResponse",
                   "SchemaInfo": {"FilePath": "/etc/voice/schema.json"}}, True),
    ("getSchema", {"action": "getSchemaResponse"}, False),
    ("getSchema", {"action": "getSchemaResponse", "SchemaInfo": []}, False),
    ("getSchema", {"action": "getSchemaResponse", "SchemaInfo": {"FilePath": ""}}, False),
    ("getSchema", {"action": "result", "Result": {"Status": "Success"}}, False),
    ("getParameters", {"action": "result", "Result": {"Status": "Success"}}, False),
    ("getParameters", {"Result": {"Status": "Failure"}}, False),
    ("getParameters", {"action": "getSchemaResponse", "Result": {"Status": "Failure"}}, False),
    ("getParameters", {"action": "getParametersResponse", "Result": {"Status": True}}, False),
    ("getParameters", {}, False),
    ("setParameters", {"action": "result", "Result": {"Status": "Success"}}, True),
    ("setParameters", {"action": "result"}, False),
    ("setParameters", {"action": "result", "Result": {"Status": True}}, False),
    ("setParameters", {"action": "getParametersResponse", "params": []}, False),
    ("setParameters", {"Result": {"Status": "Success"}}, False),
])
def test_generic_json_reply_requires_matching_action_and_payload(operation, reply, valid):
    result = {"output": "status: 0\n" + json.dumps(reply), "returncode": 0}
    adapted = compat.adapt_response(
        compat.LEGACY_SEND_JSON, result, request={"action": operation, "name": _FIREWALL})
    if valid:
        assert adapted is result
    else:
        assert adapted["returncode"] == 1
        assert "invalid JSON HAL response" in adapted["output"]


@pytest.mark.parametrize("output", ["status: 0\n", "status: 0\n{bad}", "status: 0\n[]"])
def test_generic_json_success_requires_decodable_object(output):
    result = {"output": output, "returncode": 0}
    adapted = compat.adapt_response(
        compat.LEGACY_SEND_JSON, result, request={"action": "getSchema"})
    assert adapted["returncode"] == 1
    assert adapted["raw_output"] == output


@pytest.mark.parametrize("returncode,status", [(1, 0), (0, -1), (1, -1)])
def test_generic_json_preserves_cli_failures(returncode, status):
    result = {"output": f"status: {status}\n" + json.dumps({
        "action": "result", "Result": {"Status": "Success"}}), "returncode": returncode}
    assert compat.adapt_response(
        compat.LEGACY_SEND_JSON, result, request={"action": "setParameters"}) is result


@pytest.mark.parametrize("request_", [None, {}, {"action": "unknown"}])
def test_generic_json_reply_requires_request_context(request_):
    result = {"output": 'status: 0\n{"action":"result","Result":{"Status":"Success"}}',
              "returncode": 0}
    adapted = compat.adapt_response(compat.LEGACY_SEND_JSON, result, request=request_)
    assert adapted["returncode"] == 1
    assert "invalid JSON HAL response" in adapted["output"]


def test_generic_json_read_checks_schema_type(monkeypatch):
    from types import SimpleNamespace
    module = sys.modules[__name__]
    name = PREFIX + "Alias"
    case = SimpleNamespace(parameters={"action": "getParameters", "name": name})
    monkeypatch.setattr(module, "INVENTORY", [{"name": "Alias", "type": "string"}])
    monkeypatch.setattr(module, "run", lambda *args, **kwargs: {
        "returncode": 0, "output": "status: 0\n" + json.dumps({
            "action": "getParametersResponse",
            "params": [{"name": name, "type": "boolean", "value": True}]})})
    with pytest.raises(AssertionError, match="type differs from schema"):
        _run_json_case(None, case, 0)


def test_telcovoice_autotools_dml_defaults_on_and_is_feature_gated():
    """Default builds include DML; explicit reduced builds omit its handlers."""
    source = _host_source("configure.ac")
    assert "AC_ARG_ENABLE([dml]" in source
    assert "[], [enable_dml=yes])" in source
    assert "AS_HELP_STRING([--disable-dml]" in source
    assert "AS_CASE([$enable_dml], [yes|no]" in source
    assert 'AS_IF([test "$enable_dml" = yes]' in source
    assert "TELCOVOICE_SERVER_DEFINITIONS=-DTELCOVOICE_VL_WITH_DML" in source
    dispatcher = _host_source("dispatcher/src/telcovoicehal_apis.c")
    registry = dispatcher.split("static const struct api_entry api_entries[] = {", 1)[1]
    dml_entries = registry.split("#ifdef TELCOVOICE_VL_WITH_DML", 1)[1].split("#endif", 1)[0]
    for name in ("addCallCtrlOutMap", "addCallCtrlNumberingPlan", "setLinkUp"):
        assert f'{{"{name}", call_{name}}}' in dml_entries
    assert "TelcoVoiceMgrHal_SetLinkUp((ULONG)number" in dispatcher


def test_telcovoice_autotools_requires_real_dml_dependencies():
    """Source-level guard: DML remains linked to the real SDK, not a stub."""
    source = _host_source("configure.ac")
    for dependency in (
        "telcovoicemgr_dml_hal.h", "vts_find_library telcovoicemgr_hal",
        "vts_find_library ccsp_common",
    ):
        assert dependency in source
    assert "AC_MSG_ERROR([--enable-dml requires" in source
    for dependency in ("TELCOVOICE_DML_HAL_LIBRARY", "TELCOVOICE_CCSP_COMMON_LIBRARY"):
        assert f'vts_require_library "${dependency}" {dependency}' in source
        assert f'vts_quote "${dependency}"' in source
    makefile = _host_source("Makefile.am")
    assert "dispatcher/src/telcovoicehal_apis.c" in makefile
    assert "$(TELCOVOICE_CPPFLAGS)" in makefile
    assert "-DVL_SERVER $(TELCOVOICE_SERVER_DEFINITIONS)" in makefile
    assert "libtelcovoice_transport.a $(TELCOVOICE_LIBS) -pthread" in makefile


def test_telcovoice_dispatcher_registry_has_one_handler_per_api():
    source = _host_source("dispatcher/src/telcovoicehal_apis.c")
    registry = source.split("static const struct api_entry api_entries[] = {", 1)[1].split("};", 1)[0]
    entries = re.findall(r'\{"(\w+)", (call_\w+)\}', registry)
    expected = {
        "init", "initData", "terminate", "getParameters", "setParameters",
        "getSchema", "subscribeEvent", "getEvents", "clearEvents",
        "firewallRuleData", "nullOutput", "delParam", "addCallCtrlOutMap",
        "addCallCtrlNumberingPlan", "setLinkUp",
    }
    assert {name for name, _ in entries} == expected
    assert len(entries) == len(expected)
    assert len({handler for _, handler in entries}) == len(expected)
    for name, handler in entries:
        assert handler == f"call_{name}"
        assert source.count(f"static int {handler}(") == 1
    dispatch = source.split("static int dispatch(", 1)[1].split(
        "int telcovoicehal_dispatch_json(", 1)[0]
    assert "api_entries[i].call(args, out, cap)" in dispatch
    assert "else if" not in dispatch
    assert "rc = dispatch(request, args, out, cap);" in source
    assert "rc = dispatch(api, args, out, cap);" in source
    listing = source.split("static int list_apis(", 1)[1].split("static int dispatch(", 1)[0]
    assert "api_entries[i].name" in listing
    assert "return list_apis(out, cap);" in source


@pytest.mark.parametrize("api, request_action, reply_action, writing", [
    ("getParameters", "getParameters", "getParametersResponse", 0),
    ("setParameters", "setParameters", "result", 1),
])
def test_telcovoice_parameter_handlers_validate_before_transport(
        api, request_action, reply_action, writing):
    source = _host_source("dispatcher/src/telcovoicehal_apis.c")
    handler = source.split(f"static int call_{api}(", 1)[1].split("\nstatic int ", 1)[0]
    assert f"!valid_params(params, {writing})" in handler
    invocation = f'request_reply("{request_action}", "{reply_action}"'
    assert invocation in handler
    assert handler.index("!valid_params") < handler.index(invocation)
    assert "if (reply) json_object_put(reply);" in handler


@pytest.mark.parametrize("api, sdk_function, list_type", [
    ("addCallCtrlOutMap", "TelcoVoiceMgrHal_AddCallCtrlOutMap",
     "DML_CALLCONTROL_OUTGOINGMAP_LIST_T"),
    ("addCallCtrlNumberingPlan", "TelcoVoiceMgrHal_AddCallCtrlNumberingPlan",
     "DML_CALLCONTROL_NUMBERINGPLAN_LIST_T"),
])
def test_telcovoice_list_builder_handlers_call_their_own_sdk_function(api, sdk_function, list_type):
    source = _host_source("dispatcher/src/telcovoicehal_apis.c")
    handler = source.split(f"static int call_{api}(", 1)[1].split("\n}", 1)[0]
    assert f"{list_type} list;" in handler
    assert f"handle = {sdk_function}(" in handler
    assert "list_builder_args(args," in handler
    assert "list_builder_result(handle, instance, out, cap)" in handler


@pytest.fixture(scope="module")
def get_parameters_dispatcher_host(tmp_path_factory):
    """Exercise production validation without an SDK, network, or DUT."""
    source = _host_source("dispatcher/src/telcovoicehal_apis.c")
    sections = []
    for start, end in (
        ("static int message(", "\nstatic int invalid("),
        ("static const char *string_field(", "\nstatic void record_event("),
        ("static int read_reply_failure(", "\nstatic int call_setParameters("),
    ):
        sections.append(start + source.split(start, 1)[1].split(end, 1)[0])
    harness = r"""
#include <assert.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
enum { VL_OK, VL_INVALID_REQUEST, VL_HAL_ERROR };
enum { json_type_null, json_type_boolean, json_type_int, json_type_double,
       json_type_string, json_type_object, json_type_array };
#define JSON_C_TO_STRING_PLAIN 0
typedef struct json_object {
    int type;
    size_t count;
    const char *text;
    const char *keys[5];
    struct json_object *items[5];
} json_object;
static int json_object_is_type(json_object *o, int t) { return o && o->type == t; }
static int json_object_object_length(json_object *o) { return (int)o->count; }
static int json_object_object_get_ex(json_object *o, const char *k, json_object **v)
{
    if (!o || o->type != json_type_object) return 0;
    for (size_t i = 0; i < o->count; ++i)
        if (!strcmp(o->keys[i], k)) { *v = o->items[i]; return 1; }
    return 0;
}
static const char *json_object_get_string(json_object *o) { return o->text; }
static int json_object_get_string_len(json_object *o) { return (int)strlen(o->text); }
static size_t json_object_array_length(json_object *o) { return o->count; }
static json_object *json_object_array_get_idx(json_object *o, size_t i)
{ assert(i < o->count); return o->items[i]; }
static const char *json_object_to_json_string_ext(json_object *o, int flags)
{ (void)flags; return o->text; }
static int released, sent, exchange_rc, request_valid = 1;
static json_object *mock_reply;
static void json_object_put(json_object *o) { assert(o == mock_reply); ++released; }
static int valid_params(json_object *p, int writing)
{ assert(p && !writing); return request_valid; }
static int request_reply(const char *action, const char *expected, json_object *p,
                         json_object **reply, char *out, size_t cap)
{
    assert(!strcmp(action, "getParameters"));
    assert(!strcmp(expected, "getParametersResponse"));
    assert(p->count);
    ++sent;
    *reply = mock_reply;
    if (exchange_rc) snprintf(out, cap, "original transport/vendor failure");
    return exchange_rc;
}
"""
    main = r"""
int main(int argc, char **argv)
{
    assert(argc == 4);
    int scenario = atoi(argv[1]);
    json_object a = {.type=json_type_string, .text="Device.Services.Test.A"};
    json_object b = {.type=json_type_string, .text="Device.Services.Test.B"};
    json_object subtree = {.type=json_type_string, .text="Device.Services.Test."};
    json_object other = {.type=json_type_string, .text="Device.Services.TestOther.A"};
    json_object value = {.type=json_type_boolean, .text="false"};
    json_object qa = {.type=json_type_object, .count=1, .keys={"name"}, .items={&a}};
    json_object qb = {.type=json_type_object, .count=1, .keys={"name"}, .items={&b}};
    json_object requests = {.type=json_type_array, .count=1, .items={&qa}};
    json_object args = {.type=json_type_object, .count=1,
                       .keys={"params"}, .items={&requests}};
    json_object ea = {.type=json_type_object, .count=2,
                     .keys={"name", "value"}, .items={&a, &value}};
    json_object eb = {.type=json_type_object, .count=2,
                     .keys={"name", "value"}, .items={&b, &value}};
    json_object params = {.type=json_type_array, .count=1, .items={&ea}};
    json_object reply = {.type=json_type_object, .count=1,
                        .keys={"params"}, .items={&params},
                        .text="sensitive reply"};
    mock_reply = &reply;
    switch (scenario) {
    case 0: break;
    case 1: value.type = json_type_int; value.text = "0"; break;
    case 2: value.type = json_type_string; value.text = ""; break;
    case 3: params.count = 0; break;
    case 4: reply.count = 0; break;
    case 5: params.type = json_type_object; break;
    case 6: ea.items[0] = &b; break;
    case 7: params.count = 2; params.items[1] = &ea; break;
    case 8: ea.count = 1; break;
    case 9: ea.items[1] = NULL; break;
    case 10: value.type = json_type_null; break;
    case 11: value.type = json_type_object; break;
    case 12: value.type = json_type_array; break;
    case 13: ea.count = 3; ea.keys[2] = "error"; ea.items[2] = &value; break;
    case 14: reply.count = 2; reply.keys[1] = "Fault"; reply.items[1] = &value; break;
    case 15: requests.count = 2; requests.items[1] = &qb; break;
    case 16:
        requests.count = 2; requests.items[1] = &qb;
        params.count = 2; params.items[0] = &eb; params.items[1] = &ea; break;
    case 17: qa.items[0] = &subtree; params.count = 2; params.items[1] = &eb; break;
    case 18: qa.items[0] = &subtree; params.count = 0; break;
    case 19: qa.items[0] = &subtree; requests.count = 2; requests.items[1] = &qb; break;
    case 20: exchange_rc = VL_HAL_ERROR; break;
    case 21: exchange_rc = VL_HAL_ERROR; mock_reply = NULL; break;
    case 22: params.items[0] = &value; break;
    case 23: ea.keys[0] = "other"; break;
    case 24: ea.items[0] = &value; break;
    case 25: mock_reply = NULL; break;
    case 26: reply.type = json_type_array; break;
    case 27: qa.items[0] = &subtree; ea.items[0] = &other; break;
    case 28: request_valid = 0; break;
    case 29: params.count = 0; break;
    case 30: reply.items[0] = NULL; break;
    case 31: value.type = json_type_double; value.text = "1.5"; break;
    case 32: params.items[0] = NULL; break;
    case 33: ea.count = 3; ea.keys[2] = "Fault"; ea.items[2] = NULL; break;
    default: assert(0);
    }
    char out[1025];
    memset(out, 'Q', sizeof out);
    size_t cap = scenario == 29 ? 48 : sizeof out - 1;
    int rc = call_getParameters(&args, out, cap);
    assert(rc == atoi(argv[2]));
    assert(out[cap] == 'Q');
    assert(memchr(out, '\0', cap));
    assert(strstr(out, argv[3]));
    assert(sent == (request_valid ? 1 : 0));
    assert(released == (request_valid && mock_reply ? 1 : 0));
    if (rc == VL_OK) {
        char expected[1024];
        snprintf(expected, sizeof expected, "status: 0\n%s\n", reply.text);
        assert(!strcmp(out, expected));
    } else if (exchange_rc) {
        assert(!strcmp(out, "original transport/vendor failure"));
    } else {
        assert(!strstr(out, "sensitive reply"));
        assert(!strstr(out, "false"));
    }
    puts(out);
    return 0;
}
"""
    directory = tmp_path_factory.mktemp("get-parameters-dispatcher")
    c_file = directory / "read_validation.c"
    executable = directory / "read_validation"
    c_file.write_text(harness + "\n".join(sections) + main)
    _run_host_compiler(["cc", "-std=c99", "-Wall", "-Wextra", "-Werror",
                        str(c_file), "-o", str(executable)])
    return executable


@pytest.mark.parametrize("scenario, code, diagnostic", [
    (0, 0, "status: 0"), (1, 0, "status: 0"), (2, 0, "status: 0"),
    (3, 2, "requested parameter absent"), (4, 2, "params is missing"),
    (5, 2, "not an array"), (6, 2, "unrequested name"),
    (7, 2, "duplicate parameter"), (8, 2, "no non-null scalar value"),
    (9, 2, "no non-null scalar value"), (10, 2, "no non-null scalar value"),
    (11, 2, "no non-null scalar value"), (12, 2, "no non-null scalar value"),
    (13, 2, "parameter carries an explicit fault"),
    (14, 2, "HAL reply carries an explicit fault"),
    (15, 2, "requested: Device.Services.Test.B"),
    (16, 0, "status: 0"), (17, 0, "status: 0"), (18, 0, "status: 0"),
    (19, 2, "requested: Device.Services.Test.B"),
    (20, 2, "original transport/vendor failure"),
    (21, 2, "original transport/vendor failure"),
    (22, 2, "no valid name"), (23, 2, "no valid name"),
    (24, 2, "no valid name"), (25, 2, "reply is not an object"),
    (26, 2, "reply is not an object"), (27, 2, "unrequested name"),
    (28, 1, "invalid params array"), (29, 2, "response too large"),
    (30, 2, "not an array"), (31, 0, "status: 0"), (32, 2, "no valid name"),
    (33, 2, "parameter carries an explicit fault"),
])
def test_get_parameters_dispatcher_validation_compiled(
        get_parameters_dispatcher_host, scenario, code, diagnostic):
    result = subprocess.run(
        [str(get_parameters_dispatcher_host), str(scenario), str(code), diagnostic],
        capture_output=True, text=True, timeout=10)
    assert result.returncode == 0, result.stdout + result.stderr
    assert diagnostic in result.stdout


def test_list_builder_dispatcher_null_boundary_compiled(tmp_path):
    """Exercise actual handlers without the SDK, transport, persistence or DUT."""
    source = _host_source("dispatcher/src/telcovoicehal_apis.c")
    message_source = "static int message(" + source.split(
        "static int message(", 1)[1].split("\nstatic int invalid(", 1)[0]
    handlers = "static int live_flag(" + source.split(
        "static int live_flag(", 1)[1].split("\nstatic int call_setLinkUp(", 1)[0]
    harness = r"""
#include <assert.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
enum { VL_OK, VL_INVALID_REQUEST, VL_HAL_ERROR };
enum { json_type_null, json_type_boolean };
typedef struct { int flags[3]; int type; } json_object;
static int json_object_object_length(json_object *obj) { (void)obj; return 3; }
static int json_object_object_get_ex(json_object *obj, const char *key, json_object **v)
{
    static json_object value;
    int index = !strcmp(key, "service") ? 0 : !strcmp(key, "instance") ? 1 : 2;
    value.type = obj->flags[index] ? json_type_boolean : json_type_null;
    *v = &value;
    return 1;
}
static int json_object_is_type(json_object *v, int type) { return v->type == type; }
static int json_object_get_boolean(json_object *v) { (void)v; return 1; }
typedef void *ANSC_HANDLE;
typedef unsigned long ULONG;
typedef struct { int unused; } TELCOVOICEMGR_DML_VOICESERVICE;
typedef struct { int unused; } DML_CALLCONTROL_OUTGOINGMAP_LIST_T;
typedef struct { int unused; } DML_CALLCONTROL_NUMBERINGPLAN_LIST_T;
static int calls[2], fail_native;
static ANSC_HANDLE native_call(int index, void *service, ULONG *instance, void *list)
{
    assert(service && instance && list);
    ++calls[index];
    *instance = 42;
    return fail_native ? NULL : malloc(1);
}
static ANSC_HANDLE TelcoVoiceMgrHal_AddCallCtrlOutMap(void *s, ULONG *i, void *l)
{ return native_call(0, s, i, l); }
static ANSC_HANDLE TelcoVoiceMgrHal_AddCallCtrlNumberingPlan(void *s, ULONG *i, void *l)
{ return native_call(1, s, i, l); }
#define AnscFreeMemory free
"""
    main = r"""
int main(void)
{
    int (*handlers[])(json_object *, char *, size_t) = {
        call_addCallCtrlOutMap, call_addCallCtrlNumberingPlan
    };
    for (int h = 0; h < 2; ++h) {
        for (int mask = 0; mask < 8; ++mask) {
            json_object args = {{mask & 1, mask & 2, mask & 4}, 0};
            char out[512];
            calls[0] = calls[1] = 0;
            int rc = handlers[h](&args, out, sizeof out);
            if (mask != 7) {
                assert(rc == VL_INVALID_REQUEST);
                assert(!strcmp(out, "status: -1\nerror: dispatcher rejected NULL argument\n"
                                    "reason: native API not called\n"));
                assert(calls[0] == 0 && calls[1] == 0);
            } else {
                assert(rc == VL_OK);
                assert(strstr(out, "status: 0\ninstance: 42\n"));
                assert(calls[h] == 1 && calls[1-h] == 0);
                fail_native = 1;
                assert(handlers[h](&args, out, sizeof out) == VL_HAL_ERROR);
                assert(strstr(out, "error: HAL operation failed\n"));
                assert(calls[h] == 2 && calls[1-h] == 0);
                fail_native = 0;
            }
        }
    }
    return 0;
}
"""
    c_file = tmp_path / "list_builder_boundary.c"
    executable = tmp_path / "list_builder_boundary"
    c_file.write_text(harness + message_source + handlers + main)
    _run_host_compiler(["cc", "-std=c99", "-Wall", "-Wextra", "-Werror",
                        str(c_file), "-o", str(executable)])
    result = subprocess.run([str(executable)], capture_output=True, text=True, timeout=10)
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize("label", ["NULL-service", "NULL-instance", "NULL-list"])
@pytest.mark.parametrize("error, reason, accepted", [
    ("dispatcher rejected NULL argument", "native API not called", True),
    ("HAL operation failed", "native API not called", False),
    ("dispatcher rejected NULL argument", "connection reset", False),
])
def test_list_builder_null_assertions_distinguish_dispatcher(label, error, reason, accepted):
    from types import SimpleNamespace
    result = {"output": f"status: -1\nerror: {error}\nreason: {reason}\n", "returncode": 1}
    case = SimpleNamespace(label=label)
    if accepted:
        _check_list_builder(result, case, -1)
    else:
        with pytest.raises(AssertionError):
            _check_list_builder(result, case, -1)


def test_telcovoice_delete_probe_preserves_exchange_diagnostics():
    source = _host_source("dispatcher/src/telcovoicehal_apis.c")
    handler = source.split("static int call_delParam(", 1)[1].split("\n}", 1)[0]
    assert 'request_reply("getParameters", "getParametersResponse"' in handler
    assert "if (rc == VL_OK)" in handler
    assert "object was left untouched" in handler
    assert "object not found by" not in handler


# --- Response validation regressions -------------------------------------
# Guard rails that adapt_response never turns a CLI/HAL failure into a pass.

def _smoke_case_fixtures():
    from types import SimpleNamespace
    cases = []
    for api in sorted(CALL_LOG_APIS):
        key = "ParamName" if api == "TelcoVoiceMgrHal_GetCallLogData" else "param_name"
        for index, suffix in enumerate(("First", "Second"), 1):
            name = PREFIX + "CallLog.1.Session.1." + suffix
            cases.append(SimpleNamespace(
                api=api, category="valid", parameters={key: name}, expected=0,
                case_id=index, source="dynamic", reason="", label=name, kind="call"))
        cases.append(SimpleNamespace(
            api=api, category="invalid", parameters={}, expected=-1,
            case_id=1, source="dynamic", reason="", label="NULL-name", kind="call"))
    return tuple(cases)


@pytest.mark.parametrize("raw", [
    "", "not-json", "null", "{}", "[]", '[""]', "[1]",
    '["Unknown.Path"]', '["duplicate", "duplicate"]',
])
def test_call_log_smoke_rejects_invalid_configuration(raw):
    with pytest.raises(ValueError):
        _call_log_smoke_parameters(raw, _smoke_case_fixtures())


def test_call_log_smoke_requires_path_in_both_api_profiles():
    cases = _smoke_case_fixtures()
    name = PREFIX + "CallLog.1.Session.1.First"
    with pytest.raises(ValueError, match="not positive schema/profile cases"):
        _call_log_smoke_parameters(json.dumps([name]), cases[:3])


@pytest.mark.parametrize("smoke", [False, True])
def test_call_log_smoke_selection_keeps_negatives_and_labels_scope(monkeypatch, smoke):
    module = sys.modules[__name__]
    cases = _smoke_case_fixtures()
    name = PREFIX + "CallLog.1.Session.1.First"
    selected = _call_log_smoke_parameters(json.dumps([name]) if smoke else None, cases)
    monkeypatch.setattr(module, "CASES", cases)
    monkeypatch.setattr(module, "CALL_LOG_SMOKE_PARAMETERS", selected)
    params = list(_params())
    assert len(params) == (4 if smoke else 6)
    assert sum(p.values[0].category == "invalid" for p in params) == 2
    assert all(p.id.startswith("call-log-smoke-") == smoke for p in params)
    assert all(not any(mark.name == "skip" for mark in p.marks) for p in params)
    if smoke:
        assert all(
            name in p.values[0].parameters.values()
            for p in params if p.values[0].category == "valid")


def test_call_log_smoke_uses_exact_path_without_discovery(monkeypatch):
    module = sys.modules[__name__]
    case = _smoke_case_fixtures()[0]
    name = next(iter(case.parameters.values()))
    monkeypatch.setattr(module, "CALL_LOG_SMOKE_PARAMETERS", frozenset([name]))
    monkeypatch.setattr(module, "OPTIONS", {})

    def unexpected_run(*args, **kwargs):
        pytest.fail("Smoke preparation must not discover or substitute session indexes")

    monkeypatch.setattr(module, "run", unexpected_run)
    result = _require_call_log_session(object(), case, 0)
    assert result == case.parameters
    assert result is not case.parameters
    monkeypatch.setattr(module, "OPTIONS", {"call_log_parameters": {case.api: name}})
    with pytest.raises(AssertionError, match="overrides"):
        _require_call_log_session(object(), case, 0)
    monkeypatch.setattr(module, "OPTIONS", {})
    monkeypatch.setattr(module, "CALL_LOG_SMOKE_PARAMETERS", frozenset())
    with pytest.raises(AssertionError, match="Unselected"):
        _require_call_log_session(object(), case, 0)


@pytest.mark.parametrize("key", ["ParamName", "param_name"])
@pytest.mark.parametrize("kind, value", [
    ("bool", False), ("int", -1), ("uint", 0), ("string", ""),
])
def test_call_log_final_reply_validates_schema_scalar(monkeypatch, key, kind, value):
    relative = "CallLog.1.Session.1.TestLeaf"
    monkeypatch.setattr(sys.modules[__name__], "INVENTORY",
                        [{"name": relative, "type": kind}])
    name = PREFIX + relative
    raw = json.dumps({"action": "getParametersResponse", "params": [
        {"name": name, "type": TYPED[kind][2], "value": value}]})
    result = {"returncode": 0, "output": "status: 0\n", "raw_output": raw}
    _check_call_log_reply(result, {key: name}, 0)


@pytest.mark.parametrize("fault", [
    "empty", "wrong-name", "wrong-type", "missing-type", "missing-value",
    "null-value", "bool-as-int", "negative-uint", "overflow", "duplicate",
    "missing-json", "wrong-action", "vendor-error", "unknown-schema",
])
def test_call_log_final_reply_rejects_invalid_success(monkeypatch, fault):
    relative = "CallLog.1.Session.1.TestLeaf"
    name = PREFIX + relative
    monkeypatch.setattr(sys.modules[__name__], "INVENTORY",
                        [] if fault == "unknown-schema" else
                        [{"name": relative, "type": "uint"}])
    entry = {"name": name, "type": "unsignedInt", "value": 1}
    document = {"action": "getParametersResponse", "params": [entry]}
    if fault == "empty":
        document["params"] = []
    elif fault == "wrong-name":
        entry["name"] = name + "Other"
    elif fault == "wrong-type":
        entry.update(type="string", value="1")
    elif fault in ("missing-type", "missing-value"):
        entry.pop(fault.removeprefix("missing-"))
    elif fault == "null-value":
        entry["value"] = None
    elif fault == "bool-as-int":
        entry["value"] = True
    elif fault == "negative-uint":
        entry["value"] = -1
    elif fault == "overflow":
        entry["value"] = 2 ** 32
    elif fault == "duplicate":
        document["params"].append(dict(entry))
    elif fault == "wrong-action":
        document["action"] = "getSchemaResponse"
    elif fault == "vendor-error":
        document["error"] = "backend failure"
    raw = "status: 0\n" if fault == "missing-json" else json.dumps(document)
    result = {"returncode": 0, "output": "status: 0\n", "raw_output": raw}
    with pytest.raises(AssertionError):
        _check_call_log_reply(result, {"ParamName": name}, 0)


def test_call_log_negative_reply_keeps_existing_contract():
    _check_call_log_reply(
        {"returncode": 1, "output": "status: -1\nerror: HAL operation failed\n"},
        {}, -1,
    )
    with pytest.raises(AssertionError):
        _check_call_log_reply(
            {"returncode": 0, "output": "status: 0\n"}, {}, -1)


_REGRESSION_APIS = [compat.LEGACY_GET, compat.LEGACY_GET_VOICE_SERVICES, compat.LEGACY_SET]


@pytest.mark.parametrize("api, name_key", [
    ("TelcoVoiceHal_GetCallLogStats", "param_name"),
    ("TelcoVoiceMgrHal_GetCallLogData", "ParamName"),
])
@pytest.mark.parametrize("stage, reason", [
    ("initialization or API preparation", "JSON HAL configuration could not be loaded"),
    ("request creation", "JSON HAL request header creation failed"),
    ("request exchange", "JSON HAL send/reply failed; inspect vendor callback and transport logs"),
    ("request exchange", "JSON HAL exchange returned no reply"),
    ("request exchange", "JSON HAL reply has no valid action"),
    ("request exchange", "vendor result has no decodable status"),
    ("request exchange", "vendor returned an unsuccessful result"),
    ("request exchange", "vendor returned result instead of the requested response action"),
    ("request exchange", "vendor reply action differs from the requested response action"),
])
def test_call_log_diagnostics_are_not_masked(api, name_key, stage, reason):
    request = {name_key: PREFIX + "CallLog.1.Session.1.Source.RTP.ReceiveInterarrivalJitter"}
    if api == "TelcoVoiceMgrHal_GetCallLogData":
        request["handle"] = "LIVE_HANDLE"
    result = {
        "returncode": 1,
        "output": (
            "status: -1\n"
            "error: JSON HAL initialization, transport, or vendor result failure\n"
            f"stage: {stage}\nreason: {reason}\n"
        ),
    }
    assert compat.adapt_response(api, result, request=request) is result
    assert _text(result["output"], "stage") == stage
    assert _text(result["output"], "reason") == reason
    # A failed exchange must fail both a positive read and a negative-input
    # contract, rather than being relabelled as an expected HAL rejection.
    with pytest.raises(AssertionError):
        _check(result, 0)
    with pytest.raises(AssertionError):
        _check(result, -1)


def _success_reply_for(api):
    if api == compat.LEGACY_SET:
        return {"action": "setParametersResponse"}
    return {
        "action": "getParametersResponse",
        "params": [{"name": compat.VOICE_SERVICES_QUERY + "1.Enable",
                    "type": "boolean", "value": True}],
    }


@pytest.mark.parametrize("api", _REGRESSION_APIS)
@pytest.mark.parametrize("returncode, status", [(1, 0), (2, 0), (0, -1), (0, 1)])
def test_cli_failure_is_not_overridden(api, returncode, status):
    result = {"returncode": returncode,
              "output": f"status: {status}\n" + json.dumps(_success_reply_for(api))}
    assert compat.adapt_response(api, result) is result


@pytest.mark.parametrize("api", _REGRESSION_APIS)
@pytest.mark.parametrize("action", ["getSchemaResponse", "initResponse", "", 7])
def test_unrelated_action_cannot_pass(api, action):
    reply = _success_reply_for(api)
    reply.update(action=action, Result={"Status": "Success"})
    out = compat.adapt_response(api, {"returncode": 0, "output": json.dumps(reply)})
    assert out["returncode"] == 1
    assert "does not match" in out["compat_reason"]


@pytest.mark.parametrize("api", _REGRESSION_APIS)
@pytest.mark.parametrize("key", ["error", "Error", "fault", "Fault"])
def test_explicit_fault_overrides_success_status(api, key):
    reply = _success_reply_for(api)
    reply.update(Result={"Status": "Success"})
    reply[key] = "vendor rejected operation"
    out = compat.adapt_response(api, {"returncode": 0, "output": json.dumps(reply)})
    assert out["returncode"] == 1
    assert "HAL operation failed" in out["output"]


def test_empty_getter_remains_failure_with_requested_name():
    name = compat.VOICE_SERVICES_QUERY + "1.Alias"
    raw = json.dumps({"action": "getParametersResponse", "params": []})
    out = compat.adapt_response(
        compat.LEGACY_GET, {"returncode": 0, "output": raw}, request={"name": name})
    assert out["returncode"] == 1
    assert name in out["compat_reason"]
    assert "vendor getter support" in out["compat_reason"]
    assert out["raw_output"] == raw


def test_wrong_subtree_cannot_pass():
    reply = {"action": "getParametersResponse",
             "params": [{"name": "Device.DeviceInfo.ModelName", "value": "x"}]}
    out = compat.adapt_response(
        compat.LEGACY_GET_VOICE_SERVICES,
        {"returncode": 0, "output": json.dumps(reply)})
    assert out["returncode"] == 1


def test_large_subtree_is_adapted_without_dropping_raw_reply():
    reply = {"action": "getParametersResponse",
             "params": [{"name": compat.VOICE_SERVICES_QUERY + f"1.Test.{i}",
                         "type": "string", "value": "x" * 100}
                        for i in range(500)]}
    raw = "status: 0\n" + json.dumps(reply)
    assert len(raw) > 8192
    out = compat.adapt_response(
        compat.LEGACY_GET_VOICE_SERVICES, {"returncode": 0, "output": raw})
    assert out["output"] == "status: 0\nparameters: 500\n"
    assert out["raw_output"] == raw


# =============================================================================
# Host-only tests of the TelcoVoice C frame transport (components/telcovoice),
# compiled with cc on the test controller; no vendor HAL needed.
# =============================================================================

_C_SOURCES = ROOT / "components" / "telcovoice"
MAGIC = 0x54564831
REQUEST, RESPONSE = 3, 4
MAX_REQUEST, MAX_RESPONSE = 8192, 1024 * 1024


def _require_host_sources(*relative):
    paths = [_C_SOURCES / name for name in relative]
    missing = [str(path) for path in paths if not path.is_file()]
    if missing:
        pytest.fail(
            "Missing host test sources:\n" + "\n".join(missing)
            + "\nUse a complete checkout with tests and components from the same revision; "
            "DUT API support does not determine this host check.", pytrace=False)
    return paths


def _host_source(relative):
    path, = _require_host_sources(relative)
    return path.read_text()


def _run_host_compiler(command):
    sources = [arg for arg in command if arg.endswith(".c")]
    _require_host_sources(*sources)
    try:
        result = subprocess.run(command, capture_output=True, text=True, timeout=60)
    except subprocess.TimeoutExpired as exc:
        pytest.fail(
            f"Host compiler timed out after {exc.timeout}s: {shlex.join(command)}\n"
            f"stdout:\n{exc.stdout or ''}\nstderr:\n{exc.stderr or ''}", pytrace=False)
    except OSError as exc:
        pytest.fail(
            f"Cannot execute host compiler: {shlex.join(command)}\n{exc}\n"
            "Check the host C toolchain and PATH.", pytrace=False)
    if result.returncode:
        pytest.fail(
            f"Host compiler exited {result.returncode}: {shlex.join(command)}\n"
            f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}", pytrace=False)
    return result


def test_host_source_preflight_reports_all_missing_files(monkeypatch, tmp_path):
    monkeypatch.setattr(sys.modules[__name__], "_C_SOURCES", tmp_path)
    with pytest.raises(pytest.fail.Exception) as failure:
        _require_host_sources("configure.ac", "dispatcher/src/missing.c")
    message = str(failure.value)
    assert str(tmp_path / "configure.ac") in message
    assert str(tmp_path / "dispatcher/src/missing.c") in message
    assert "same revision" in message


@pytest.mark.parametrize("returncode", [0, 1])
def test_host_compiler_preserves_diagnostics(monkeypatch, returncode):
    result = subprocess.CompletedProcess(["cc"], returncode, "compiler output", "compiler error")

    def compile_(command, **kwargs):
        assert command == ["cc"]
        assert kwargs == {"capture_output": True, "text": True, "timeout": 60}
        return result

    monkeypatch.setattr(subprocess, "run", compile_)
    if returncode == 0:
        assert _run_host_compiler(["cc"]) is result
    else:
        with pytest.raises(pytest.fail.Exception) as failure:
            _run_host_compiler(["cc"])
        assert "exited 1: cc" in str(failure.value)
        assert "compiler output" in str(failure.value)
        assert "compiler error" in str(failure.value)


@pytest.mark.parametrize("error, expected", [
    (FileNotFoundError("missing cc"), "Check the host C toolchain and PATH"),
    (subprocess.TimeoutExpired(["cc"], 60, output=b"partial", stderr=b"diagnostic"),
     "timed out after 60s"),
])
def test_host_compiler_execution_errors_are_actionable(monkeypatch, error, expected):
    def compile_(*args, **kwargs):
        raise error

    monkeypatch.setattr(subprocess, "run", compile_)
    with pytest.raises(pytest.fail.Exception, match=expected):
        _run_host_compiler(["cc"])


@pytest.fixture(scope="module")
def transport(tmp_path_factory):
    library = tmp_path_factory.mktemp("telcovoice-transport") / "transport.so"
    _run_host_compiler(
        ["cc", "-std=c99", "-Wall", "-Wextra", "-Werror", "-shared", "-fPIC",
         "-I" + str(_C_SOURCES / "cli"),
         "-I" + str(_C_SOURCES / "dispatcher/include"),
         str(_C_SOURCES / "dispatcher/src/vl_transport.c"), "-o", str(library)])
    lib = ctypes.CDLL(str(library), use_errno=True)
    lib.vl_send_frame.argtypes = [
        ctypes.c_int, ctypes.c_uint32, ctypes.c_uint32,
        ctypes.c_void_p, ctypes.c_uint32]
    lib.vl_send_frame.restype = ctypes.c_int
    lib.vl_recv_frame.argtypes = [
        ctypes.c_int, ctypes.c_uint32, ctypes.c_uint32,
        ctypes.c_void_p, ctypes.c_uint32, ctypes.POINTER(ctypes.c_uint32)]
    lib.vl_recv_frame.restype = ctypes.c_int
    return lib


@pytest.mark.parametrize("kind, length", [
    (REQUEST, MAX_REQUEST), (RESPONSE, MAX_REQUEST + 1),
    (RESPONSE, 128 * 1024), (RESPONSE, MAX_RESPONSE),
])
def test_frame_round_trip(transport, kind, length):
    payload = b"x" * (length - 1) + b"\0"
    received = ctypes.create_string_buffer(length)
    size = ctypes.c_uint32()
    sender, receiver = socket.socketpair()
    with sender, receiver, ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(
            transport.vl_recv_frame, receiver.fileno(), MAGIC, kind,
            received, length, ctypes.byref(size))
        assert transport.vl_send_frame(sender.fileno(), MAGIC, kind, payload, length) == 0
        assert future.result(timeout=15) == 0
    assert size.value == length
    assert received.raw == payload


@pytest.mark.parametrize("kind, length", [
    (REQUEST, MAX_REQUEST + 1), (RESPONSE, MAX_RESPONSE + 1),
])
def test_send_rejects_oversized_frame(transport, kind, length):
    assert transport.vl_send_frame(-1, MAGIC, kind, b"x", length) == -1
    assert ctypes.get_errno() == errno.EINVAL


@pytest.mark.parametrize("kind, length, capacity", [
    (REQUEST, MAX_REQUEST + 1, MAX_RESPONSE),
    (RESPONSE, MAX_RESPONSE + 1, MAX_RESPONSE),
    (RESPONSE, 4096, 2048),
])
def test_receive_rejects_oversized_header_before_ack(transport, kind, length, capacity):
    sender, receiver = socket.socketpair()
    buffer = ctypes.create_string_buffer(capacity)
    size = ctypes.c_uint32()
    with sender, receiver:
        sender.sendall(struct.pack("!III", MAGIC, kind, length))
        assert transport.vl_recv_frame(
            receiver.fileno(), MAGIC, kind, buffer, capacity, ctypes.byref(size)) == -1
        assert ctypes.get_errno() == errno.EPROTO


def test_cli_and_server_compile():
    _run_host_compiler(
        ["cc", "-std=c99", "-Wall", "-Wextra", "-Werror", "-fsyntax-only",
         "-I" + str(_C_SOURCES / "cli"),
         "-I" + str(_C_SOURCES / "dispatcher/include"),
         str(_C_SOURCES / "cli/telcovoice_vl_cli.c"),
         str(_C_SOURCES / "dispatcher/src/vl_server.c")])


def test_compiled_cli_receives_large_response(tmp_path):
    cli = tmp_path / "telcovoice_cli"
    _run_host_compiler(
        ["cc", "-std=c99", "-Wall", "-Wextra", "-Werror",
         "-I" + str(_C_SOURCES / "cli"),
         "-I" + str(_C_SOURCES / "dispatcher/include"),
         str(_C_SOURCES / "cli/telcovoice_vl_cli.c"),
         str(_C_SOURCES / "dispatcher/src/vl_transport.c"), "-o", str(cli)])
    # Keep the Unix socket path independent of pytest's potentially long path.
    with tempfile.TemporaryDirectory(prefix="tv-cli-") as directory:
        path = directory + "/vl.sock"
        body = b"status: 0\n" + b"x" * (128 * 1024) + b"\n"
        payload = b"\0" + body + b"\0"

        def read_exact(connection, length):
            chunks = bytearray()
            while len(chunks) < length:
                chunk = connection.recv(length - len(chunks))
                assert chunk, "CLI disconnected before completing its frame"
                chunks.extend(chunk)
            return bytes(chunks)

        def serve(listener):
            connection, _ = listener.accept()
            with connection:
                connection.settimeout(5)
                magic, kind, length = struct.unpack("!III", read_exact(connection, 12))
                assert (magic, kind) == (MAGIC, REQUEST)
                assert length <= MAX_REQUEST
                connection.sendall(struct.pack("!III", MAGIC, 2, 0))
                assert b"--list-apis" in read_exact(connection, length)
                connection.sendall(struct.pack("!III", MAGIC, RESPONSE, len(payload)))
                assert read_exact(connection, 12) == struct.pack("!III", MAGIC, 2, 0)
                connection.sendall(payload)

        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener:
            listener.settimeout(5)
            listener.bind(path)
            listener.listen(1)
            with ThreadPoolExecutor(max_workers=1) as pool:
                future = pool.submit(serve, listener)
                result = subprocess.run(
                    [str(cli), "--socket=" + path, "--list-apis"],
                    capture_output=True, timeout=10)
                future.result(timeout=10)
        assert result.returncode == 0, result.stderr
        assert body in result.stdout


@pytest.mark.parametrize("scenario", [
    *(("value", key, value) for key in ("ParamName", "param_name")
      for value in (0, "", False, 42)),
    ("empty",),
    *(("malformed", index) for index in range(6)),
    ("wrong-action",), ("exchange-error",),
    ("negative", "invalid"), ("negative", "valid"),
    ("invalid-path",),
    ("discovery", "ParamName"), ("discovery", "param_name"),
    ("empty-discovery",), ("different-leaf",), ("discovery-error",),
    *(("malformed-discovery", index) for index in range(5)),
    *(("invalid-override", index) for index in range(4)),
])
def test_call_log_prerequisite_regression(monkeypatch, scenario):
    """Read-only fixture resolution regressions; no RAFT fixture or DUT."""
    from types import SimpleNamespace

    name = ("Device.Services.VoiceService.1.CallLog.2.Session.3."
            "Source.RTP.PacketsReceived")
    mode = scenario[0]
    key = scenario[1] if mode in ("value", "discovery") else "param_name"
    parameters = {key: name}
    case = SimpleNamespace(api="GetCallLog", category="valid", parameters=parameters)
    options = {"call_log_parameters": {case.api: name}}
    document = {
        "action": "getParametersResponse",
        "params": [{"name": name, "value": 0}],
    }
    status = 0
    error = None
    calls = []
    events = []
    expected_calls = 1
    if mode == "value":
        document["params"][0]["value"] = scenario[2]
    elif mode == "empty":
        document["params"] = []
        error = AssertionError
    elif mode == "malformed":
        document["params"] = [
            None, [{"name": name}],
            [{"name": name + ".Other", "value": 0}],
            [{"name": name.rsplit(".", 1)[0] + ".", "value": 0}],
            [None], [{"name": name, "value": 0}, {"name": name, "value": 0}],
        ][scenario[1]]
        error = AssertionError
    elif mode == "wrong-action":
        document["action"] = "setParametersResponse"
        error = AssertionError
    elif mode in ("exchange-error", "discovery-error"):
        status = -1
        error = AssertionError
    elif mode == "negative":
        case.category = scenario[1]
        expected_calls = 0
    elif mode == "invalid-path":
        parameters[key] = "Device.Unknown"
        error = AssertionError
        expected_calls = 0
    elif mode == "discovery":
        parameters[key] = name.replace("CallLog.2.Session.3", "CallLog.1.Session.1")
        expected_calls = 2
    elif mode == "empty-discovery":
        document["params"] = []
        error = AssertionError
        expected_calls = 2
    elif mode == "different-leaf":
        document["params"][0]["name"] = name.replace(
            "PacketsReceived", "ReceiveInterarrivalJitter")
        error = AssertionError
        expected_calls = 4
    elif mode == "malformed-discovery":
        document["params"] = [
            None, [None], [{"name": name}],
            [{"name": "Device.Other", "value": 0}],
            [{"name": name, "value": 0}, {"name": name, "value": 0}],
        ][scenario[1]]
        error = AssertionError
    elif mode == "invalid-override":
        options["call_log_parameters"][case.api] = [
            "", 42, name.replace("VoiceService.1.", "VoiceService.2."),
            name.replace("PacketsReceived", "OtherLeaf"),
        ][scenario[1]]
        error = AssertionError
        expected_calls = 0
    if mode in ("discovery", "empty-discovery", "different-leaf",
                "discovery-error", "malformed-discovery"):
        options.clear()

    def fake_run(*args, **kwargs):
        calls.append((args, kwargs))
        reply = document
        if mode == "different-leaf" and json.loads(
                kwargs["parameters_json"])["params"][0]["name"] == parameters[key]:
            reply = {**document, "params": []}
        return {
            "output": f"status: {status}\n" + json.dumps(reply),
            "returncode": 0 if status == 0 else 1,
        }

    module = sys.modules[__name__]
    monkeypatch.setattr(module, "OPTIONS", options)
    monkeypatch.setattr(module, "run", fake_run)
    monkeypatch.setattr(module, "emit", lambda *args: events.append(args))
    original = dict(parameters)
    expected = -1 if mode == "negative" else 0
    if error:
        with pytest.raises(error):
            _require_call_log_session(None, case, expected)
    else:
        resolved = _require_call_log_session(None, case, expected)
        assert resolved[key] == name
        if mode != "negative":
            assert "original getter" in events[-1][1]
    assert parameters == original, "Fixture resolution must not mutate shared cases"
    assert len(calls) == expected_calls
    for args, kwargs in calls:
        assert args[2] == compat.GENERIC_GET
        assert kwargs["timeout_seconds"] == 150
    if calls and mode in ("value", "discovery"):
        assert json.loads(calls[-1][1]["parameters_json"]) == {
            "params": [{"name": name}]}
    if mode == "discovery":
        assert json.loads(calls[0][1]["parameters_json"]) == {
            "params": [{"name": "Device.Services.VoiceService.1.CallLog."}]}


@pytest.mark.parametrize("outcome", [
    "success", "empty", "error", "malformed", "duplicate", "wrong-subtree",
    "negative-count", "boolean-count", "string-count", "missing-count",
])
@pytest.mark.parametrize("name_key", ["ParamName", "param_name"])
def test_call_log_recursive_discovery(monkeypatch, outcome, name_key):
    """Enumerate count-only replies and sparse indexes without guessing indexes."""
    from types import SimpleNamespace

    root = "Device.Services.VoiceService.1.CallLog."
    suffix = "Source.RTP.ReceiveInterarrivalJitter"
    leaf = root + "2.Session.7." + suffix
    original = {name_key: root + "1.Session.1." + suffix}
    case = SimpleNamespace(api="GetCallLog", category="valid", parameters=dict(original))
    queries = []
    replies = {
        root: [{"name": root + "2.SessionNumberOfEntries", "value": 1}],
        root + "2.Session.": [{"name": root + "2.Session.7."}],
        root + "2.Session.7.": [{"name": root + "2.Session.7.Source."}],
        root + "2.Session.7.Source.": [{"name": root + "2.Session.7.Source.RTP."}],
        root + "2.Session.7.Source.RTP.": [{"name": leaf, "value": 0}],
        leaf: [{"name": leaf, "value": 0}],
    }
    session_query = root + "2.Session."
    bad_counts = {"negative-count": -1, "boolean-count": True,
                  "string-count": "1", "missing-count": None}
    if outcome in bad_counts:
        replies[root][0]["value"] = bad_counts[outcome]
    elif outcome == "empty":
        replies[session_query] = []
        replies[original[name_key]] = []
    elif outcome == "malformed":
        replies[session_query] = [{"name": root + "2.Session.7.Alias"}]
    elif outcome == "duplicate":
        replies[session_query] *= 2
    elif outcome == "wrong-subtree":
        replies[session_query] = [{"name": root + "9.Session.7.", "value": 0}]

    def fake_run(component, environment, api, **kwargs):
        assert api == compat.GENERIC_GET
        query = json.loads(kwargs["parameters_json"])["params"][0]["name"]
        queries.append(query)
        assert len(queries) == len(set(queries)), "Repeated subtree query"
        if outcome == "error" and query == session_query:
            return {"returncode": 1, "output": "status: -1\nerror: vendor failure"}
        assert query in replies, f"Unadvertised instance queried: {query}"
        return {
            "returncode": 0,
            "output": "status: 0\n" + json.dumps({
                "action": "getParametersResponse", "params": replies[query],
            }),
        }

    module = sys.modules[__name__]
    monkeypatch.setattr(module, "OPTIONS", {})
    monkeypatch.setattr(module, "run", fake_run)
    monkeypatch.setattr(module, "emit", lambda *args: None)
    if outcome == "success":
        assert _require_call_log_session(None, case, 0) == {name_key: leaf}
        assert queries[-1] == leaf
    else:
        with pytest.raises(AssertionError) as failure:
            _require_call_log_session(None, case, 0)
        if outcome == "empty":
            assert "Call-log exact-read validation failed" in str(failure.value)
            assert root + "2.SessionNumberOfEntries" in str(failure.value)
            assert json.dumps({root + "2.SessionNumberOfEntries": 1}) in str(failure.value)
        elif outcome in bad_counts:
            assert "Invalid session count" in str(failure.value)
    assert case.parameters == original
    assert queries[:2] == ([root] if outcome in bad_counts else [root, session_query])


@pytest.mark.parametrize("kind,value,converted", [
    ("boolean", "true", True), ("int", "-1", -1),
    ("unsignedInt", "7", 7), ("string", "", ""),
])
def test_send_json_scalar_write_translation(component, kind, value, converted):
    request = {"action": "setParameters", "name": PREFIX + "Alias",
               "type": kind, "value": value}
    cmd = compat.build_command(component, compat.LEGACY_SEND_JSON, parameters=request)
    assert "--api=setParameters" in _args(cmd)
    assert _json_arg(cmd) == {
        "params": [{"name": request["name"], "type": kind, "value": converted}]}


@pytest.mark.parametrize("approved,failure", [
    (True, None), (True, "write"), (True, "readback"),
    (True, "read-error"), (False, None),
])
def test_json_write_restores_and_requires_approval(monkeypatch, approved, failure):
    from types import SimpleNamespace

    module = sys.modules[__name__]
    name = PREFIX + "Alias"
    case = SimpleNamespace(
        api=compat.LEGACY_SEND_JSON, identity="json-write", kind="write",
        dm_type="string", parameters={"action": "setParameters", "name": name,
                                     "type": "string", "value": "probe"})
    monkeypatch.setattr(module, "INVENTORY", [{"name": "Alias", "type": "string"}])
    monkeypatch.setattr(module, "CONFIRMED_WRITABLE_PARAMETERS", {name})
    monkeypatch.setattr(module, "_APPROVED_WRITES", {name} if approved else set())
    reads, calls = [], []

    def read(*args):
        reads.append(args)
        if len(reads) == 2 and failure != "write":
            if failure == "read-error":
                raise AssertionError("readback failed")
            return "original" if failure == "readback" else "probe"
        return "original"

    def invoke(environment, api, parameters):
        calls.append((api, parameters))
        if failure == "write" and api == compat.LEGACY_SEND_JSON:
            return {"returncode": 1, "output": "status: -1\nerror: HAL operation failed\n"}
        return {"returncode": 0, "output": "status: 0\n"}

    monkeypatch.setattr(module, "_read", read)
    monkeypatch.setattr(module, "_invoke", invoke)
    if not approved:
        with pytest.raises(pytest.skip.Exception):
            _run_json_case(None, case, 0)
        assert not reads and not calls
    else:
        if failure:
            with pytest.raises(AssertionError):
                _run_json_case(None, case, 0)
        else:
            _run_json_case(None, case, 0)
        assert len(reads) == (2 if failure == "write" else 3)
        assert calls == [
            (compat.LEGACY_SEND_JSON, case.parameters),
            (SET + "String", {"HalName": name, "sValue": "original"}),
        ]


@pytest.mark.parametrize("dm_type,kind,value,observed,original", [
    ("bool", "boolean", "false", "false", "true"),
    ("int", "int", "-7", "-7", "1"),
    ("uint", "unsignedInt", "7", "7", "1"),
    ("string", "string", "", "", "original"),
])
def test_json_write_readback_uses_typed_value(
        monkeypatch, dm_type, kind, value, observed, original):
    from types import SimpleNamespace
    module = sys.modules[__name__]
    name = PREFIX + "TestValue"
    case = SimpleNamespace(
        api=compat.LEGACY_SEND_JSON, identity="typed-json-write", kind="write",
        dm_type=dm_type, parameters={"action": "setParameters", "name": name,
                                     "type": kind, "value": value})
    monkeypatch.setattr(module, "INVENTORY", [{"name": "TestValue", "type": dm_type}])
    monkeypatch.setattr(module, "CONFIRMED_WRITABLE_PARAMETERS", {name})
    monkeypatch.setattr(module, "_APPROVED_WRITES", {name})
    observations = iter([original, observed, original])
    events = []

    def read(environment, target, type_):
        assert (target, type_) == (name, dm_type)
        events.append("read")
        return next(observations)

    def invoke(environment, api, parameters):
        events.append(api)
        return {"returncode": 0, "output": "status: 0\n"}

    monkeypatch.setattr(module, "_read", read)
    monkeypatch.setattr(module, "_invoke", invoke)
    _run_json_case(None, case, 0)
    assert events == ["read", compat.LEGACY_SEND_JSON, "read", TYPED[dm_type][0], "read"]


@pytest.mark.parametrize("eligible", [True, False])
def test_generated_json_write_has_reversible_target(monkeypatch, eligible):
    module = sys.modules[__name__]
    row = {"name": "Alias", "type": "string", "observed": "offline-original"}
    monkeypatch.setattr(module, "SETTER_INVENTORY", (row,) if eligible else ())
    monkeypatch.setattr(module, "INVENTORY", (row,))
    monkeypatch.setattr(module, "CONFIRMED_WRITABLE_PARAMETERS",
                        {PREFIX + row["name"]} if eligible else set())
    cases = [case for case in _build_cases() if case.api == compat.LEGACY_SEND_JSON
             and case.parameters.get("action") == compat.GENERIC_SET]
    assert cases
    for case in cases:
        if not eligible:
            assert case.reason == "JSON write requires a readable/writable non-action scalar target"
            continue
        assert not case.reason
        assert case.kind == "write"
        assert _write_target(case) in CONFIRMED_WRITABLE_PARAMETERS
        assert _write_target(case) not in ACTION_PARAMETERS
        assert _write_target(case) in {PREFIX + row["name"] for row in INVENTORY}


@pytest.mark.parametrize("unsafe", ["action", "unconfirmed", "unreadable"])
def test_json_write_unsafe_target_never_executes(monkeypatch, unsafe):
    from types import SimpleNamespace

    name = next(iter(ACTION_PARAMETERS)) if unsafe == "action" else PREFIX + "Alias"
    case = SimpleNamespace(parameters={"action": "setParameters", "name": name})
    module = sys.modules[__name__]
    monkeypatch.setattr(module, "CONFIRMED_WRITABLE_PARAMETERS",
                        set() if unsafe == "unconfirmed" else {name})
    monkeypatch.setattr(module, "INVENTORY", [])
    calls = []
    monkeypatch.setattr(module, "_invoke", lambda *args: calls.append(args))
    monkeypatch.setattr(module, "_read", lambda *args: calls.append(args))
    with pytest.raises(AssertionError):
        _run_json_case(None, case, 0)
    assert not calls


def test_send_json_write_requires_deployed_operation(component, monkeypatch):
    monkeypatch.setitem(component.options, "deployed_apis", {"getParameters"})
    with pytest.raises(compat.UnsupportedByDeployedVL, match="lists no setParameters"):
        compat.build_command(component, compat.LEGACY_SEND_JSON, parameters={
            "action": "setParameters", "name": PREFIX + "Alias",
            "type": "string", "value": "probe"})


@pytest.mark.parametrize("action,write", [
    ("getParameters", False), ("getSchema", False),
    ("getActiveSubscriptions", False), ("setParameters", True),
    ("subscribeEvent", True), ("unknown", True),
])
def test_json_action_collection_gate(monkeypatch, action, write):
    from types import SimpleNamespace

    markers = {"component": pytest.mark.component("telcovoice"),
               "hal_case": pytest.mark.hal_case(api=compat.LEGACY_SEND_JSON)}
    added = []
    item = SimpleNamespace(
        fixturenames=["raft_env"], get_closest_marker=markers.get, add_marker=added.append,
        callspec=SimpleNamespace(params={
            "case": SimpleNamespace(parameters={"action": action})}))
    component = SimpleNamespace(options={**OPTIONS, "hardware_approved": True,
                                         "writes_approved": False})
    monkeypatch.setattr(compat, "get_settings", lambda: SimpleNamespace(
        components={"telcovoice": component}))
    compat.pytest_collection_modifyitems(
        SimpleNamespace(getoption=lambda option: False), [item])
    assert any(mark.name == "dut_write" for mark in added) is write
    assert any(mark.name == "skip" for mark in added) is write


@pytest.mark.parametrize("outcome", ["value", "empty", "wrong-name", "error"])
@pytest.mark.parametrize("key", ["ParamName", "param_name"])
def test_call_log_exact_fallback(monkeypatch, outcome, key):
    from types import SimpleNamespace

    name = PREFIX + "CallLog.1.Session.1.Source.RTP.ReceiveInterarrivalJitter"
    root = PREFIX + "CallLog."
    case = SimpleNamespace(api="GetCallLog", category="valid", parameters={key: name})
    queries = []

    def fake_run(*args, **kwargs):
        query = json.loads(kwargs["parameters_json"])["params"][0]["name"]
        queries.append(query)
        if query == name and outcome == "error":
            return {"returncode": 1, "output": "status: -1\nerror: vendor failure\n"}
        entries = []
        if query == name and outcome in ("value", "wrong-name"):
            entries = [{"name": name if outcome == "value" else name + ".Other", "value": 0}]
        return {"returncode": 0, "output": "status: 0\n" + json.dumps(
            {"action": "getParametersResponse", "params": entries})}

    monkeypatch.setattr(sys.modules[__name__], "OPTIONS", {})
    monkeypatch.setattr(sys.modules[__name__], "run", fake_run)
    if outcome == "value":
        assert _require_call_log_session(None, case, 0) == {key: name}
    else:
        with pytest.raises(AssertionError) as failure:
            _require_call_log_session(None, case, 0)
        if outcome == "empty":
            assert "Call-log exact-read validation failed" in str(failure.value)
            assert "Advertised session counts: {}" in str(failure.value)
    assert queries == [root, name]


def cli_export_workbook(args):
    """Export L1 cases and schema-backed L2 setter/getter pairs without DUT access."""
    from openpyxl import Workbook
    from openpyxl.styles import Alignment, Font

    def fmt(value):
        if value is None:
            return "NULL"
        if isinstance(value, str):
            return f'"{value}"' if value == "" or " " in value else value
        return json.dumps(value, separators=(",", ":"))

    def inputs(case):
        parts = [f"{key}={fmt(value)}" for key, value in case.parameters.items()]
        if case.output_pointer:
            parts.append(f"output={case.output_pointer}")
        return ", ".join(parts) or (
            "jmsg={}" if case.api == "TelcoVoiceMgrHal_SendJsonRequest" else "void")

    if SCHEMA is None:
        raise SystemExit("L2 export needs the HAL schema (set TELCOVOICE_HAL_SCHEMA)")
    inventory = compat.schema_inventory(SCHEMA, VS)
    leaves = {name: value[0] for name, value in inventory["set"].items()
              if name in inventory["get"]}
    cases = [param.values[0] for param in _params()]
    getters = {case.parameters.get("name"): case for case in reversed(cases)
               if case.api == GET}
    rows = [
        ["TelcoVoiceMgrHal_Init", "void", "valid", "Initialise the TelcoVoice JSON HAL",
         "SUCCESS", "static", "", ""],
        ["TelcoVoiceMgrHal_GetVoiceServices", "void", "valid",
         "Read the voice service inventory", "SUCCESS", "static", "", ""],
        ["TelcoVoiceMgrHal_GetInitData", "void", "valid",
         "Read the HAL initialisation data", "SUCCESS", "static", "", ""],
        ["TelcoVoiceMgrHal_InitData", "bStatus=true", "valid",
         "Assert the initialised baseline", "SUCCESS", "static", "", ""],
        ["TelcoVoiceMgrHal_InitData", "bStatus=false", "valid",
         "Flag de-initialised, then re-assert bStatus=true", "SUCCESS", "static", "", ""],
    ]
    l2_rows = []
    covered = set()
    kinds = {
        "read": "Read the parameter and verify status, name, type and value",
        "write": "Write the value, then restore the snapshot and verify by readback",
        "overlong": "Write beyond the confirmed string limit; expect rejection",
        "rejected-write": "Write must be rejected; readback proves no state change",
    }
    setter_apis = {SET, *(entry[0] for entry in TYPED.values())}
    for case in cases:
        description = kinds.get(case.kind, f"Call {case.api} and verify the reported HAL status")
        if case.reason:
            description += f". Skipped: {case.reason}"
        expected = ("SUCCESS" if case.expected == 0 else
                    "FAILURE" if case.expected == -1 or case.category != "valid" else
                    "SUCCESS (requires write approval; otherwise skipped)")
        rows.append([case.api, inputs(case), f"{case.category} | {case.label}",
                     description, expected, case.source, "", ""])
        name = case.parameters.get("HalName", case.parameters.get("pName"))
        if (case.api not in setter_apis or case.category != "valid"
                or name not in leaves or name not in getters):
            continue
        covered.add(name)
        value = next((case.parameters[key] for key in
                      ("pValue", "bValue", "iValue", "uValue", "sValue")
                      if key in case.parameters), None)
        description = (
            f"Set {name} = {fmt(value)} with {case.api}, read it back with "
            f"{GET} and verify the returned value equals the written value; "
            "restore the snapshot afterwards")
        if case.reason:
            description += f". Skipped: {case.reason}"
        l2_rows.append([
            name, {0: "boolean", 1: "int", 2: "unsignedInt", 3: "string"}[leaves[name]],
            case.api, inputs(case), GET, inputs(getters[name]),
            f"valid | set-then-get | {case.label}", description,
            "Set SUCCESS; Get returns the written value", case.source, "", "",
        ])
    missing = sorted(set(leaves) - covered)
    if missing:
        print(f"WARNING: {len(missing)} schema set+get leaves have no executed setter "
              f"case: {missing[:5]}{' ...' if len(missing) > 5 else ''}")
    workbook = Workbook()
    for sheet, headers, data, widths in (
        (workbook.active,
         ("No", "HAL API", "Input", "Test Scenario", "Test Case Description",
          "Result", "Static/Dynamic", "Test Result", "Questions"),
         rows, (6, 42, 70, 40, 60, 24, 14, 12, 20)),
        (workbook.create_sheet("TELCOVOICE_L2_Testcases"),
         ("No", "Parameter", "Schema Type", "Set API", "Set Input", "Get API",
          "Get Input", "Test Scenario", "Test Case Description", "Expected Result",
          "Static/Dynamic", "Test Result", "Questions"),
         l2_rows, (6, 60, 13, 34, 60, 34, 60, 40, 70, 36, 14, 12, 20)),
    ):
        if sheet is workbook.active:
            sheet.title = "TELCOVOICE_L1_Testcases"
        sheet.append(list(headers))
        for cell in sheet[1]:
            cell.font = Font(bold=True)
        for number, row in enumerate(data, 1):
            sheet.append([number, *row])
        for index, width in enumerate(widths):
            sheet.column_dimensions[chr(ord("A") + index)].width = width
        for row in sheet.iter_rows(min_row=2):
            for cell in row:
                cell.alignment = Alignment(wrap_text=True, vertical="top")
        sheet.freeze_panes = "A2"
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    workbook.save(output)
    print(f"Wrote {len(rows)} L1 and {len(l2_rows)} L2 test cases to {output}")


def main(argv=None):
    import argparse
    import os
    parser = argparse.ArgumentParser(
        prog="test_telcovoice_l1.py", description="TelcoVoice DUT tooling (see module header).")
    parser.add_argument("--config", default=CLI_CONFIG or os.environ.get("RAFT_CONFIG"),
                        help="RAFT rack config (default: $RAFT_CONFIG, else configs/rack.yml)")
    sub = parser.add_subparsers(dest="command", required=True)

    export = sub.add_parser("export-workbook", help=cli_export_workbook.__doc__)
    export.add_argument(
        "--output", type=Path,
        default=ROOT / "tests/L1/telcovoice/TelcoVoice_HAL_L1_TestCases.xlsx")
    export.set_defaults(func=cli_export_workbook)

    get = sub.add_parser("get", help="read one parameter")
    get.add_argument("name")
    get.set_defaults(func=cli_param)
    put = sub.add_parser("set", help="write one parameter")
    put.add_argument("name")
    put.add_argument("type", choices=sorted(TYPED))
    put.add_argument("value")
    put.set_defaults(func=cli_param)

    for name, func, doc in (("probe-getters", cli_probe_getters, "live getter support probe"),
                            ("probe-setters", cli_probe_setters, "live setter support probe")):
        probe = sub.add_parser(name, help=doc, description=func.__doc__)
        probe.add_argument("--timeout", type=int, default=60, help="seconds per DUT exchange")
        probe.add_argument("--names-file", help="extra parameter names, one per line")
        if name == "probe-getters":
            probe.add_argument("--batch", type=int, default=20, help="names per getParameters request")
            probe.add_argument("--no-schema", action="store_true", help="skip the getSchema step")
        else:
            probe.add_argument("--api", choices=("Bool", "Int", "ULong", "String"))
            probe.add_argument("--allow-dut-state-changes", action="store_true",
                               help="send the same-value setParameters writes (otherwise read-only)")
        probe.set_defaults(func=func)

    for name, func in (("reclassify-getters", cli_reclassify_getters),
                       ("reclassify-setters", cli_reclassify_setters)):
        rec = sub.add_parser(name, help=func.__doc__.splitlines()[0], description=func.__doc__)
        rec.add_argument("--json", default=str(REGISTRATION.profile))
        rec.add_argument("--report", help="probe report.json")
        rec.add_argument("--dut-output", help="file with 'SUPPORTED <name>' / 'NOT_SUPPORTED <name>' lines")
        rec.add_argument("--dry-run", action="store_true")
        rec.set_defaults(func=func)

    args = parser.parse_args(argv)
    if args.command.startswith("reclassify") and not (args.report or args.dut_output):
        parser.error("provide --report or --dut-output")
    return args.func(args)


@pytest.mark.parametrize("relative,ignored", [
    ("L2", True),
    ("L2/telcovoice/test_telcovoice_l2.py", True),
    ("L1/telcovoice/test_telcovoice_l1.py", None),
    ("L1/mta", True),
    ("unit/test_mta_design.py", None),
])
def test_collection_filters_unselected_directories_before_import(monkeypatch, relative, ignored):
    from types import SimpleNamespace
    from framework.core import core

    settings = SimpleNamespace(
        root=ROOT, levels=("L1", "L2", "L3"),
        components={"telcovoice": object(), "mta": object()},
    )
    monkeypatch.setattr(core, "get_settings", lambda: settings)
    config = SimpleNamespace(_hal_selection=core.Selection(
        components=("telcovoice",), levels=("L1",),
        api=None, case_type=None, case_id=None,
    ))
    path = core.get_settings().root / "tests" / relative
    assert core.pytest_ignore_collect(path, config) is ignored


def test_collection_leaves_unregistered_directories_to_other_hooks(monkeypatch):
    from types import SimpleNamespace
    from framework.core import core

    settings = SimpleNamespace(
        root=ROOT, levels=("L1", "L2", "L3"), components={"telcovoice": object()},
    )
    monkeypatch.setattr(core, "get_settings", lambda: settings)
    config = SimpleNamespace(_hal_selection=core.Selection(
        components=("telcovoice",), levels=("L1",),
        api=None, case_type=None, case_id=None,
    ))
    assert core.pytest_ignore_collect(ROOT / "tests/L1/mta", config) is None


def _guard_request(*, marked=False, fixtures=()):
    from types import SimpleNamespace

    return SimpleNamespace(
        node=SimpleNamespace(get_closest_marker=lambda name: marked if name == "raft" else None),
        fixturenames=fixtures,
        config=SimpleNamespace(getoption=lambda *args, **kwargs: 0),
    )


@pytest.mark.parametrize("mode", ["same-host", "remote"])
@pytest.mark.parametrize("marked,fixtures", [(True, ()), (False, ("raft_env",))])
def test_unrecovered_dut_skips_before_backend_preparation(monkeypatch, mode, marked, fixtures):
    from framework.core import core
    from framework.raft import execution

    monkeypatch.setenv("RAFT_BACKEND_MODE", mode)
    monkeypatch.setenv("RAFT_CONFIG", "unused-rack.yml")
    monkeypatch.setattr(execution, "_UNRECOVERED", ["InitData(true) cleanup failed"])

    def unexpected(*args):
        pytest.fail("Backend preparation must not run after failed cleanup")

    with pytest.raises(pytest.skip.Exception, match=r"InitData\(true\)"):
        core.prepare_raft_backend.__wrapped__(
            _guard_request(marked=marked, fixtures=fixtures), unexpected)


def test_unrecovered_dut_does_not_block_host_only_tests(monkeypatch):
    from framework.core import core
    from framework.raft import execution

    monkeypatch.setattr(execution, "_UNRECOVERED", ["DUT unavailable"])
    calls = []
    core.prepare_raft_backend.__wrapped__(_guard_request(), lambda *args: calls.append(args))
    assert calls == []


def test_healthy_same_host_does_not_prepare_remote_backend(monkeypatch):
    from framework.core import core
    from framework.raft import execution

    monkeypatch.setenv("RAFT_BACKEND_MODE", "same-host")
    monkeypatch.setattr(execution, "_UNRECOVERED", [])
    calls = []
    core.prepare_raft_backend.__wrapped__(
        _guard_request(marked=True), lambda *args: calls.append(args))
    assert calls == []


def test_healthy_remote_without_config_skips(monkeypatch):
    from framework.core import core
    from framework.raft import execution

    monkeypatch.setenv("RAFT_BACKEND_MODE", "remote")
    monkeypatch.delenv("RAFT_CONFIG", raising=False)
    monkeypatch.setattr(execution, "_UNRECOVERED", [])
    with pytest.raises(pytest.skip.Exception, match="Set RAFT_CONFIG"):
        core.prepare_raft_backend.__wrapped__(_guard_request(marked=True), lambda *args: None)


if HOST_ONLY:
    from inspect import signature as _signature

    # Exclude DUT functions before pytest creates items: a skip marker alone
    # would still expose raft_env to the shared backend-preparation hooks.
    for _name, _test in tuple(globals().items()):
        if _name.startswith("test_") and "raft_env" in _signature(_test).parameters:
            _test.__test__ = False


if __name__ == "__main__":
    sys.exit(main())
