"""TelcoVoice L2: snapshot GET -> SET -> immediate GET -> restore -> GET.

Self-contained module: case selection, payload building, the CLI round trip and
the pytest test live here; nothing else under utils/ or tests/ is required.

Each current-schema scalar with matching GET and SET types is exercised through
SetParam and its matching Bool/Int/ULong/String setter. The legacy wrappers use
the deployed JSON-HAL adapter; this does not claim native DML conformance.

Run serially on a dedicated DUT with hardware_approved, writes_approved and
--allow-dut-state-changes. Set TELCOVOICE_HAL_SCHEMA to a host schema copy for
offline collection. No spreadsheet or L1 test-module import is required.

Action/diagnostic triggers are collected but skipped: scalar restoration
cannot undo their side effects. Initial GET failures prevent SET. Failed writes
or immediate readbacks still restore the original value and verify restoration.
"""
from dataclasses import dataclass
import re

import pytest

from configs.telcovoice_settings import load_schema, schema_inventory
from framework.core.configuration import get_settings
from framework.raft import execution
from framework.reports.reporting import assert_equal, emit

GET = "TelcoVoiceHal_GetSingleParameter"
SET = "TelcoVoiceMgrHal_SetParam"
TYPES = {
    "boolean": (0, "Bool", "bValue"),
    "int": (1, "Int", "iValue"),
    "unsignedInt": (2, "ULong", "uValue"),
    "string": (3, "String", "sValue"),
}
ACTION_LEAVES = {
    "X_RDK_FactoryReset", "X_RDK-Central_COM_NetworkDisconnect",
    "DiagnosticsState", "TestSelector",
}


@dataclass(frozen=True)
class Case:
    number: int
    name: str
    kind: str
    api: str
    value: object


# ----- case selection -------------------------------------------------------
def _value(kind, raw):
    """Normalize scalar encodings without stripping significant string spaces."""
    if kind == "string":
        return raw
    if kind == "boolean":
        assert raw.lower() in ("true", "false", "0", "1"), "Invalid Boolean readback"
        return raw.lower() in ("true", "1")
    assert re.fullmatch(r"-?\d+", raw), "Invalid integer readback"
    value = int(raw)
    assert kind != "unsignedInt" or value >= 0, "Negative unsigned readback"
    return value


def action_parameter(name):
    """Scalar snapshots cannot reverse reset, disconnect or diagnostic actions."""
    return name.rsplit(".", 1)[-1] in ACTION_LEAVES


def payload(case, value):
    """Build the setter payload, rejecting values that cannot be round-tripped."""
    code, suffix, key = TYPES[case.kind]
    if case.api not in (SET, SET + suffix):
        raise ValueError(f"Setter does not match scalar type: {case.api}/{case.kind}")
    valid = (
        type(value) is bool if case.kind == "boolean" else
        type(value) is int and (case.kind != "unsignedInt" or value >= 0)
        if case.kind in ("int", "unsignedInt") else
        isinstance(value, str) and not any(char in value for char in ("\0", "\r", "\n"))
    )
    if not valid:
        raise ValueError(f"Value cannot be round-tripped safely: {case.name}/{case.kind}")
    if case.api == SET:
        text = str(value).lower() if isinstance(value, bool) else str(value)
        return {"pName": case.name, "pType": code, "pValue": text}
    return {"HalName": case.name,
            key: int(value) if isinstance(value, bool) else value}


def schema_cases(schema, voice_service_index=1):
    """One generic and one typed round trip per matching GET/SET scalar.

    Schema membership supplies a candidate, not proof of vendor support. Live
    GET, SET, readback and restoration must all succeed. Write-only parameters
    are excluded because their original state cannot be snapshotted.
    """
    if type(voice_service_index) is not int or voice_service_index < 1:
        raise ValueError("voice_service_index must be a positive integer")
    if schema is None:
        raise ValueError(
            "TelcoVoice L2 requires a HAL schema; set TELCOVOICE_HAL_SCHEMA "
            "to a host schema copy or configure RAFT_CONFIG")
    inventory = schema_inventory(schema, voice_service_index)
    kinds = {entry[0]: kind for kind, entry in TYPES.items()}
    cases = []
    for name in sorted(set(inventory["get"]) & set(inventory["set"])):
        if name in inventory["excluded"]:
            continue
        get_code, _ = inventory["get"][name]
        set_code, sample = inventory["set"][name]
        if get_code != set_code:
            raise ValueError(f"GET/SET schema type mismatch: {name}")
        kind = kinds[set_code]
        if kind == "boolean" and type(sample) is int and sample in (0, 1):
            sample = bool(sample)
        for api in (SET, SET + TYPES[kind][1]):
            case = Case(len(cases) + 1, name, kind, api, sample)
            payload(case, sample)  # Fail malformed fixtures before any DUT calls.
            cases.append(case)
    if not cases:
        raise ValueError("TelcoVoice schema has no matching readable/writable scalar pairs")
    return cases


# ----- DUT round trip -------------------------------------------------------
def invoke(env, api, parameters, timeout):
    return execution.run("telcovoice", env, api,
                         parameters=parameters, timeout_seconds=timeout)


def _success(result):
    assert result["returncode"] == 0, "TelcoVoice CLI/transport failed"
    assert execution.field(result["output"], "status") == 0, "TelcoVoice HAL failed"


def read(env, case, timeout):
    """GET and decode one scalar."""
    result = invoke(env, GET, {"name": case.name}, timeout)
    _success(result)
    output = result["output"]
    assert execution.text_field(output, "name") == case.name, "GET name mismatch"
    assert execution.field(output, "type") == TYPES[case.kind][0], "GET type mismatch"
    return _value(case.kind, execution.text_field(output, "value"))


def exercise(env, case, timeout=150):
    """GET original -> SET value -> GET again -> assert GET == SET -> restore original.

    1. first GET   : read and keep the original value (restore source)
    2. SET         : write the case value
    3. second GET  : read the parameter back
    4. assert      : second GET value must equal the value written in step 2
    5. restore     : write the value from step 1 back (always, even if 2-4 failed)
                     and read it once more to confirm the DUT is back to original
    """
    if action_parameter(case.name):
        pytest.skip("Action parameter: scalar restoration cannot undo side effects")
    reason = execution.unrecovered_reason()
    if reason:
        pytest.skip("DUT left unrecovered: " + reason)

    # Step 1: first GET - original value, used for the final restore.
    emit("STEP", f"L2 step 1 - first GET (original): {GET} {case.name}")
    original = read(env, case, timeout)  # GET failure must never permit a write.
    restore_payload = payload(case, original)
    emit("INFO", f"original value: {original!r}")

    set_value = case.value
    if set_value == "ULONG_MAX" and case.kind == "unsignedInt":
        result = env.run_command_result("getconf ULONG_MAX", timeout=timeout)
        assert result["returncode"] == 0, "Cannot resolve DUT ULONG_MAX"
        set_value = _value(case.kind, result["output"].strip())
    set_payload = payload(case, set_value)
    try:
        # Step 2: SET the case value.
        emit("STEP", f"L2 step 2 - SET: {case.api} {case.name} = {set_value!r}")
        _success(invoke(env, case.api, set_payload, timeout))

        # Step 3: second GET - no retry, delay or restore before the comparison.
        emit("STEP", f"L2 step 3 - second GET (after SET): {GET} {case.name}")
        last_get = read(env, case, timeout)

        # Step 4: the value read back must be the value that was set.
        emit("STEP", f"L2 step 4 - verify second GET equals SET value: {case.name}")
        assert_equal(
            last_get, set_value, f"{case.name} GET after {case.api}",
            f"{case.api} {case.name}: GET after SET returned {last_get!r}, "
            f"expected the set value {set_value!r}")
    finally:
        # Step 5: restore with the first GET's value, then confirm it took effect.
        try:
            emit("STEP", f"L2 step 5 - restore original from first GET: "
                         f"{case.api} {case.name} = {original!r}")
            _success(invoke(env, case.api, restore_payload, timeout))
            restored = read(env, case, timeout)
            assert_equal(
                restored, original, f"{case.name} restored value",
                f"{case.name}: restore readback {restored!r} differs from the "
                f"original {original!r} read in step 1")
        except BaseException:
            execution._mark_unrecovered(
                f"TelcoVoice restoration unverified: {case.name}")
            raise


# ----- pytest test ----------------------------------------------------------
pytestmark = [pytest.mark.raft, pytest.mark.component("telcovoice"), pytest.mark.L2,
              pytest.mark.dut_write]
SETTINGS = get_settings()
OPTIONS = SETTINGS.components["telcovoice"].options
CASES = schema_cases(
    load_schema(OPTIONS, SETTINGS.root),
    voice_service_index=OPTIONS["voice_service_index"],
)


def _parameter(case):
    marks = [
        pytest.mark.hal_case(api=case.api, case_type="valid", case_id=case.number),
        pytest.mark.requires_apis(GET, case.api),
    ]
    if action_parameter(case.name):
        marks.append(pytest.mark.skip(
            reason="Action parameter: saved scalar cannot restore its side effects"))
    return pytest.param(case, id=f"{case.number}-{case.api}-{case.name}", marks=marks)


@pytest.mark.feature(name="parameter_round_trip")
@pytest.mark.parametrize("case", [_parameter(case) for case in CASES])
def test_set_then_get(raft_env, case):
    """Snapshot, set, verify immediate readback, restore and verify original."""
    exercise(raft_env, case, timeout=OPTIONS.get("request_timeout_seconds", 150))
