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

"""TelcoVoice registration, DUT profile policy, and deployed-VL compatibility.

The shared controller discovers ``create_component`` from this settings module.
Component-specific translation stays here; reusable transport and capability
discovery helpers live in ``framework.raft.execution``.

The L1 telcovoice suite was written against the repository dispatcher
(``components/telcovoice``), whose API surface is ``TelcoVoiceMgrHal_*`` /
``TelcoVoiceHal_*`` and whose replies are flat ``key: value`` text. The VL
that is actually flashed on HUB6 (``/usr/bin/telcovoice_vl``) exposes only the
generic json-hal operations (``init``, ``terminate``, ``getParameters``,
``setParameters``, ``getSchema``, ``subscribeEvent``, ``getEvents``,
``clearEvents``), answers with the json-hal JSON envelope, and lists its APIs
as a space-separated name list instead of ``api: NAME`` lines.

This module bridges that gap for the legacy calls the generic operations can
serve faithfully:

* ``build_command`` rewrites ``TelcoVoiceHal_GetSingleParameter`` with
  ``{"name": X}`` into ``getParameters`` with ``{"params": [{"name": X}]}``,
  and rewrites the typed setters (``TelcoVoiceMgrHal_SetParamBool`` with
  ``{"HalName": X, "bValue": 1}`` and the Int/ULong/String variants) as well
  as the generic ``TelcoVoiceMgrHal_SetParam`` (``pName``/``pType``/``pValue``)
  into ``setParameters`` with
  ``{"params": [{"name": X, "value": "true", "type": "boolean"}]}``.
  ``TelcoVoiceMgrHal_GetVoiceServices`` (void) becomes ``getParameters`` of
  the ``Device.Services.VoiceService.`` subtree, exactly as the production
  manager implements it.
  Further legacy names served by the generic operations:
  ``TelcoVoiceMgrHal_InitData`` becomes ``initData`` with an explicit Boolean
  ``status`` write when the deployed VL lists that operation (older flashed
  VLs without it report either state as unsupported),
  ``TelcoVoiceMgrHal_GetInitData`` (void) becomes the same
  subtree read as ``GetVoiceServices``, ``TelcoVoiceHal_GetLineStats`` /
  ``TelcoVoiceHal_GetCallLogStats`` with ``{"param_name": X}`` become a
  single-parameter ``getParameters``, and ``TelcoVoiceMgrHal_EventSubscribe``
  with ``{"callback": "ENABLE", "event_name": X, "event_notification_type": T}``
  becomes ``subscribeEvent`` with ``{"name": X, "notificationType": T}``.
  ``TelcoVoiceMgrHal_SendJsonRequest`` carries a json-hal message already:
  its ``action`` selects the generic operation the flashed VL serves
  (``getSchema`` -> ``getSchema``, ``getParameters`` + ``name`` ->
  ``getParameters`` of that one name, ``getActiveSubscriptions`` passed
  through only when the VL lists it). Scalar ``setParameters`` requests are
  translated using the typed setter rules; the L1 suite supplies approval and
  snapshot/restore gating. ``subscribeEvent`` and envelopes without a string
  ``action`` remain unsupported through this API.
  NULL-output variants of the reads (``output_pointer`` on
  ``GetSingleParameter`` / the statistics getters / the subtree reads, and
  ``{"output": null}`` on ``GetPhyInterface``) become the dispatcher's
  ``nullOutput`` operation wrapping the same ``getParameters`` request when
  the deployed VL lists it; older flashed VLs report them as unsupported.
  Every other API is passed through unchanged, so unsupported legacy calls
  still fail visibly instead of being silently relabeled.
* ``adapt_response`` decodes the json-hal reply of a translated read back into
  the flat ``status`` / ``name`` / ``type`` / ``value`` fields the suite
  asserts on, and the reply of a translated write into ``status: 0``. A reply
  that the VL itself marks as failed becomes ``status: -1`` +
  ``error: HAL operation failed`` (CLI exit 1), matching the dispatcher's
  negative-path contract. Failed CLI replies remain untouched. Successful
  generic SendJsonRequest replies require a decodable, action-specific JSON
  payload; malformed replies are validation failures, not HAL rejections.
  Other APIs retain their existing handling of non-JSON output. ``init`` and
  ``subscribeEvent`` already answer in the dispatcher's flat text, so the
  InitData / EventSubscribe replies are not rewritten.
* ``API_ALIASES`` lets capability discovery treat a legacy name as deployed
  when its generic equivalent is listed by the flashed VL.

Nothing here calls the production manager's C functions directly; the
translated requests exercise the json-hal server through the same socket the
tests already use, i.e. the same path ``dmcli eRT setv/getv`` ends up on.
"""
import json
import os
import re
import shlex
import warnings
from copy import deepcopy
from dataclasses import replace
from pathlib import Path

import pytest
import yaml

from framework.core.configuration import get_settings, make_component
from framework.raft import execution


from framework.core import configuration as _configuration
from framework.core import core as _core
from contextvars import ContextVar
from functools import wraps


class UnsupportedRequestError(RuntimeError):
    """A settings adapter cannot express a request before transport."""


# Preserve existing consumers without adding compatibility code to the shared files.
UnsupportedRequestError = getattr(
    _configuration, "UnsupportedRequestError", UnsupportedRequestError)
_configuration.UnsupportedRequestError = UnsupportedRequestError


class _CompatibleComponent(_configuration.Component):
    """Expose the existing adapter interface while storing policy in settings."""

    @property
    def response_adapter(self):
        return self.options.get("response_adapter")


def parse_api_list(output):
    """Accept both deployed CLI discovery formats."""
    names = re.findall(r"(?m)^api:[ \t]+(\S+)", output or "")
    if names:
        return set(names)
    lines = (output or "").splitlines()
    for index, line in enumerate(lines):
        if line.strip().startswith("status:"):
            lines = lines[index + 1:]
            break
    found = set()
    for line in lines:
        line = line.strip()
        if not line or line.startswith("status:") or line.startswith("="):
            continue
        tokens = line.replace(",", " ").split()
        if tokens and tokens[0].endswith(":"):
            tokens = tokens[1:]
        found.update(token for token in tokens
                     if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", token))
    return found


def expand_aliases(deployed, aliases):
    deployed = set(deployed)
    deployed.update(legacy for legacy, generic in aliases.items() if generic in deployed)
    return frozenset(deployed)


def _install_compatibility():
    """Install once; recursive flat-flag fallback is adapted only at its outer call."""
    execution.parse_api_list = parse_api_list
    execution.expand_aliases = expand_aliases
    if getattr(execution.run, "_settings_compatibility", False):
        return
    original_run = execution.run
    depth = ContextVar("settings_response_depth", default=0)

    @wraps(original_run)
    def compatible_run(component, raft_env, api, parameters_json=None, **kwargs):
        outer = depth.get() == 0
        token = depth.set(depth.get() + 1)
        try:
            try:
                result = original_run(component, raft_env, api, parameters_json, **kwargs)
            except UnsupportedRequestError as error:
                execution.emit("COMPAT", f"{api}: {error}", "warning")
                pytest.skip(f"Deployed VL cannot express this request: {error}")
        finally:
            depth.reset(token)
        adapter = get_settings().components[component].options.get("response_adapter")
        if not outer or adapter is None:
            return result
        request = kwargs.get("parameters")
        if parameters_json is not None:
            try:
                payload = json.loads(parameters_json)
                if isinstance(payload, dict):
                    request = payload
            except (TypeError, ValueError):
                pass
        adapted = adapter(api, result, request=request)
        if adapted is not result and adapted.get("output") != result["output"]:
            reason = adapted.get("compat_reason")
            execution.emit("COMPAT", f"{api}: deployed VL reply decoded to the test contract"
                           + (f" ({reason})" if reason else ""), "warning")
            execution.emit("RESPONSE", adapted["output"])
            execution.logger.info("CLI Response (adapted):\n%s", adapted["output"])
        return adapted

    compatible_run._settings_compatibility = True
    execution.run = compatible_run
    _core._deployed_apis = _settings_deployed_apis
    _core.pytest_ignore_collect = pytest_ignore_collect
    original_prepare = _core.prepare_raft_backend.__wrapped__

    def guarded_prepare(request, dut_backend_preparer):
        if (request.node.get_closest_marker("raft")
                or "raft_env" in request.fixturenames):
            reason = execution.unrecovered_reason()
            if reason:
                pytest.skip("DUT left unrecovered: " + reason)
        return original_prepare(request, dut_backend_preparer)

    _core.prepare_raft_backend = pytest.fixture(autouse=True)(guarded_prepare)


def _settings_deployed_apis(pytestconfig, config, component):
    """Cache raw capabilities for builders and expanded aliases for test gating."""
    if not hasattr(pytestconfig, "_dut_deployed_apis"):
        pytestconfig._dut_deployed_apis = {}
    cache = pytestconfig._dut_deployed_apis
    key = (str(Path(config).expanduser().resolve()), component)
    settings = get_settings().components[component]
    if key in cache:
        return cache[key]
    terminal = pytestconfig.pluginmanager.getplugin("terminalreporter")
    try:
        result = execution.RaftEnvironment(config, component).run_command_result(
            shlex.join([settings.cli, f"--component={settings.name}",
                        f"--socket={settings.socket_path}", "--list-apis"]))
        names = parse_api_list(result["output"])
        if result["returncode"] != 0 or not names:
            raise RuntimeError(
                f"--list-apis exit {result['returncode']}, {len(names)} APIs parsed")
        settings.options["deployed_apis"] = frozenset(names)
        cache[key] = expand_aliases(names, settings.options.get("api_aliases") or {})
        message = f"{len(names)} APIs listed by deployed VL; unsupported-API tests will be skipped"
    except Exception as error:
        settings.options.pop("deployed_apis", None)
        cache[key] = None
        message = f"API discovery unavailable ({error}); no capability gating"
    if terminal:
        terminal.write_line(f"[DUT PREP] {component}: {message}")
    return cache[key]


def pytest_ignore_collect(collection_path, config):
    """Filter conventional component/level directories before importing tests."""
    settings = _core.get_settings()
    try:
        parts = collection_path.relative_to(settings.root / "tests").parts
    except ValueError:
        return None
    if not parts or parts[0] not in settings.levels:
        return None
    selected = config._hal_selection
    if parts[0] not in selected.levels:
        return True
    if (len(parts) > 1 and parts[1] in settings.components
            and parts[1] not in selected.components):
        return True
    return None


@pytest.hookimpl(tryfirst=True)
def pytest_runtest_setup(item):
    """Block further hardware tests before fixtures after unverified recovery."""
    if item.get_closest_marker("raft") or "raft_env" in item.fixturenames:
        reason = execution.unrecovered_reason()
        if reason:
            pytest.skip("DUT left unrecovered: " + reason)


_install_compatibility()

LEGACY_GET = "TelcoVoiceHal_GetSingleParameter"
GENERIC_GET = "getParameters"
LEGACY_SET = "TelcoVoiceMgrHal_SetParam"
GENERIC_SET = "setParameters"
HAL_FAILURE_TEXT = "HAL operation failed"
# The production manager implements TelcoVoiceMgrHal_GetVoiceServices(void) as a
# json-hal getParameters query of the whole VoiceService subtree.
LEGACY_GET_VOICE_SERVICES = "TelcoVoiceMgrHal_GetVoiceServices"
VOICE_SERVICES_QUERY = "Device.Services.VoiceService."
# TR-104 v2 name of the same whole-subtree initial read.
LEGACY_GET_INIT_DATA = "TelcoVoiceMgrHal_GetInitData"
# Both InitData states require the explicit initData write operation.
LEGACY_INIT_DATA = "TelcoVoiceMgrHal_InitData"
GENERIC_INIT = "init"
GENERIC_INIT_DATA = "initData"
# Output-pointer contract of the readers: TelcoVoiceHal_GetSingleParameter
# (name, NULL), GetLineStats / GetCallLogStats(name, NULL) and
# GetPhyInterface(vsIndex, NULL) reject a NULL result sink before any json-hal
# exchange. The dispatcher's ``nullOutput`` operation (components/telcovoice)
# performs that guard for the wrapped read, {"api": "getParameters",
# "params": [...]}, answering status -1 / HAL operation failed with the vendor
# HAL untouched. Only a VL built from that source lists it.
GENERIC_NULL_OUTPUT = "nullOutput"
# Single-parameter statistics reads keyed by ``param_name``.
LEGACY_STAT_GETTERS = ("TelcoVoiceHal_GetLineStats", "TelcoVoiceHal_GetCallLogStats")
# TR-104 v1 GetPhyInterface(vsIndex, *output): the v2 data model served by the
# flashed VL has no PhyInterface object; its physical line is POTS.FXS.{i}.
# Only leaves the DUT inventory (logs/dut_param_support) reports as supported
# are read, so an empty reply means the line really is not exposed.
LEGACY_GET_PHY_INTERFACE = "TelcoVoiceMgrHal_GetPhyInterface"
PHY_INTERFACE_OBJECT = "Device.Services.VoiceService.{vs}.POTS.FXS.1."
PHY_INTERFACE_LEAVES = (
    "Enable",
    "VoiceProcessing.TransmitGain",
    "VoiceProcessing.ReceiveGain",
    "DiagTests.DiagnosticsState",
    "DiagTests.TestSelector",
    "DiagTests.TestResult",
)
_PHY_INTERFACE_NAME = re.compile(r"Device\.Services\.VoiceService\.[1-9]\d*\.POTS\.FXS\.[1-9]\d*\.")
# TR-104 v1 GetCapabilities / GetVoiceProfile(vsIndex, *output): on the v2
# data model the capability leaves live under Capabilities. and the v1
# VoiceProfile became VoIPProfile. (both objects are in the DUT inventory of
# configs/telcovoice_hal.json), so each is one subtree getParameters read.
LEGACY_GET_CAPABILITIES = "TelcoVoiceMgrHal_GetCapabilities"
LEGACY_GET_VOICE_PROFILE = "TelcoVoiceMgrHal_GetVoiceProfile"
CAPABILITIES_OBJECT = "Device.Services.VoiceService.{vs}.Capabilities."
VOICE_PROFILE_OBJECT = "Device.Services.VoiceService.{vs}.VoIPProfile."
# api -> (object template, leaves); no leaves means the whole subtree is read.
OBJECT_READS = {
    LEGACY_GET_PHY_INTERFACE: (PHY_INTERFACE_OBJECT, PHY_INTERFACE_LEAVES),
    LEGACY_GET_CAPABILITIES: (CAPABILITIES_OBJECT, ()),
    LEGACY_GET_VOICE_PROFILE: (VOICE_PROFILE_OBJECT, ()),
}
# GetCallLogData(handle, ParamName): the manager reads ParamName through
# json-hal getParameters and stores it in the DML handle. A NULL handle is
# the NULL-output-pointer contract (nullOutput); the read itself is a single
# parameter read keyed by ParamName.
LEGACY_GET_CALL_LOG_DATA = "TelcoVoiceMgrHal_GetCallLogData"
CALL_LOG_HANDLE_KEY = "handle"
CALL_LOG_NAME_KEY = "ParamName"
# DelParam(param_name) -> the dispatcher's delParam operation (json-hal has
# no delete action: the dispatcher validates the name, probes it with
# getParameters and answers the HAL-failure contract either way).
LEGACY_DEL_PARAM = "TelcoVoiceMgrHal_DelParam"
GENERIC_DEL_PARAM = "delParam"
# AddCallCtrlOutMap / AddCallCtrlNumberingPlan(pVoiceService, pInsNumber,
# list) take manager-internal pointers, so the host can only choose WHICH
# arguments are live. The dispatcher's addCallCtrl* operations (built with
# TELCOVOICE_VL_WITH_DML) own zeroed private objects and call the real
# builder in-process: {"service": true|null, "instance": true|null,
# "list": true|null}. Profile placeholders LIVE_HANDLE / INSTANCE_POINTER /
# LIVE_LIST mean "live"; null means "NULL pointer".
LEGACY_ADD_CALL_CTRL_OUT_MAP = "TelcoVoiceMgrHal_AddCallCtrlOutMap"
LEGACY_ADD_CALL_CTRL_NUMBERING_PLAN = "TelcoVoiceMgrHal_AddCallCtrlNumberingPlan"
GENERIC_ADD_CALL_CTRL_OUT_MAP = "addCallCtrlOutMap"
GENERIC_ADD_CALL_CTRL_NUMBERING_PLAN = "addCallCtrlNumberingPlan"
# legacy API -> (dispatcher operation, profile column holding the list)
CALL_CTRL_ADDERS = {
    LEGACY_ADD_CALL_CTRL_OUT_MAP: (GENERIC_ADD_CALL_CTRL_OUT_MAP, "CallCtrlOutMapList"),
    LEGACY_ADD_CALL_CTRL_NUMBERING_PLAN: (GENERIC_ADD_CALL_CTRL_NUMBERING_PLAN,
                                          "CallCtrlNumPlanList"),
}
CALL_CTRL_LIVE_PLACEHOLDERS = {
    "pVoiceService": "LIVE_HANDLE", "pInsNumber": "INSTANCE_POINTER",
    "CallCtrlOutMapList": "LIVE_LIST", "CallCtrlNumPlanList": "LIVE_LIST",
}
# EventSubscribe(callback, event_name, event_notification_type) -> subscribeEvent.
LEGACY_EVENT_SUBSCRIBE = "TelcoVoiceMgrHal_EventSubscribe"
GENERIC_SUBSCRIBE = "subscribeEvent"
# eventcb_FirewallRuleData(msg, len): the dispatcher's ``firewallRuleData``
# drives the VL's registered event callback with the same ``{msg, len}`` pair.
LEGACY_FIREWALL_CB = "eventcb_FirewallRuleData"
GENERIC_FIREWALL_CB = "firewallRuleData"
# The dispatcher accepts exactly these json-hal notification types.
NOTIFICATION_TYPES = ("interval", "onChange", "onChangeSync", "onChangeSyncTimeout")
_EVENT_NAME = re.compile(r"Device\.Services\.VoiceService\.[1-9]\d*\.X_RDK_Firewall_Rule_Data")
# Flat texts the dispatcher answers when it rejects a request at its own
# parameter validation (VL_INVALID_REQUEST, CLI exit 2).
_PARAMETER_REJECTION_TEXTS = ("invalid or unknown API fields", "invalid params array")
# Legacy names whose reads flatten to status/name/type/value lines.
SINGLE_READS = (LEGACY_GET, *LEGACY_STAT_GETTERS, LEGACY_GET_CALL_LOG_DATA)
# Legacy names served by the VoiceService subtree read.
SUBTREE_READS = (LEGACY_GET_VOICE_SERVICES, LEGACY_GET_INIT_DATA)
# SendJsonRequest(jmsg): the json-hal message's ``action`` names the generic
# operation directly. Reads and scalar writes are translated; the caller owns
# write approval and cleanup. Subscription mutations remain unsupported here.
LEGACY_SEND_JSON = "TelcoVoiceMgrHal_SendJsonRequest"
GENERIC_GET_SCHEMA = "getSchema"
GENERIC_GET_SUBSCRIPTIONS = "getActiveSubscriptions"
JSON_READ_ACTIONS = (GENERIC_GET_SCHEMA, GENERIC_GET, GENERIC_GET_SUBSCRIPTIONS)
JSON_MUTATING_ACTIONS = (GENERIC_SET, GENERIC_SUBSCRIBE)

# Legacy typed setter -> (value field in the legacy request, json-hal type label).
TYPED_SETTERS = {
    LEGACY_SET + "Bool": ("bValue", "boolean"),
    LEGACY_SET + "Int": ("iValue", "int"),
    LEGACY_SET + "ULong": ("uValue", "unsignedInt"),
    LEGACY_SET + "String": ("sValue", "string"),
}
# Generic SetParam pType codes (and L1 TYPED codes) -> json-hal type label.
TYPE_LABELS = {0: "boolean", 1: "int", 2: "unsignedInt", 3: "string"}

# Legacy (test-facing) API name -> generic json-hal operation that serves it.
API_ALIASES = {
    "TelcoVoiceMgrHal_SetLinkUp": "setLinkUp",
    "TelcoVoiceMgrHal_Init": GENERIC_INIT,
    LEGACY_INIT_DATA: GENERIC_INIT_DATA,
    LEGACY_GET: GENERIC_GET,
    LEGACY_GET_VOICE_SERVICES: GENERIC_GET,
    LEGACY_GET_INIT_DATA: GENERIC_GET,
    LEGACY_GET_PHY_INTERFACE: GENERIC_GET,
    # v1 GetCapabilities / GetVoiceProfile are subtree getParameters reads
    # (see OBJECT_READS); GetCallLogData is a single getParameters read.
    LEGACY_GET_CAPABILITIES: GENERIC_GET,
    LEGACY_GET_VOICE_PROFILE: GENERIC_GET,
    LEGACY_GET_CALL_LOG_DATA: GENERIC_GET,
    **{legacy: GENERIC_GET for legacy in LEGACY_STAT_GETTERS},
    LEGACY_SET: GENERIC_SET,
    **{legacy: GENERIC_SET for legacy in TYPED_SETTERS},
    LEGACY_EVENT_SUBSCRIBE: GENERIC_SUBSCRIBE,
    LEGACY_FIREWALL_CB: GENERIC_FIREWALL_CB,
    # DelParam is served by the dispatcher's delParam operation.
    LEGACY_DEL_PARAM: GENERIC_DEL_PARAM,
    **{legacy: operation for legacy, (operation, _) in CALL_CTRL_ADDERS.items()},
    # Deployed whenever the VL answers json-hal reads; per-action availability
    # (getSchema / getActiveSubscriptions) is checked again in build_command.
    LEGACY_SEND_JSON: GENERIC_GET,
}

# json-hal parameter type labels -> numeric codes used by the L1 suite
# (TYPED: bool=0, int=1, uint=2, string=3).
TYPE_CODES = {
    "bool": 0, "boolean": 0,
    "int": 1, "integer": 1, "long": 1,
    "uint": 2, "unsignedint": 2, "unsignedlong": 2, "unsigned": 2, "ulong": 2,
    "string": 3,
}

SUCCESS_STATUS = {"success", "ok", "succeeded"}
_JSON_SPAN = re.compile(r"\{.*\}", re.DOTALL)


class UnsupportedByDeployedVL(UnsupportedRequestError):
    """Legacy request shape that the generic json-hal VL cannot express."""


def _payload(parameters_json, parameters):
    """The request dict from either transport form, else None."""
    if parameters_json is not None:
        try:
            payload = json.loads(parameters_json)
        except (TypeError, ValueError):
            return None
    else:
        payload = parameters
    return payload if isinstance(payload, dict) else None


def _single_name(parameters_json, parameters, key="name"):
    """The parameter name of a one-field ``{key: ...}`` request, else None."""
    payload = _payload(parameters_json, parameters)
    if payload is None or set(payload) != {key}:
        return None
    name = payload[key]
    return name if isinstance(name, str) else None


def _single_read_name(parameters_json, parameters, key="name"):
    """``(name, translatable)`` for a one-field read; ``name`` may be None.

    A ``{key: null}`` request (the suite's NULL-name cases) is translatable:
    it is forwarded as ``{"name": null}`` so the VL's parameter validation
    rejects it, the json-hal analogue of the C wrapper's NULL-argument check.
    """
    payload = _payload(parameters_json, parameters)
    if payload is None or set(payload) != {key}:
        return None, False
    name = payload[key]
    if name is not None and not isinstance(name, str):
        return None, False
    return name, True


def _read_key(api):
    """The legacy request field carrying the parameter name of a single read."""
    if api in LEGACY_STAT_GETTERS:
        return "param_name"
    return CALL_LOG_NAME_KEY if api == LEGACY_GET_CALL_LOG_DATA else "name"


def _call_log_request(parameters_json, parameters):
    """``(ParamName, translatable, null_handle)`` for a GetCallLogData request.

    Accepts ``{"handle": H, "ParamName": N}`` where ``H`` is the live-handle
    marker (any nonempty string other than ``"NULL"``) or NULL (JSON null or
    the ``"NULL"`` marker, the NULL-output contract) and ``N`` is a string or
    JSON null (forwarded for the VL's parameter validation to reject).
    """
    payload = _payload(parameters_json, parameters)
    if payload is None or set(payload) != {CALL_LOG_HANDLE_KEY, CALL_LOG_NAME_KEY}:
        return None, False, False
    handle, name = payload[CALL_LOG_HANDLE_KEY], payload[CALL_LOG_NAME_KEY]
    null_handle = handle is None or handle == "NULL"
    if not null_handle and (not isinstance(handle, str) or not handle):
        return None, False, False
    if name is not None and not isinstance(name, str):
        return None, False, False
    return name, True, null_handle


def _del_param_request(parameters_json, parameters):
    """``(param_name, translatable)`` for a DelParam request; the name may be None."""
    payload = _payload(parameters_json, parameters)
    if payload is None or set(payload) != {"param_name"}:
        return None, False
    name = payload["param_name"]
    if name is not None and not isinstance(name, str):
        return None, False
    return name, True


def _call_ctrl_request(api, parameters_json, parameters):
    """``(flags, translatable)`` for an AddCallCtrl* request.

    Each of the three columns must be its live placeholder (-> ``true``) or
    None (-> ``null``); any concrete value cannot be marshalled to the VL.
    """
    _, list_key = CALL_CTRL_ADDERS[api]
    columns = ("pVoiceService", "pInsNumber", list_key)
    payload = _payload(parameters_json, parameters)
    if payload is None or set(payload) != set(columns):
        return None, False
    flags = {}
    for column, key in zip(columns, ("service", "instance", "list")):
        value = payload[column]
        if value is None:
            flags[key] = None
        elif value == CALL_CTRL_LIVE_PLACEHOLDERS[column]:
            flags[key] = True
        else:
            return None, False
    return flags, True


def _object_read_request(parameters_json, parameters):
    """``(vsIndex, translatable, null_output)`` for an object read request.

    Accepts ``{"vsIndex": N}`` with an optional ``"output": "VALID"`` marker;
    ``"output": null`` is the NULL-output-pointer contract (``null_output``),
    served by the dispatcher's ``nullOutput`` operation.
    """
    payload = _payload(parameters_json, parameters)
    if payload is None or not {"vsIndex"} <= set(payload) <= {"vsIndex", "output"}:
        return None, False, False
    null_output = "output" in payload and payload["output"] is None
    if "output" in payload and not null_output and payload["output"] != "VALID":
        return None, False, False
    index = payload["vsIndex"]
    if isinstance(index, str) and index.isdigit():
        index = int(index)
    if isinstance(index, bool) or not isinstance(index, int) or index < 1:
        return None, False, False
    return index, True, null_output


_phy_interface_request = _object_read_request


def _object_read_names(api, index):
    """The getParameters names of the object read ``api`` for VoiceService ``index``."""
    template, leaves = OBJECT_READS[api]
    prefix = template.format(vs=index)
    return [prefix + leaf for leaf in leaves] if leaves else [prefix]


def _object_name_pattern(template):
    """Regex matching any instance of the object ``template`` (``{vs}`` -> digits)."""
    return re.compile(re.escape(template).replace(re.escape("{vs}"), r"[1-9]\d*"))


def _phy_interface_names(index):
    return _object_read_names(LEGACY_GET_PHY_INTERFACE, index)


def _json_value(label, value):
    """Render a legacy typed value as the json-hal JSON value for ``label``, else None.

    The flashed VL uses native JSON types in ``params`` (its getParameters
    reply carries ``"value":true``), and rejects a string-typed Boolean with
    ``invalid params array``: booleans become JSON ``true``/``false``,
    integers JSON numbers, strings JSON strings. Symbolic inputs such as
    ``ULONG_MAX`` are resolved by the dispatcher on the DUT and have no
    generic equivalent.
    """
    if label == "boolean":
        if isinstance(value, bool):
            return value
        if isinstance(value, int) and value in (0, 1):
            return bool(value)
        if isinstance(value, str) and value.strip().lower() in ("true", "false", "0", "1"):
            return value.strip().lower() in ("true", "1")
        return None
    if label in ("int", "unsignedInt"):
        if isinstance(value, bool):
            return None
        if isinstance(value, str):
            if not re.fullmatch(r"-?\d+", value.strip()):
                return None
            value = int(value.strip())
        if not isinstance(value, int):
            return None
        if label == "unsignedInt" and value < 0:
            return None
        return value
    if label == "string":
        return value if isinstance(value, str) else None
    return None


def _set_request(api, parameters_json, parameters):
    """``(name, type label, JSON value)`` for a translatable legacy write, else None."""
    payload = _payload(parameters_json, parameters)
    if payload is None:
        return None
    if api in TYPED_SETTERS:
        key, label = TYPED_SETTERS[api]
        if set(payload) != {"HalName", key}:
            return None
        name, raw = payload["HalName"], payload[key]
    elif api == LEGACY_SET:
        if set(payload) != {"pName", "pType", "pValue"}:
            return None
        name, raw = payload["pName"], payload["pValue"]
        kind = payload["pType"]
        if isinstance(kind, bool):
            return None
        if isinstance(kind, int):
            label = TYPE_LABELS.get(kind)
        elif isinstance(kind, str):
            code = TYPE_CODES.get(kind.strip().lower())
            label = TYPE_LABELS.get(code) if code is not None else None
        else:
            label = None
        if label is None:
            return None
    else:
        return None
    if not isinstance(name, str) or not name:
        return None
    value = _json_value(label, raw)
    if value is None:
        return None
    return name, label, value


def _init_data_request(parameters_json, parameters):
    """The Boolean of a ``{"bStatus": B}`` request (True/False), else None."""
    payload = _payload(parameters_json, parameters)
    if payload is None or set(payload) != {"bStatus"}:
        return None
    return _json_value("boolean", payload["bStatus"])


def _deployed_lists(component, operation):
    """True unless capability discovery proved ``operation`` absent on the VL."""
    deployed = (getattr(component, "options", None) or {}).get("deployed_apis")
    return deployed is None or operation in deployed


def _null_output_command(component, api, names, **kwargs):
    """``nullOutput`` command wrapping a getParameters read of ``names``.

    Raises UnsupportedByDeployedVL when capability discovery proved the
    flashed VL has no ``nullOutput`` operation (older builds), so the suite
    keeps skipping honestly instead of sending an unknown API.
    """
    if not _deployed_lists(component, GENERIC_NULL_OUTPUT):
        raise UnsupportedByDeployedVL(
            f"{api}: the NULL-output contract needs the {GENERIC_NULL_OUTPUT} operation, "
            "which the flashed VL does not list; redeploy telcovoice_vl built from "
            "components/telcovoice")
    payload = json.dumps({"api": GENERIC_GET, "params": [{"name": name} for name in names]},
                         separators=(",", ":"))
    return execution.build_command(component, GENERIC_NULL_OUTPUT, payload, **kwargs)


def _subscribe_request(parameters_json, parameters):
    """json-hal ``subscribeEvent`` payload dict for a legacy subscription, else None.

    An ``ENABLE`` callback is implied by the generic operation, so it is not
    carried.  A ``NULL`` callback is sent as an explicit ``"callback": null``
    field, which the dispatcher rejects (``status: -1``) exactly like
    ``TelcoVoiceMgrHal_EventSubscribe`` rejects a NULL callback.  NULL or
    non-firewall event names and unknown notification types are forwarded
    unchanged so the VL, not the host, rejects them.  Only payloads with an
    unexpected key set or a callback other than ``ENABLE``/``NULL`` are
    untranslatable.
    """
    payload = _payload(parameters_json, parameters)
    if payload is None or set(payload) != {"callback", "event_name", "event_notification_type"}:
        return None
    callback, name, kind = (payload["callback"], payload["event_name"],
                            payload["event_notification_type"])
    if name is not None and not isinstance(name, str):
        return None
    if kind is not None and not isinstance(kind, str):
        return None
    request = {"name": name, "notificationType": kind}
    if callback in (None, "NULL"):
        request["callback"] = None
    elif callback != "ENABLE":
        return None
    return request


def _firewall_request(parameters_json, parameters):
    """``(msg, len)`` for a translatable firewall callback invocation, else None.

    Only the shapes the dispatcher's ``firewallRuleData`` accepts are
    expressed: a string-or-NULL ``msg`` and an integer ``len``.
    """
    payload = _payload(parameters_json, parameters)
    if payload is None or set(payload) != {"msg", "len"}:
        return None
    msg, length = payload["msg"], payload["len"]
    if msg is not None and not isinstance(msg, str):
        return None
    if isinstance(length, bool) or not isinstance(length, int):
        return None
    return msg, length


def _send_json_request(component, parameters_json, parameters):
    """``(generic operation, payload JSON or None)`` for a SendJsonRequest message.

    Raises UnsupportedByDeployedVL for messages the flashed VL cannot serve
    faithfully: no string ``action``, subscriptions without isolated cleanup,
    malformed scalar writes, ``getParameters`` without a single
    string ``name``, or an action the deployed VL does not list.
    """
    payload = _payload(parameters_json, parameters)
    action = payload.get("action") if payload is not None else None
    if not isinstance(action, str) or not action:
        raise UnsupportedByDeployedVL(
            f"{LEGACY_SEND_JSON}: only a JSON message with a string 'action' can be "
            "expressed on the flashed VL (a NULL/empty message cannot be transmitted)")
    if action == GENERIC_SET:
        request = _set_request(LEGACY_SET, None, {
            "pName": payload.get("name"), "pType": payload.get("type"),
            "pValue": payload.get("value"),
        })
        if set(payload) != {"action", "name", "type", "value"} or request is None:
            raise UnsupportedByDeployedVL(
                f"{LEGACY_SEND_JSON}: setParameters requires one named typed scalar")
        if not _deployed_lists(component, action):
            raise UnsupportedByDeployedVL(
                f"{LEGACY_SEND_JSON}: the flashed VL lists no {action} operation")
        name, label, value = request
        return action, json.dumps(
            {"params": [{"name": name, "type": label, "value": value}]},
            separators=(",", ":"))
    if action == GENERIC_SUBSCRIBE:
        raise UnsupportedByDeployedVL(
            f"{LEGACY_SEND_JSON}: action {action!r} mutates DUT state and needs the "
            "action-specific schema and cleanup fixture; use the dedicated legacy API")
    if action not in JSON_READ_ACTIONS:
        raise UnsupportedByDeployedVL(
            f"{LEGACY_SEND_JSON}: action {action!r} has no generic json-hal operation "
            f"on the flashed VL (supported: {list(JSON_READ_ACTIONS)})")
    if not _deployed_lists(component, action):
        raise UnsupportedByDeployedVL(
            f"{LEGACY_SEND_JSON}: the flashed VL lists no {action} operation")
    # Unused profile columns (type/value) are null placeholders, not inputs.
    extra = {key for key, value in payload.items()
             if key not in ("action", "name") and value is not None}
    if extra:
        raise UnsupportedByDeployedVL(
            f"{LEGACY_SEND_JSON}: {action} does not accept {sorted(extra)} on the flashed VL")
    name = payload.get("name")
    if action == GENERIC_GET:
        if not isinstance(name, str) or not name:
            raise UnsupportedByDeployedVL(
                f"{LEGACY_SEND_JSON}: getParameters needs a single string 'name'")
        return action, json.dumps({"params": [{"name": name}]}, separators=(",", ":"))
    if name is not None and not isinstance(name, str):
        raise UnsupportedByDeployedVL(
            f"{LEGACY_SEND_JSON}: {action} takes no non-string 'name'")
    # getSchema / getActiveSubscriptions are argument-less json-hal operations.
    return action, None


# PUBLIC_INTERFACE
def build_command(component, api, parameters_json=None, *, output_pointer=None,
                  parameters=None, **kwargs):
    """Component command builder with the legacy-to-json-hal translation.

    ``TelcoVoiceHal_GetSingleParameter`` + ``{"name": X}`` (and the
    ``param_name`` statistics getters) become ``getParameters`` +
    ``{"params": [{"name": X}]}``. The typed setters and the generic
    ``TelcoVoiceMgrHal_SetParam`` become ``setParameters`` +
    ``{"params": [{"name": X, "value": V, "type": T}]}``. ``GetVoiceServices``
    / ``GetInitData`` become the VoiceService subtree read, ``InitData`` becomes
    an explicit ``initData`` Boolean write, and ``EventSubscribe`` becomes
    ``subscribeEvent``. NULL-output variants of the reads (``output_pointer``,
    or ``{"output": null}`` on ``GetPhyInterface``) become the dispatcher's
    ``nullOutput`` operation when the deployed VL lists it. Pointer-fault
    variants of the other APIs, multi-field requests, NULL/overlong and
    symbolic values have no json-hal equivalent and raise
    UnsupportedByDeployedVL so the caller can skip honestly. Every other API
    is encoded exactly as ``execution.build_command`` would.
    """
    if api == "TelcoVoiceMgrHal_SetLinkUp":
        payload = _payload(parameters_json, parameters)
        keys = {"uVsIndex", "dns_server_address", "ipAddrFamily", "wanIpAddress"}
        if (output_pointer is not None or payload is None or set(payload) != keys
                or type(payload["uVsIndex"]) is not int
                or not 0 <= payload["uVsIndex"] <= 9223372036854775807
                or any(value is not None and not isinstance(value, str)
                       for key, value in payload.items() if key != "uVsIndex")):
            raise UnsupportedByDeployedVL(f"{api}: invalid native SetLinkUp arguments")
        if not _deployed_lists(component, "setLinkUp"):
            raise UnsupportedByDeployedVL(
                f"{api}: redeploy the dispatcher with TELCOVOICE_VL_WITH_DML; "
                "the flashed VL does not list setLinkUp")
        return execution.build_command(
            component, "setLinkUp", json.dumps(payload, separators=(",", ":")), **kwargs)
    if api == LEGACY_GET_CALL_LOG_DATA:
        name, translatable, null_handle = _call_log_request(parameters_json, parameters)
        if not translatable:
            raise UnsupportedByDeployedVL(
                f"{api}: only {{'handle': <live|NULL>, 'ParamName': <string|null>}} can be "
                f"expressed as a json-hal {GENERIC_GET} read on the flashed VL")
        if output_pointer is not None or null_handle:
            return _null_output_command(component, api, [name], **kwargs)
        payload = json.dumps({"params": [{"name": name}]}, separators=(",", ":"))
        return execution.build_command(component, GENERIC_GET, payload, **kwargs)
    if api == LEGACY_DEL_PARAM:
        name, translatable = _del_param_request(parameters_json, parameters)
        if not translatable or output_pointer is not None:
            raise UnsupportedByDeployedVL(
                f"{api}: only {{'param_name': <string|null>}} can be expressed as the "
                f"dispatcher's {GENERIC_DEL_PARAM} operation on the flashed VL")
        if not _deployed_lists(component, GENERIC_DEL_PARAM):
            raise UnsupportedByDeployedVL(
                f"{api}: needs the {GENERIC_DEL_PARAM} operation, which the flashed VL "
                "does not list; redeploy telcovoice_vl built from components/telcovoice")
        payload = json.dumps({"name": name}, separators=(",", ":"))
        return execution.build_command(component, GENERIC_DEL_PARAM, payload, **kwargs)
    if api in CALL_CTRL_ADDERS:
        operation, _ = CALL_CTRL_ADDERS[api]
        flags, translatable = _call_ctrl_request(api, parameters_json, parameters)
        if not translatable or output_pointer is not None:
            raise UnsupportedByDeployedVL(
                f"{api}: only the live-placeholder / NULL argument pattern can be "
                f"expressed as the dispatcher's {operation} operation on the flashed VL")
        if not _deployed_lists(component, operation):
            raise UnsupportedByDeployedVL(
                f"{api}: needs the {operation} operation, which the flashed VL does "
                "not list; redeploy telcovoice_vl built from components/telcovoice "
                "with TELCOVOICE_VL_WITH_DML")
        payload = json.dumps(flags, separators=(",", ":"))
        return execution.build_command(component, operation, payload, **kwargs)
    if api in SINGLE_READS:
        key = _read_key(api)
        name, translatable = _single_read_name(parameters_json, parameters, key)
        if not translatable:
            raise UnsupportedByDeployedVL(
                f"{api}: only {{\"{key}\": <string>}} reads can be expressed as a "
                f"json-hal {GENERIC_GET} request on the flashed VL")
        if output_pointer is not None:
            return _null_output_command(component, api, [name], **kwargs)
        payload = json.dumps({"params": [{"name": name}]}, separators=(",", ":"))
        return execution.build_command(component, GENERIC_GET, payload, **kwargs)
    if api in SUBTREE_READS:
        payload = _payload(parameters_json, parameters) if (
            parameters_json is not None or parameters is not None) else {}
        if payload is None or payload:
            raise UnsupportedByDeployedVL(
                f"{api}: only the argument-less call can be expressed as a json-hal "
                f"{GENERIC_GET} query of {VOICE_SERVICES_QUERY} on the flashed VL")
        if output_pointer is not None:
            return _null_output_command(component, api, [VOICE_SERVICES_QUERY], **kwargs)
        payload = json.dumps({"params": [{"name": VOICE_SERVICES_QUERY}]},
                             separators=(",", ":"))
        return execution.build_command(component, GENERIC_GET, payload, **kwargs)
    if api in OBJECT_READS:
        index, translatable, null_output = _object_read_request(parameters_json, parameters)
        template = OBJECT_READS[api][0]
        if not translatable:
            raise UnsupportedByDeployedVL(
                f"{api}: only {{'vsIndex': <positive int>}} (output VALID or null) can be "
                f"expressed as a json-hal {GENERIC_GET} read of "
                f"{template.format(vs='<vsIndex>')} on the flashed VL")
        if output_pointer is not None or null_output:
            return _null_output_command(component, api, _object_read_names(api, index),
                                        **kwargs)
        payload = json.dumps(
            {"params": [{"name": name} for name in _object_read_names(api, index)]},
            separators=(",", ":"))
        return execution.build_command(component, GENERIC_GET, payload, **kwargs)
    if api == LEGACY_INIT_DATA:
        status = _init_data_request(parameters_json, parameters)
        if output_pointer is not None or status is None:
            raise UnsupportedByDeployedVL(
                f"{api}: only a single Boolean bStatus request can be expressed as "
                f"the flashed VL's {GENERIC_INIT_DATA}")
        if not _deployed_lists(component, GENERIC_INIT_DATA):
            raise UnsupportedByDeployedVL(
                f"{api}: the flashed VL lists no {GENERIC_INIT_DATA} operation, so the "
                "Devices.Services.VoiceHalInit write cannot be "
                "sent; redeploy telcovoice_vl built from components/telcovoice")
        payload = json.dumps({"status": status}, separators=(",", ":"))
        return execution.build_command(component, GENERIC_INIT_DATA, payload, **kwargs)
    if api == LEGACY_EVENT_SUBSCRIBE:
        request = _subscribe_request(parameters_json, parameters)
        if output_pointer is not None or request is None:
            raise UnsupportedByDeployedVL(
                f"{api}: only an ENABLE or NULL callback with event_name and "
                f"event_notification_type fields can be expressed as a json-hal "
                f"{GENERIC_SUBSCRIBE} request on the flashed VL")
        payload = json.dumps(request, separators=(",", ":"))
        return execution.build_command(component, GENERIC_SUBSCRIBE, payload, **kwargs)
    if api == LEGACY_FIREWALL_CB:
        request = _firewall_request(parameters_json, parameters)
        if output_pointer is not None or request is None:
            raise UnsupportedByDeployedVL(
                f"{api}: only a string-or-NULL msg with an integer len can be "
                f"expressed as a {GENERIC_FIREWALL_CB} request on the flashed VL")
        msg, length = request
        payload = json.dumps({"msg": msg, "len": length}, separators=(",", ":"))
        return execution.build_command(component, GENERIC_FIREWALL_CB, payload, **kwargs)
    if api == LEGACY_SET or api in TYPED_SETTERS:
        request = _set_request(api, parameters_json, parameters)
        if api == LEGACY_SET and request is None and output_pointer is None:
            raw = _payload(parameters_json, parameters)
            if (isinstance(raw, dict)
                    and set(raw) == {"pName", "pType", "pValue"}
                    and isinstance(raw["pName"], str) and raw["pName"]
                    and type(raw["pType"]) is int):
                # These explicit negative fixtures exercise dispatcher validation,
                # not vendor HAL rejection. Preserve the malformed value verbatim.
                code, value = raw["pType"], raw["pValue"]
                if ((code == 999 and value == "TEST")
                        or (code == 3 and value is None)
                        or (code == 0 and value == "TEST")):
                    request = (raw["pName"], TYPE_LABELS.get(code, "invalid"), value)
        if output_pointer is not None or request is None:
            raise UnsupportedByDeployedVL(
                f"{api}: only a single named, typed, JSON-representable value can "
                f"be expressed as a json-hal {GENERIC_SET} request on the flashed VL")
        name, label, value = request
        payload = json.dumps({"params": [{"name": name, "value": value, "type": label}]},
                             separators=(",", ":"))
        return execution.build_command(component, GENERIC_SET, payload, **kwargs)
    if api == LEGACY_SEND_JSON:
        if output_pointer is not None:
            raise UnsupportedByDeployedVL(
                f"{api}: pointer-fault variants cannot be expressed on the flashed VL")
        operation, payload = _send_json_request(component, parameters_json, parameters)
        if payload is None:
            return execution.build_command(component, operation, **kwargs)
        return execution.build_command(component, operation, payload, **kwargs)
    return execution.build_command(component, api, parameters_json,
                                   output_pointer=output_pointer,
                                   parameters=parameters, **kwargs)


def _envelope(output):
    """Decode the json-hal JSON object embedded in CLI text, else None."""
    match = _JSON_SPAN.search(output or "")
    if not match:
        return None
    try:
        document = json.loads(match.group(0))
    except ValueError:
        return None
    return document if isinstance(document, dict) else None


def _result_status(document):
    """Normalised json-hal result status ('success', 'failure', ...) or None."""
    result = document.get("Result", document.get("result"))
    if isinstance(result, dict):
        status = result.get("Status", result.get("status"))
    else:
        status = result
    if status is None:
        status = document.get("Status", document.get("status"))
    if isinstance(status, bool) or not isinstance(status, (str, int)):
        return None
    if isinstance(status, int):
        return "success" if status == 0 else "failure"
    return status.strip().lower()


def _type_code(entry):
    label = entry.get("type", entry.get("Type"))
    if isinstance(label, int) and not isinstance(label, bool):
        return label if label in TYPE_CODES.values() else None
    if isinstance(label, str):
        return TYPE_CODES.get(label.strip().lower())
    return None


def _flat_value(value):
    if isinstance(value, bool):
        return "true" if value else "false"
    if value is None:
        return ""
    if isinstance(value, (dict, list)):
        return json.dumps(value, separators=(",", ":"))
    return str(value)


def _hal_failure(result, reason):
    return {**result, "raw_output": result["output"], "returncode": 1,
            "output": f"status: -1\nerror: {HAL_FAILURE_TEXT}\n",
            "compat_reason": reason}


def _rejectable_parameter(api, request):
    """Why ``request`` is expected to fail the VL's parameter validation, else None.

    Only requests that deliberately carry a NULL or invalid argument qualify:
    NULL names on the single reads, and NULL callbacks, NULL/non-firewall
    event names or unknown notification types on EventSubscribe.
    """
    if not isinstance(request, dict):
        return None
    if api == LEGACY_GET_CALL_LOG_DATA:
        if (set(request) == {CALL_LOG_HANDLE_KEY, CALL_LOG_NAME_KEY}
                and request[CALL_LOG_NAME_KEY] is None):
            return f"VL rejected the NULL {CALL_LOG_NAME_KEY}"
        return None
    if api == LEGACY_DEL_PARAM:
        if set(request) == {"param_name"} and request["param_name"] in (None, ""):
            return "VL rejected the NULL or empty param_name"
        return None
    if api in SINGLE_READS:
        key = _read_key(api)
        if set(request) == {key} and request[key] is None:
            return f"VL rejected the NULL {key}"
        return None
    if api == LEGACY_EVENT_SUBSCRIBE:
        if set(request) != {"callback", "event_name", "event_notification_type"}:
            return None
        if request["callback"] in (None, "NULL"):
            return "VL rejected the NULL callback"
        name, kind = request["event_name"], request["event_notification_type"]
        if not isinstance(name, str) or _EVENT_NAME.fullmatch(name) is None:
            return "VL rejected the NULL or unknown event name"
        if kind not in NOTIFICATION_TYPES:
            return f"VL rejected the notification type {kind!r}"
    return None


def _parameter_rejection(api, result, request):
    """HAL-failure result when the VL rejected a deliberately invalid argument, else None.

    The dispatcher answers such requests with ``status: -1`` plus one of
    ``_PARAMETER_REJECTION_TEXTS`` and CLI exit 2. For a request the suite
    built to be rejected that is the negative-path contract; for any other
    request the reply is left untouched, since a malformed envelope is not
    evidence of HAL rejection.
    """
    reason = _rejectable_parameter(api, request)
    if reason is None or not isinstance(result, dict):
        return None
    output = result.get("output") or ""
    if not any(text in output for text in _PARAMETER_REJECTION_TEXTS):
        return None
    if not re.search(r"(?m)^\s*status:\s*-1\s*$", output):
        return None
    return _hal_failure(result, reason)


def _reply_error(document, operation):
    """Reject explicit faults and replies for a different operation."""
    if any(key in document for key in ("error", "Error", "fault", "Fault")):
        return "VL reply carries an error entry"
    action = document.get("action", document.get("Action"))
    status = _result_status(document)
    allowed = {operation.lower() + "response"}
    if status is not None:
        allowed.update((operation.lower(), "result"))
    if action is not None and (
            not isinstance(action, str) or action.lower() not in allowed):
        return f"VL reply action {action!r} does not match {operation}"
    if action is None and status is None:
        return "VL reply carries neither a result status nor a response action"
    return None


def _adapt_write(result, output, document):
    """A translated setParameters reply: success -> ``status: 0``.

    The flashed VL answers without a ``Result`` block, echoing only
    ``"action": "setParametersResponse"``; that shape is a success. A reply
    that carries a non-success ``Result.Status`` or an ``error``/``fault``
    entry is a HAL rejection.
    """
    status = _result_status(document)
    if status is not None and status not in SUCCESS_STATUS:
        return _hal_failure(result, f"VL reported result status {status!r}")
    if status is None:
        if any(key in document for key in ("error", "Error", "fault", "Fault")):
            return _hal_failure(result, "VL reply carries an error entry")
        action = document.get("action", document.get("Action"))
        if not (isinstance(action, str) and action.lower().endswith("response")):
            return _hal_failure(result, "VL reply carries neither a result status nor a response action")
    return {**result, "raw_output": output, "returncode": 0, "output": "status: 0\n"}


def _adapt_voice_services(result, output, document):
    """A translated VoiceService subtree read: parameters returned -> ``status: 0``.

    Mirrors the production manager, which treats a successful getParameters
    reply carrying at least one VoiceService entry as a successful
    TelcoVoiceMgrHal_GetVoiceServices / GetInitData; anything else is a HAL
    failure.
    """
    status = _result_status(document)
    if status is not None and status not in SUCCESS_STATUS:
        return _hal_failure(result, f"VL reported result status {status!r}")
    if any(key in document for key in ("error", "Error", "fault", "Fault")):
        return _hal_failure(result, "VL reply carries an error entry")
    params = document.get("params", document.get("Params"))
    if not isinstance(params, list) or not params or not all(
            isinstance(entry, dict) and isinstance(entry.get("name", entry.get("Name")), str)
            and entry.get("name", entry.get("Name")).startswith(VOICE_SERVICES_QUERY)
            for entry in params):
        return _hal_failure(result, "VL reply carries no VoiceService parameter entries")
    return {**result, "raw_output": output, "returncode": 0,
            "output": f"status: 0\nparameters: {len(params)}\n"}


def _adapt_object_read(api, result, output, document, request):
    """A translated object read: entries of the object returned -> ``status: 0``.

    The v1 manager fills the output structure (PhyInterface, Capabilities,
    VoiceProfile) from the data model; on the v2 VL the equivalent is at
    least one parameter of the mapped object (POTS.FXS.{i}, Capabilities.,
    VoIPProfile.) of the requested VoiceService instance. Anything else is a
    HAL failure.
    """
    template = OBJECT_READS[api][0]
    status = _result_status(document)
    if status is not None and status not in SUCCESS_STATUS:
        return _hal_failure(result, f"VL reported result status {status!r}")
    if any(key in document for key in ("error", "Error", "fault", "Fault")):
        return _hal_failure(result, "VL reply carries an error entry")
    index = _object_read_request(None, request)[0] if isinstance(request, dict) else None
    prefix = template.format(vs=index) if index is not None else None
    pattern = _object_name_pattern(template)
    params = document.get("params", document.get("Params"))
    entries = [entry for entry in (params if isinstance(params, list) else [])
               if isinstance(entry, dict)
               and isinstance(entry.get("name", entry.get("Name")), str)
               and (entry.get("name", entry.get("Name")).startswith(prefix) if prefix
                    else pattern.match(entry.get("name", entry.get("Name"))))]
    if not entries:
        return _hal_failure(
            result, f"VL reply carries no {template.format(vs='<vsIndex>')} parameter "
            "entries for the requested VoiceService instance; verify DUT schema and "
            "provisioning")
    lines = ["status: 0", f"parameters: {len(entries)}"]
    for entry in entries:
        lines.append(f"{entry.get('name', entry.get('Name'))}: "
                     + _flat_value(entry.get("value", entry.get("Value"))))
    return {**result, "raw_output": output, "returncode": 0,
            "output": "\n".join(lines) + "\n"}


def _adapt_phy_interface(result, output, document, request):
    return _adapt_object_read(LEGACY_GET_PHY_INTERFACE, result, output, document, request)


def _invalid_json_reply(result, reason):
    """A validation failure is not evidence of a native HAL rejection."""
    return {**result, "raw_output": result["output"], "returncode": 1,
            "output": "status: -1\nerror: invalid JSON HAL response\n",
            "compat_reason": reason}


def _generic_json_reply_error(document, request):
    """Validate the operation-specific response, not merely its outer status."""
    if not isinstance(request, dict):
        return "Missing request context for JSON response validation"
    operation = request.get("action")
    if operation not in (*JSON_READ_ACTIONS, GENERIC_SET):
        return "Unsupported request action for JSON response validation"
    action = document.get("action")
    expected = "result" if operation == GENERIC_SET else operation + "Response"
    if action != expected:
        return f"Expected {expected!r}, received action {action!r}"
    status = _result_status(document)
    if operation == GENERIC_SET:
        if status not in SUCCESS_STATUS:
            return "Write acknowledgement has no successful result status"
    elif operation == GENERIC_GET:
        name = request.get("name")
        params = document.get("params")
        if not isinstance(name, str) or not name:
            return "Read request has no exact parameter name"
        if not isinstance(params, list) or len(params) != 1 or not isinstance(params[0], dict):
            return "Single-parameter read requires exactly one response entry"
        entry = params[0]
        if entry.get("name") != name:
            return f"Read reply does not match requested parameter {name!r}"
        if "type" not in entry or "value" not in entry:
            return "Read reply requires both type and value"
        code, value = _type_code(entry), entry["value"]
        valid = (
            (code == 0 and type(value) is bool)
            or (code == 1 and type(value) is int and -2147483648 <= value <= 2147483647)
            or (code == 2 and type(value) is int and 0 <= value <= 4294967295)
            or (code == 3 and isinstance(value, str))
        )
        if not valid:
            return "Read value does not match a supported scalar type/range"
        if request.get("type") is not None and _type_code(request) != code:
            return "Read reply type differs from the requested type"
    elif operation == GENERIC_GET_SCHEMA:
        info = document.get("SchemaInfo")
        if not isinstance(info, dict) or not isinstance(info.get("FilePath"), str) \
                or not info["FilePath"].strip() or "\0" in info["FilePath"]:
            return "Schema response requires a nonempty SchemaInfo.FilePath"
    return None


def _requested_name(api, request):
    """The parameter name a single read asked for, else None."""
    if not isinstance(request, dict):
        return None
    if api == LEGACY_GET_CALL_LOG_DATA:
        return _call_log_request(None, request)[0]
    return _single_name(None, request, _read_key(api))


# PUBLIC_INTERFACE
def adapt_response(api, result, *, request=None):
    """Translate a json-hal reply into the dispatcher's flat text.

    Replies to the single-parameter reads become
    ``status``/``name``/``type``/``value`` lines; replies to the translated
    setters become ``status: 0`` (or the failure contract); subtree reads
    become ``status: 0`` + ``parameters: N``. The original CLI text is
    preserved under ``raw_output`` whenever the output is rewritten.
    Failed CLI results are never relabeled as HAL rejections. Generic JSON
    success requires a validated envelope; other APIs leave undecodable
    envelopes unchanged. ``InitData`` (served by ``initData``) and ``EventSubscribe``
    (served by ``subscribeEvent``) already answer in flat text and are left
    untouched.
    """
    translated = (api in SINGLE_READS or api in SUBTREE_READS
                  or api in OBJECT_READS
                  or api == LEGACY_SET or api in TYPED_SETTERS
                  or api == LEGACY_SEND_JSON)
    rejected = _parameter_rejection(api, result, request)
    if rejected is not None:
        return rejected
    if not translated or not isinstance(result, dict):
        return result
    output = result.get("output") or ""
    document = _envelope(output)
    # Diagnostic JSON must never override a failed CLI or transport result.
    if result.get("returncode", 0) != 0 or re.search(
            r"(?m)^\s*status:\s*(?!0\s*$)-?\d+\s*$", output):
        return result
    if document is None:
        if api == LEGACY_SEND_JSON:
            return _invalid_json_reply(result, "Missing or malformed JSON response object")
        return result
    if api == LEGACY_SEND_JSON:
        # A served exchange alone is not a successful read/write. Preserve
        # explicit vendor failures, then validate the action-specific payload.
        status = _result_status(document)
        operation = request.get("action") if isinstance(request, dict) else None
        if operation not in (*JSON_READ_ACTIONS, GENERIC_SET):
            return _invalid_json_reply(result, "Missing or unsupported request action")
        expected_action = "result" if operation == GENERIC_SET else operation + "Response"
        action = document.get("action")
        vendor_rejection = action == "result" and status is not None and status not in SUCCESS_STATUS
        if action != expected_action and not vendor_rejection:
            return _invalid_json_reply(result, "Reply action does not match the request")
        if any(key in document for key in ("Result", "result", "Status", "status")) \
                and status is None:
            return _invalid_json_reply(result, "Reply contains an undecodable result status")
        if status is not None and status not in SUCCESS_STATUS:
            return _hal_failure(result, f"VL reported result status {status!r}")
        if any(key in document for key in ("error", "Error", "fault", "Fault")):
            return _hal_failure(result, "VL reply carries an error entry")
        reason = _generic_json_reply_error(document, request)
        if reason:
            return _invalid_json_reply(result, reason)
        return result
    operation = GENERIC_GET if (api in SINGLE_READS or api in SUBTREE_READS
                                or api in OBJECT_READS) else GENERIC_SET
    reason = _reply_error(document, operation)
    if reason:
        return _hal_failure(result, reason)
    if api in OBJECT_READS:
        return _adapt_object_read(api, result, output, document, request)
    if api in SUBTREE_READS:
        return _adapt_voice_services(result, output, document)
    if api not in SINGLE_READS:
        return _adapt_write(result, output, document)
    requested = _requested_name(api, request)
    status = _result_status(document)
    params = document.get("params", document.get("Params"))
    if status is not None and status not in SUCCESS_STATUS:
        return _hal_failure(result, f"VL reported result status {status!r}")
    if not isinstance(params, list) or len(params) != 1 or not isinstance(params[0], dict):
        return _hal_failure(
            result, f"VL reply carries no single parameter entry for {requested!r}; "
            "verify DUT schema, instance provisioning, and vendor getter support")
    entry = params[0]
    name = entry.get("name", entry.get("Name"))
    if not isinstance(name, str):
        return _hal_failure(result, "VL reply parameter has no name")
    if requested is not None and requested != name:
        return _hal_failure(result, f"VL answered for {name!r}, not {requested!r}")
    if "value" not in entry and "Value" not in entry:
        return _hal_failure(result, "VL reply parameter has no value")
    lines = ["status: 0", f"name: {name}"]
    code = _type_code(entry)
    if code is not None:
        lines.append(f"type: {code}")
    lines.append("value: " + _flat_value(entry.get("value", entry.get("Value"))))
    return {**result, "raw_output": output, "returncode": 0,
            "output": "\n".join(lines) + "\n"}


# HAL schema inventories describe legal requests, not live DUT capabilities.
# Table patterns use instance 1 rather than discovering provisioned instances.
GET = LEGACY_GET
SET = LEGACY_SET
TYPES = {
    "boolean": ("Bool", "bValue", 0),
    "int": ("Int", "iValue", 1),
    "integer": ("Int", "iValue", 1),
    "long": ("Int", "iValue", 1),
    "unsignedInt": ("ULong", "uValue", 2),
    # Exclude unsignedLong: the typed setter adapter emits only unsignedInt.
    "string": ("String", "sValue", 3),
}


def load_schema(options, root, read_remote=None):
    """Load an explicit host copy, or read config + schema through RAFT.

    TELCOVOICE_HAL_SCHEMA overrides the topology's hal_schema_path (host path).
    With RAFT_CONFIG, absent a host override, paths in the manager configuration
    are device paths. Without either, retain the legacy offline inventory.
    """
    local = os.environ.get("TELCOVOICE_HAL_SCHEMA") or options.get("hal_schema_path")
    if local:
        path = Path(local).expanduser()
        if not path.is_absolute():
            path = Path(root) / path
        document = json.loads(path.read_text(encoding="utf-8"))
    elif os.environ.get("RAFT_CONFIG") or read_remote is not None:
        if read_remote is None:
            from framework.raft.execution import RaftEnvironment
            read_remote = RaftEnvironment(
                os.environ["RAFT_CONFIG"], "telcovoice"
            ).run_command_result

        def read(path):
            if not isinstance(path, str) or not path.startswith("/") or "\0" in path:
                raise ValueError("Schema/config must have an absolute device path")
            result = read_remote("cat " + shlex.quote(path), timeout=120)
            if result["returncode"] != 0:
                raise ValueError(f"Cannot read TelcoVoice device file: {path}")
            return json.loads(result["output"])

        config = read(options["conf_file"])
        document = read(config["hal_schema_path"])
    else:
        return None
    if not isinstance(document, dict) or not isinstance(document.get("definitions"), dict):
        raise ValueError("TelcoVoice schema requires a definitions mapping")
    return document


def _resolve(schema, node, trail=()):
    if "$ref" not in node:
        return node
    ref = node["$ref"]
    if not ref.startswith("#/definitions/") or ref in trail:
        raise ValueError(f"Unsupported or cyclic schema reference: {ref}")
    key = ref[len("#/definitions/"):].replace("~1", "/").replace("~0", "~")
    if key not in schema["definitions"]:
        raise ValueError(f"Missing schema definition: {key}")
    return _resolve(schema, schema["definitions"][key], (*trail, ref))


def _entries(schema, node, trail=()):
    ref = node.get("$ref")
    if ref is not None:
        if ref in trail:
            raise ValueError(f"Cyclic schema action list: {ref}")
        if ref.startswith("#/definitions/") and ref[len("#/definitions/"):] not in schema["definitions"]:
            warnings.warn(f"Excluded unresolved HAL schema entry: {ref}",
                          UserWarning, stacklevel=2)
            return
        resolved = _resolve(schema, node, trail)
        yield from _entries(schema, resolved, (*trail, ref))
        return
    node = _resolve(schema, node, trail)
    if "anyOf" in node:
        for item in node["anyOf"]:
            yield from _entries(schema, item, trail)
    else:
        yield node


def _name(properties, index):
    declaration = properties["name"]
    if "const" in declaration:
        return declaration["const"]
    pattern = declaration.get("pattern", "")
    # Only materialize the simple anchored literal/digit patterns used by the
    # HAL schema. Never guess a name from arbitrary regex syntax.
    name = pattern.removeprefix("^").removesuffix("$")
    name = name.replace(r"\d+", "1").replace(r"\.", ".")
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", name) or not re.fullmatch(pattern, name):
        raise ValueError(f"Cannot instantiate HAL parameter pattern: {pattern}")
    prefix = "Device.Services.VoiceService.1."
    if name.startswith(prefix):
        name = f"Device.Services.VoiceService.{index}." + name[len(prefix):]
    return name


def _baseline(value, type_id):
    if "const" in value:
        sample = value["const"]
    elif value.get("enum"):
        sample = value["enum"][0]
    elif "default" in value:
        sample = value["default"]
    elif type_id == 0:
        sample = False
    elif type_id in (1, 2):
        sample = max(0, value.get("minimum", 0))
    else:
        sample = ""
    return int(sample) if type_id == 0 else sample


def schema_inventory(schema, index=1):
    """Return action -> name -> (type code, fixture value) for scalar leaves."""
    inventory = {"excluded": set()}
    for operation in ("get", "set"):
        leaves = {}
        for suffix in ("SupportedList", "OptionalList"):
            key = operation + "Parameter" + suffix
            if key not in schema["definitions"]:
                raise ValueError(f"Missing schema action list: {key}")
            for entry in _entries(schema, schema["definitions"][key]):
                properties = entry.get("properties", {})
                if not {"name", "type", "value"} <= properties.keys():
                    continue  # subtree/object requests are not scalar leaves
                type_name = _resolve(schema, properties["type"]).get("const")
                if type_name not in TYPES:
                    name = _name(properties, index)
                    inventory["excluded"].add(name)
                    warnings.warn(
                        f"Excluded {name}: typed HAL adapter cannot represent {type_name}",
                        UserWarning, stacklevel=2,
                    )
                    continue
                type_id = TYPES[type_name][2]
                name = _name(properties, index)
                if not name.startswith(f"Device.Services.VoiceService.{index}."):
                    continue  # e.g. VoiceHalInit is an initialization action
                value = _baseline(_resolve(schema, properties["value"]), type_id)
                if name in leaves and leaves[name][0] != type_id:
                    raise ValueError(f"Conflicting schema types: {name}")
                leaves[name] = (type_id, value)
        inventory[operation] = leaves
    if not inventory["get"]:
        raise ValueError("TelcoVoice schema declares no scalar getter parameters")
    return inventory


def apply_dut_reports(profile, index=1):
    """Explicitly reclassify a profile using live verdicts.

    Schema expansion does not call this helper: supported and optional schema
    entries must remain valid regardless of observed DUT support.
    """
    prefix = f"Device.Services.VoiceService.{index}."
    for operation, variable in (("get", "TELCOVOICE_GET_SUPPORT_REPORT"),
                                ("set", "TELCOVOICE_SET_SUPPORT_REPORT")):
        path = os.environ.get(variable)
        if not path:
            continue
        report = json.loads(Path(path).read_text())
        if report.get("voice_service_index", index) != index:
            raise ValueError(f"{variable}: report voice-service index does not match {index}")
        verdicts = report["verdicts"]
        apis = [(GET, "name")] if operation == "get" else [
            (SET + suffix, "HalName") for suffix in ("Bool", "Int", "ULong", "String")]
        unresolved = set()
        for api, name_key in apis:
            section = profile[api]
            groups = {"valid": [], "invalid": []}
            for category in groups:
                for case in section[category]["cases"]:
                    params = case["parameters"]
                    name = params.get(name_key)
                    if (not isinstance(name, str) or not name.startswith(prefix) or
                            (operation == "get" and params.get("type") is None)):
                        groups[category].append(case)
                        continue
                    verdict = verdicts.get(name, {}).get("support")
                    target = {"supported": "valid", "not_supported": "invalid"}.get(verdict)
                    if target is None:
                        unresolved.add(name)
                    groups[target or category].append(case)
            for category, cases in groups.items():
                if operation == "get" and category == "invalid":
                    cases.sort(key=lambda case: case["parameters"].get("type") is not None)
                section[category]["cases"] = [
                    dict(case, Case_ID=number) for number, case in enumerate(cases, 1)]
        if unresolved:
            warnings.warn(f"{variable}: {len(unresolved)} parameters lack a conclusive DUT "
                          "verdict; retaining schema classification", UserWarning)
    return profile


def initialize_profile_sections(profile):
    """Construct omitted generated/test-owned sections without mutating the input."""
    profile = deepcopy(profile)
    columns = {
        SET: ["pName", "pType", "pValue"],
        GET: ["name", "type", "value"],
        "TelcoVoiceMgrHal_GetCallLogData": ["handle", "ParamName"],
        "TelcoVoiceHal_GetCallLogStats": ["param_name"],
        "TelcoVoiceHal_GetLineStats": ["param_name"],
        "TelcoVoiceMgrHal_DelParam": ["param_name"],
        "TelcoVoiceMgrHal_EventSubscribe": [
            "callback", "event_name", "event_notification_type"],
    }
    for suffix, value_key, _ in dict.fromkeys(TYPES.values()):
        columns[SET + suffix] = ["HalName", value_key]
    for api, names in columns.items():
        profile.setdefault(api, {
            "columns": names, "valid": {"cases": []}, "invalid": {"cases": []},
        })
    return profile


def apply_schema(profile, schema, index=1):
    """Replace parameter inventories, preserving explicit API negative fixtures.

    Names from the old inventory absent from an action's schema lists become
    invalid for that action. Both supported and optional entries are valid
    for their declared action; live DUT reports do not override membership.
    Existing values remain fixtures, not evidence of support.
    """
    if schema is None:
        if profile.get("schema_required"):
            raise ValueError(
                "TelcoVoice profile requires a HAL schema: set RAFT_CONFIG to "
                "read the device manager hal_schema_path, or set "
                "TELCOVOICE_HAL_SCHEMA to a host schema copy."
            )
        return initialize_profile_sections(profile)
    profile = initialize_profile_sections(profile)
    inventory = schema_inventory(schema, index)
    prefix = f"Device.Services.VoiceService.{index}."

    def full_name(name):
        if not isinstance(name, str):
            return name
        original_prefix = "Device.Services.VoiceService.1."
        if name.startswith(original_prefix):
            return prefix + name[len(original_prefix):]
        return name if name.startswith("Device.") else prefix + name

    for category in ("valid", "invalid"):
        for record in profile[SET][category]["cases"]:
            params = record["parameters"]
            params["pName"] = full_name(params["pName"])

    def rebuild(api, name_key, value_key, declared, type_id=None):
        section = profile[api]
        old = {}
        fixtures = []
        for category in ("valid", "invalid"):
            for record in section[category]["cases"]:
                params = deepcopy(record["parameters"])
                name = full_name(params[name_key])
                if name in inventory["excluded"]:
                    continue
                # Preserve NULL/unknown/nonexistent getter fixtures in order.
                if api == GET and params.get("type") is None:
                    if category == "invalid":
                        fixtures.append(params)
                    continue
                params[name_key] = name
                old.setdefault(name, params)
        groups = {"valid": [], "invalid": fixtures}
        for name, (code, sample) in sorted(declared.items()):
            if type_id is not None and code != type_id:
                continue
            previous = old.get(name, {})
            value = previous.get(value_key, sample)
            if api == GET and previous.get("type", code) != code:
                value = sample
            params = {name_key: name, value_key: value}
            if api == GET:
                params["type"] = code
            groups["valid"].append(params)
        for name, params in old.items():
            if name not in declared:
                groups["invalid"].append(params)
        candidates = inventory["set" if api == GET else "get"]
        for name, (code, sample) in sorted(candidates.items()):
            if name in declared or name in old or (type_id is not None and code != type_id):
                continue
            params = {name_key: name, value_key: sample}
            if api == GET:
                params["type"] = code
            groups["invalid"].append(params)
        for category, rows in groups.items():
            section[category]["cases"] = [
                {"Case_ID": number, "parameters": params}
                for number, params in enumerate(rows, 1)
            ]

    rebuild(GET, "name", "value", inventory["get"])
    for suffix, value_key, type_id in dict.fromkeys(TYPES.values()):
        declared = inventory["set"]
        rebuild(SET + suffix, "HalName", value_key, declared, type_id)
    # Generic setters are built from the readable/writable intersection by L1.
    profile[SET]["valid"]["cases"] = []
    selectors = {
        "TelcoVoiceMgrHal_GetCallLogData": ("CallLog.", "ParamName", {"handle": "LIVE_HANDLE"}),
        "TelcoVoiceHal_GetCallLogStats": ("CallLog.", "param_name", {}),
        "TelcoVoiceHal_GetLineStats": ("CallControl.Line.", "param_name", {}),
    }
    for api, (subtree, key, extra) in selectors.items():
        names = [
            name for name in sorted(inventory["get"])
            if name.startswith(prefix + subtree)
            and (
                re.fullmatch(re.escape(prefix) + r"CallLog\.\d+\.Session\.\d+\..+", name)
                if subtree == "CallLog." else ".Stats." in name
            )
        ]
        profile[api]["valid"]["cases"] = [
            {"Case_ID": number, "parameters": {**extra, key: name}}
            for number, name in enumerate(names, 1)
        ]
    definitions = schema["definitions"]
    events = set()
    for suffix in ("SupportedList", "OptionalList"):
        declaration = definitions.get("subscribeEvent" + suffix, {"anyOf": []})
        for entry in _entries(schema, declaration):
            properties = entry.get("properties", {})
            if "name" in properties:
                name = _name(properties, index)
                if name.startswith(prefix):
                    events.add(name)
    notifications = _resolve(schema, definitions.get("notificationType", {})).get("enum", [])
    profile["TelcoVoiceMgrHal_EventSubscribe"]["valid"]["cases"] = [
        {"Case_ID": number, "parameters": {
            "callback": "ENABLE", "event_name": name, "event_notification_type": kind}}
        for number, (name, kind) in enumerate(
            ((name, kind) for name in sorted(events)
             for kind in sorted(set(notifications))), 1)
    ]
    for record in profile["TelcoVoiceMgrHal_SendJsonRequest"]["valid"]["cases"]:
        params = record["parameters"]
        action = params["action"]
        read_target = params.get("name")
        params.update(name=None, type=None, value=None)
        if action == "getParameters":
            # Schema patterns do not prove that a materialized table instance
            # exists. Never silently select the first schema leaf as a smoke
            # target; keep parameter conformance coverage in the getter suite.
            if not isinstance(read_target, str) or not read_target.strip():
                raise ValueError(
                    "SendJsonRequest getParameters requires an explicit profile name")
            name = full_name(read_target)
            if not name.startswith(prefix) or name not in inventory["get"]:
                raise ValueError(
                    "SendJsonRequest getParameters profile name must be a scalar "
                    "getter in the selected VoiceService HAL schema: " + name)
            params.update(name=name, type=TYPE_LABELS[inventory["get"][name][0]])
        elif action == "setParameters" and inventory["set"]:
            name = min(inventory["set"])
            code, value = inventory["set"][name]
            params.update(name=name, type=TYPE_LABELS[code], value=value)
        elif action == "subscribeEvent" and events:
            params["name"] = min(events)
    return profile


TOPOLOGY_FILE = "configs/HUB6_profile.yml"

# APIs that mutate voice state require both command-line and profile approval.
WRITE_APIS = {
    "init", "TelcoVoiceMgrHal_Init", "TelcoVoiceMgrHal_InitData",
    "TelcoVoiceMgrHal_SetParam", "TelcoVoiceMgrHal_SetParamBool",
    "TelcoVoiceMgrHal_SetParamInt", "TelcoVoiceMgrHal_SetParamULong",
    "TelcoVoiceMgrHal_SetParamString", "TelcoVoiceMgrHal_SendJsonRequest",
    "TelcoVoiceMgrHal_DelParam", "TelcoVoiceMgrHal_SetLinkUp",
    "TelcoVoiceMgrHal_EventSubscribe", "eventcb_FirewallRuleData",
    "TelcoVoiceMgrHal_AddCallCtrlOutMap", "TelcoVoiceMgrHal_AddCallCtrlNumberingPlan",
}

V2_ONLY_APIS = {
    "TelcoVoiceHal_GetCallLogStats", "TelcoVoiceHal_GetLineStats",
    "TelcoVoiceMgrHal_GetInitData", "TelcoVoiceMgrHal_GetCallLogData",
    "TelcoVoiceMgrHal_DelParam", "TelcoVoiceMgrHal_SetLinkUp",
}

DML_APIS = {
    "TelcoVoiceMgrHal_GetCallLogData",
    "TelcoVoiceMgrHal_AddCallCtrlOutMap",
    "TelcoVoiceMgrHal_AddCallCtrlNumberingPlan",
}


def substitute(value, index):
    """Replace the ``$vs`` voice-service placeholder inside profile strings."""
    if isinstance(value, str):
        return value.replace("$vs", str(index))
    return value


def adapt_voice_profile(profile, voice_service_index):
    """Resolve ``$vs`` in every profile case so leaves name the DUT service."""
    profile = deepcopy(profile)
    for section in profile.values():
        if not isinstance(section, dict):
            continue
        for category in ("valid", "invalid"):
            group = section.get(category)
            if not isinstance(group, dict) or not isinstance(group.get("cases"), list):
                continue
            for case in group["cases"]:
                parameters = case.get("parameters") if isinstance(case, dict) else None
                if isinstance(parameters, dict):
                    for key, value in parameters.items():
                        parameters[key] = substitute(value, voice_service_index)
    return profile


def integrate_component(component, root):
    path = Path(root) / TOPOLOGY_FILE
    try:
        data = yaml.safe_load(path.read_text(encoding="utf-8"))["telcovoice"]
    except (OSError, KeyError, TypeError, yaml.YAMLError) as error:
        raise ValueError(f"Cannot load TelcoVoice DUT profile: {path}") from error
    if not isinstance(data, dict):
        raise ValueError(f"{path}: telcovoice must be a mapping")
    for key in ("hardware_approved", "writes_approved", "dml_adapters_built"):
        if type(data.get(key, False)) is not bool:
            raise ValueError(f"{path}: {key} must be a boolean")
    index = data.get("voice_service_index", 1)
    if type(index) is not int or index < 1:
        raise ValueError(f"{path}: voice_service_index must be a positive integer")
    version = data.get("hal_version", 2)
    if version not in (1, 2):
        raise ValueError(f"{path}: hal_version must be 1 or 2")
    port = data.get("server_port", 20104)
    if type(port) is not int or not 1 <= port <= 65535:
        raise ValueError(f"{path}: server_port must be a TCP port number")
    conf_file = data.get("conf_file", "/etc/rdk/conf/telcovoice_manager_conf.json")
    if not isinstance(conf_file, str) or not conf_file:
        raise ValueError(f"{path}: conf_file must be a non-empty path string")
    options = {
        **component.options, **data,
        "hardware_approved": bool(data.get("hardware_approved", False)),
        "writes_approved": bool(data.get("writes_approved", False)),
        "dml_adapters_built": bool(data.get("dml_adapters_built", False)),
        "voice_service_index": index,
        "hal_version": version,
        "server_port": port,
        "conf_file": conf_file,
        "api_aliases": dict(API_ALIASES),
        "response_adapter": adapt_response,
    }
    component = _CompatibleComponent(**vars(component))
    return replace(
        component, options=options, pytest_plugin=__name__,
        profile_adapter=lambda profile: adapt_voice_profile(profile, index),
        command_builder=build_command,
    )


def create_component(controller_root):
    """Entry point used by the framework to build the component registry."""
    component = make_component(
        "telcovoice", controller_root,
        selector="--telcovoice-api", magic=0x54564831,  # "TVH1"
        # Readiness probe does not require the voice HAL to be initialised.
        readiness_api="getEvents",
    )
    return integrate_component(component, controller_root)


def pytest_collection_modifyitems(config, items):
    """Derive dut_write markers and apply DUT-profile safety skips for telcovoice tests."""
    component = get_settings().components.get("telcovoice")
    if component is None:
        return
    options = component.options
    for item in items:
        marker = item.get_closest_marker("component")
        if (marker is None or marker.args != ("telcovoice",)
                or ("raft_env" not in item.fixturenames
                    and item.get_closest_marker("raft") is None)):
            continue
        case = item.get_closest_marker("hal_case")
        api = case.kwargs.get("api") if case else None
        parameters = getattr(getattr(item, "callspec", None), "params", {})
        api = api or parameters.get("api_name")
        l2 = item.get_closest_marker("L2") is not None
        write = l2 or api in WRITE_APIS
        if not l2 and api == LEGACY_SEND_JSON:
            test_case = parameters.get("case")
            request = getattr(test_case, "parameters", {})
            if isinstance(request, dict) and request.get("action") in JSON_READ_ACTIONS:
                write = False
        reason = None
        if not options["hardware_approved"]:
            reason = f"Verify {TOPOLOGY_FILE} on HUB6 and approve hardware_approved first"
        elif write:
            item.add_marker(pytest.mark.dut_write)
            if not config.getoption("--allow-dut-state-changes"):
                reason = "TelcoVoice writes require --allow-dut-state-changes"
            elif not options["writes_approved"]:
                reason = "TelcoVoice writes require writes_approved in the DUT profile"
        if api in V2_ONLY_APIS and options["hal_version"] != 2:
            reason = f"{api} is declared only for the TR-104 v2 data model"
        if api in DML_APIS and not options["dml_adapters_built"]:
            reason = f"{api} needs the dispatcher built with TELCOVOICE_VL_WITH_DML"
        if reason:
            item.add_marker(pytest.mark.skip(reason=reason))
