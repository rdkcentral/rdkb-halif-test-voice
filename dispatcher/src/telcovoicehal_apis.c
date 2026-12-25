#define _POSIX_C_SOURCE 200809L
#include "telcovoicehal_apis.h"
#include <json_hal_client.h>
#ifdef TELCOVOICE_VL_WITH_DML
/* Enabled by --enable-dml; these are real TelcoVoiceManager SDK APIs. */
#include <telcovoicemgr_dml_hal.h>
#endif
#include <pthread.h>
#include <limits.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

static int initialized, ready;
static hal_config_t config;
enum exchange_result {
    EXCHANGE_REJECTED = -1,
    EXCHANGE_FAILED = 0,
    EXCHANGE_OK = 1
};
/* Dispatcher calls are serialized; never written by the event callback. */
static const char *failure_reason = "unspecified JSON HAL failure";
static pthread_mutex_t event_lock = PTHREAD_MUTEX_INITIALIZER;
static unsigned long event_count;
static char last_event[2048];

static int message(char *out, size_t cap, int status, const char *text)
{
    int n = snprintf(out, cap, "status: %d\n%s\n",
                     status == VL_OK ? 0 : -1, text);
    if (n < 0 || (size_t)n >= cap) {
        snprintf(out, cap, "status: -1\nerror: response too large\n");
        return VL_HAL_ERROR;
    }
    return status;
}

static int invalid(char *out, size_t cap)
{
    return message(out, cap, VL_INVALID_REQUEST, "error: invalid or unknown API fields");
}

static int failure(const char *stage, char *out, size_t cap)
{
    char text[512];
    snprintf(text, sizeof text,
             "error: JSON HAL initialization, transport, or vendor result failure\n"
             "stage: %s\nreason: %s", stage, failure_reason);
    return message(out, cap, VL_HAL_ERROR, text);
}

static const char *string_field(json_object *obj, const char *key)
{
    json_object *v;
    if (!json_object_object_get_ex(obj, key, &v) ||
        !json_object_is_type(v, json_type_string)) return NULL;
    /* Reject embedded NULs before passing values to C APIs. */
    if ((size_t)json_object_get_string_len(v) != strlen(json_object_get_string(v)))
        return NULL;
    return json_object_get_string(v);
}

static void record_event(const char *msg, const int length)
{
    size_t n = length > 0 ? (size_t)length : 0;
    if (n >= sizeof(last_event)) n = sizeof(last_event) - 1;
    pthread_mutex_lock(&event_lock);
    ++event_count;
    if (msg && n) memcpy(last_event, msg, n);
    else n = 0;
    last_event[n] = '\0';
    pthread_mutex_unlock(&event_lock);
}

void telcovoicehal_shutdown(void)
{
    /* Only called on the dispatcher thread, never from the event callback. */
    if (initialized) json_hal_client_terminate();
    initialized = ready = 0;
}

static int exchange(json_object *request, const char *expected,
                    json_object **reply, int init_diagnostics)
{
    const char *action;
    int rc;
    json_bool success = 0;
    *reply = NULL;
    if (!json_hal_is_client_connected()) {
        failure_reason = "JSON HAL client disconnected before exchange";
        if (init_diagnostics)
            fprintf(stderr, "[telcovoice:init] exchange skipped: client disconnected\n");
        ready = 0;
        return 0;
    }
    if (strlen(json_object_to_json_string_ext(request, JSON_C_TO_STRING_PLAIN)) >= 16384) {
        failure_reason = "JSON HAL request exceeds the exchange size limit";
        if (init_diagnostics)
            fprintf(stderr, "[telcovoice:init] exchange skipped: request too large\n");
        return 0;
    }
    if (init_diagnostics) {
        fprintf(stderr, "[telcovoice:init] request: %s\n",
                json_object_to_json_string_ext(request, JSON_C_TO_STRING_PLAIN));
        fflush(stderr);
    }
    rc = json_hal_client_send_and_get_reply_with_timeout(request, 60, reply);
    if (init_diagnostics) {
        fprintf(stderr, "[telcovoice:init] send/reply rc=%d (RETURN_OK=%d)\n",
                rc, (int)RETURN_OK);
        fprintf(stderr, "[telcovoice:init] reply: %s\n",
                *reply ? json_object_to_json_string_ext(*reply, JSON_C_TO_STRING_PLAIN)
                       : "<none>");
        fflush(stderr);
    }
    if (rc != RETURN_OK) {
        failure_reason = "JSON HAL send/reply failed; inspect vendor callback and transport logs";
        return 0;
    }
    if (!*reply) {
        failure_reason = "JSON HAL exchange returned no reply";
        return 0;
    }
    action = string_field(*reply, "action");
    if (!action) {
        failure_reason = "JSON HAL reply has no valid action";
        return 0;
    }
    if (!strcmp(action, "result")) {
        if (json_hal_get_result_status(*reply, &success) != RETURN_OK) {
            failure_reason = "vendor result has no decodable status";
            return 0;
        }
        if (!success) {
            failure_reason = "vendor returned an unsuccessful result";
            return EXCHANGE_REJECTED;
        }
        if (strcmp(expected, "result")) {
            failure_reason = "vendor returned result instead of the requested response action";
            return 0;
        }
        return 1;
    }
    if (strcmp(action, expected)) {
        failure_reason = "vendor reply action differs from the requested response action";
        return 0;
    }
    return 1;
}

static int initialize(void);
static int connect_client(void);

/* The caller owns *reply, including a partial reply on exchange failure.
 * params is borrowed: the request takes a separate reference. */
static int request_reply(const char *action, const char *expected, json_object *params,
                         json_object **reply, char *out, size_t cap)
{
    json_object *request;
    int ok;
    *reply = NULL;
    /* Reads must not implicitly send the state-changing VoiceHalInit write. */
    ok = (!strcmp(action, "getParameters") || !strcmp(action, "getSchema"))
        ? connect_client() : initialize();
    if (!ok) return failure("initialization", out, cap);
    failure_reason = "JSON HAL request header creation failed";
    request = json_hal_client_get_request_header(action);
    if (!request) return failure("request creation", out, cap);
    if (params) json_object_object_add(request, "params", json_object_get(params));
    ok = exchange(request, expected, reply, 0);
    json_object_put(request);
    if (ok == EXCHANGE_REJECTED)
        return message(out, cap, VL_HAL_ERROR,
                       "error: HAL operation failed\n"
                       "reason: vendor rejected the requested operation");
    return ok == EXCHANGE_OK ? VL_OK : failure("request exchange", out, cap);
}

/* TelcoVoiceMgrHal_InitData(bStatus): an explicit write, even when ready. */
static int write_hal_init(int value, int diagnostics)
{
    json_object *request, *reply = NULL, *params, *param;
    int ok;
    failure_reason = "VoiceHalInit request creation failed";
    request = json_hal_client_get_request_header("setParameters");
    if (!request) return 0;
    params = json_object_new_array();
    param = json_object_new_object();
    if (!params || !param) {
        if (params) json_object_put(params);
        if (param) json_object_put(param);
        json_object_put(request);
        failure_reason = "VoiceHalInit parameter allocation failed";
        return 0;
    }
    json_object_object_add(param, "name", json_object_new_string("Devices.Services.VoiceHalInit"));
    json_object_object_add(param, "type", json_object_new_string("boolean"));
    json_object_object_add(param, "value", json_object_new_boolean(value ? 1 : 0));
    json_object_array_add(params, param);
    json_object_object_add(request, "params", params);
    ok = exchange(request, "result", &reply, diagnostics);
    json_object_put(request);
    if (reply) json_object_put(reply);
    return ok;
}

static int connect_client(void)
{
    const char *path = getenv("TELCOVOICE_JSON_HAL_CONFIG");
    struct timespec delay = {1, 0};
    int i, ok = 0;
    if (initialized && json_hal_is_client_connected()) return 1;
    telcovoicehal_shutdown();
    failure_reason = "JSON HAL configuration could not be loaded";
    if (!path || !*path) path = "/etc/rdk/conf/telcovoice_manager_conf.json";
    memset(&config, 0, sizeof(config));
    if (json_hal_load_config(path, &config) != RETURN_OK) return 0;
    if (config.server_port_number < 1 || config.server_port_number > 65535) {
        failure_reason = "JSON HAL configuration has an invalid TCP server port";
        fprintf(stderr, "Invalid JSON HAL TCP server_port: expected 1..65535\n");
        return 0;
    }
    /* The vendor client owns the persistent TCP connection and event stream. */
    fprintf(stderr, "Connecting to voice HAL at 127.0.0.1:%d\n",
            config.server_port_number);
    failure_reason = "JSON HAL client initialization failed";
    if (json_hal_client_init(path) != RETURN_OK) return 0;
    initialized = 1;
    failure_reason = "JSON HAL client run failed";
    if (json_hal_client_run() != RETURN_OK) goto done;
    for (i = 0; i < 10 && !json_hal_is_client_connected(); ++i)
        nanosleep(&delay, NULL);
    failure_reason = "JSON HAL client did not connect within the startup window";
    if (!json_hal_is_client_connected()) goto done;
    ok = 1;
done:
    if (!ok) telcovoicehal_shutdown();
    return ok;
}

static int initialize(void)
{
    int ok;
    if (ready && json_hal_is_client_connected()) return 1;
    if (!connect_client()) return 0;
    ok = write_hal_init(1, 1) == EXCHANGE_OK;
    fprintf(stderr, "[telcovoice:init] validation: %s\n", ok ? "passed" : "failed");
    fflush(stderr);
    if (!ok) telcovoicehal_shutdown();
    ready = ok;
    return ok;
}

static int valid_params(json_object *params, int writing)
{
    size_t i, j, count;
    if (!params || !json_object_is_type(params, json_type_array)) return 0;
    count = json_object_array_length(params);
    if (!count) return 0;
    for (i = 0; i < count; ++i) {
        json_object *p = json_object_array_get_idx(params, i), *v;
        const char *name = string_field(p, "name"), *type;
        if (!name || !*name || strlen(name) >= 256 ||
            strncmp(name, "Device.Services.", 16)) return 0;
        if (json_object_object_length(p) != (writing ? 3 : 1)) return 0;
        for (j = 0; j < i; ++j)
            if (!strcmp(name, string_field(json_object_array_get_idx(params, j), "name")))
                return 0;
        if (!writing) continue;
        type = string_field(p, "type");
        if (!type || !json_object_object_get_ex(p, "value", &v) || !v) return 0;
        if (!strcmp(type, "string") || !strcmp(type, "hexBinary")) {
            const char *s = string_field(p, "value");
            if (!s || strlen(s) >= 2048) return 0;
        } else if (!strcmp(type, "boolean")) {
            if (!json_object_is_type(v, json_type_boolean)) return 0;
        } else if (!strcmp(type, "int") || !strcmp(type, "unsignedInt") ||
                   !strcmp(type, "unsignedLong")) {
            if (!json_object_is_type(v, json_type_int)) return 0;
            if (strcmp(type, "int") && json_object_get_int64(v) < 0) return 0;
            if (!strcmp(type, "int") &&
                (json_object_get_int64(v) < -2147483647LL - 1 ||
                 json_object_get_int64(v) > 2147483647LL)) return 0;
            if (!strcmp(type, "unsignedInt") && json_object_get_uint64(v) > 4294967295ULL)
                return 0;
        } else return 0;
    }
    return 1;
}

static int call_init(json_object *args, char *out, size_t cap)
{
    if (json_object_object_length(args)) return invalid(out, cap);
    if (!initialize()) return failure("initialization", out, cap);
    return message(out, cap, VL_OK, "initialized: true");
}

static int call_initData(json_object *args, char *out, size_t cap)
{
    json_object *value;
    int status, result;
    if (json_object_object_length(args) != 1 ||
        !json_object_object_get_ex(args, "status", &value) ||
        !json_object_is_type(value, json_type_boolean)) return invalid(out, cap);
    status = json_object_get_boolean(value);
    if (!connect_client()) return failure("initialization", out, cap);
    result = write_hal_init(status, 0);
    if (result == EXCHANGE_REJECTED)
        return message(out, cap, VL_HAL_ERROR,
                       "error: HAL operation failed\n"
                       "reason: vendor rejected the requested operation");
    if (result != EXCHANGE_OK) return failure("VoiceHalInit write", out, cap);
    ready = status;
    return message(out, cap, VL_OK, status ? "initialized: true\nhalInit: true"
                                          : "initialized: true\nhalInit: false");
}

static int call_terminate(json_object *args, char *out, size_t cap)
{
    if (json_object_object_length(args)) return invalid(out, cap);
    telcovoicehal_shutdown();
    return message(out, cap, VL_OK, "initialized: false");
}

static int read_reply_failure(char *out, size_t cap, const char *name,
                              const char *reason)
{
    char text[640];
    /* Returned values may be sensitive; report names and reasons only. */
    snprintf(text, sizeof text,
             "error: incomplete or invalid getParameters response\n"
             "requested: %.255s\nreason: %s", name, reason);
    return message(out, cap, VL_HAL_ERROR, text);
}

static int reply_has_fault(json_object *entry)
{
    json_object *value;
    return json_object_object_get_ex(entry, "error", &value) ||
           json_object_object_get_ex(entry, "Error", &value) ||
           json_object_object_get_ex(entry, "fault", &value) ||
           json_object_object_get_ex(entry, "Fault", &value);
}

static int validate_get_reply(json_object *requested, json_object *reply,
                              char *out, size_t cap)
{
    json_object *params, *value;
    size_t i, j, count, requests = json_object_array_length(requested);
    const char *first = string_field(json_object_array_get_idx(requested, 0), "name");
    if (!reply || !json_object_is_type(reply, json_type_object))
        return read_reply_failure(out, cap, first, "reply is not an object");
    if (reply_has_fault(reply))
        return read_reply_failure(out, cap, first, "HAL reply carries an explicit fault");
    if (!json_object_object_get_ex(reply, "params", &params) ||
        !params || !json_object_is_type(params, json_type_array))
        return read_reply_failure(out, cap, first, "params is missing or is not an array");
    count = json_object_array_length(params);
    for (i = 0; i < count; ++i) {
        json_object *entry = json_object_array_get_idx(params, i);
        const char *name;
        int matched = 0;
        if (!entry || !json_object_is_type(entry, json_type_object) ||
            !(name = string_field(entry, "name")) || !*name)
            return read_reply_failure(out, cap, first, "parameter entry has no valid name");
        for (j = 0; j < requests; ++j) {
            const char *query = string_field(json_object_array_get_idx(requested, j), "name");
            size_t length = strlen(query);
            if (!strcmp(query, name) ||
                (query[length - 1] == '.' && !strncmp(query, name, length))) {
                matched = 1;
                break;
            }
        }
        if (!matched)
            return read_reply_failure(out, cap, first, "reply contains an unrequested name");
        for (j = 0; j < i; ++j)
            if (!strcmp(name, string_field(json_object_array_get_idx(params, j), "name")))
                return read_reply_failure(out, cap, name, "duplicate parameter entry");
        if (reply_has_fault(entry))
            return read_reply_failure(out, cap, name, "parameter carries an explicit fault");
        if (!json_object_object_get_ex(entry, "value", &value) || !value ||
            !(json_object_is_type(value, json_type_boolean) ||
              json_object_is_type(value, json_type_int) ||
              json_object_is_type(value, json_type_double) ||
              json_object_is_type(value, json_type_string)))
            return read_reply_failure(out, cap, name, "parameter has no non-null scalar value");
    }
    for (i = 0; i < requests; ++i) {
        const char *name = string_field(json_object_array_get_idx(requested, i), "name");
        int found = 0;
        /* Trailing-dot subtree queries may be empty; exact leaves may not. */
        if (name[strlen(name) - 1] == '.') continue;
        for (j = 0; j < count; ++j)
            if (!strcmp(name, string_field(json_object_array_get_idx(params, j), "name"))) {
                found = 1;
                break;
            }
        if (!found)
            return read_reply_failure(out, cap, name, "requested parameter absent from HAL response");
    }
    return VL_OK;
}

static int call_getParameters(json_object *args, char *out, size_t cap)
{
    json_object *params, *reply = NULL;
    int rc;
    if (json_object_object_length(args) != 1 ||
        !json_object_object_get_ex(args, "params", &params) || !valid_params(params, 0))
        return message(out, cap, VL_INVALID_REQUEST, "error: invalid params array");
    rc = request_reply("getParameters", "getParametersResponse", params, &reply, out, cap);
    if (rc == VL_OK)
        rc = validate_get_reply(params, reply, out, cap);
    if (rc == VL_OK)
        rc = message(out, cap, VL_OK,
                     json_object_to_json_string_ext(reply, JSON_C_TO_STRING_PLAIN));
    if (reply) json_object_put(reply);
    return rc;
}

static int call_setParameters(json_object *args, char *out, size_t cap)
{
    json_object *params, *reply = NULL;
    int rc;
    if (json_object_object_length(args) != 1 ||
        !json_object_object_get_ex(args, "params", &params) || !valid_params(params, 1))
        return message(out, cap, VL_INVALID_REQUEST, "error: invalid params array");
    rc = request_reply("setParameters", "result", params, &reply, out, cap);
    if (rc == VL_OK)
        rc = message(out, cap, VL_OK,
                     json_object_to_json_string_ext(reply, JSON_C_TO_STRING_PLAIN));
    if (reply) json_object_put(reply);
    return rc;
}

static int call_getSchema(json_object *args, char *out, size_t cap)
{
    json_object *reply = NULL, *info;
    const char *path;
    int rc;
    if (json_object_object_length(args)) return invalid(out, cap);
    rc = request_reply("getSchema", "getSchemaResponse", NULL, &reply, out, cap);
    if (rc == VL_OK) {
        if (!json_object_object_get_ex(reply, "SchemaInfo", &info) ||
            !(path = string_field(info, "FilePath")) || strcmp(path, config.hal_schema_path))
            rc = message(out, cap, VL_HAL_ERROR, "error: schema path differs from local configuration");
        else
            rc = message(out, cap, VL_OK,
                         json_object_to_json_string_ext(reply, JSON_C_TO_STRING_PLAIN));
    }
    if (reply) json_object_put(reply);
    return rc;
}

static int call_subscribeEvent(json_object *args, char *out, size_t cap)
{
    const char *name = string_field(args, "name");
    const char *notification = string_field(args, "notificationType");
    json_object *callback;
    size_t fields = (size_t)json_object_object_length(args);
    unsigned long instance;
    int consumed = 0;
    /* NULL callbacks are rejected before contacting the vendor. */
    if (json_object_object_get_ex(args, "callback", &callback)) {
        const char *enable = string_field(args, "callback");
        if (fields != 3 || !enable || strcmp(enable, "ENABLE")) return invalid(out, cap);
    } else if (fields != 2) return invalid(out, cap);
    if (!name || !notification ||
        sscanf(name, "Device.Services.VoiceService.%lu.X_RDK_Firewall_Rule_Data%n",
               &instance, &consumed) != 1 || !instance || !consumed || name[consumed] ||
        (strcmp(notification, "interval") && strcmp(notification, "onChange") &&
         strcmp(notification, "onChangeSync") && strcmp(notification, "onChangeSyncTimeout")))
        return invalid(out, cap);
    if (!initialize()) return failure("initialization", out, cap);
    failure_reason = "JSON HAL event subscription failed";
    if (json_hal_client_subscribe_event(record_event, name, notification) != RETURN_OK)
        return failure("event subscription", out, cap);
    return message(out, cap, VL_OK,
        "subscription submitted; vendor acknowledgement is not exposed by the client library");
}

static int event_snapshot(char *out, size_t cap, int clear)
{
    char snapshot[2200];
    pthread_mutex_lock(&event_lock);
    if (clear) { event_count = 0; last_event[0] = 0; }
    snprintf(snapshot, sizeof snapshot, "events: %lu\nlast_msg: %s", event_count, last_event);
    pthread_mutex_unlock(&event_lock);
    return message(out, cap, VL_OK, snapshot);
}

static int call_getEvents(json_object *args, char *out, size_t cap)
{
    if (json_object_object_length(args)) return invalid(out, cap);
    return event_snapshot(out, cap, 0);
}

static int call_clearEvents(json_object *args, char *out, size_t cap)
{
    if (json_object_object_length(args)) return invalid(out, cap);
    return event_snapshot(out, cap, 1);
}

static int call_firewallRuleData(json_object *args, char *out, size_t cap)
{
    json_object *msg_value, *len_value;
    const char *msg = NULL;
    int len;
    if (json_object_object_length(args) != 2 ||
        !json_object_object_get_ex(args, "msg", &msg_value) ||
        !json_object_object_get_ex(args, "len", &len_value) ||
        !json_object_is_type(len_value, json_type_int)) return invalid(out, cap);
    if (!json_object_is_type(msg_value, json_type_null)) {
        msg = string_field(args, "msg");
        if (!msg) return invalid(out, cap);
    }
    len = json_object_get_int(len_value);
    if (msg && len > 0 && (size_t)len > strlen(msg)) len = (int)strlen(msg);
    record_event(msg, len);
    return event_snapshot(out, cap, 0);
}

static int call_nullOutput(json_object *args, char *out, size_t cap)
{
    const char *inner = string_field(args, "api");
    json_object *params;
    size_t fields = (size_t)json_object_object_length(args);
    if (!inner) return invalid(out, cap);
    if (!strcmp(inner, "getParameters")) {
        if (fields != 2 || !json_object_object_get_ex(args, "params", &params) ||
            !valid_params(params, 0))
            return message(out, cap, VL_INVALID_REQUEST, "error: invalid params array");
    } else if (!strcmp(inner, "getSchema")) {
        if (fields != 1) return invalid(out, cap);
    } else return invalid(out, cap);
    return message(out, cap, VL_HAL_ERROR,
                   "error: HAL operation failed\n"
                   "reason: NULL output pointer rejected before the json-hal exchange");
}

static int call_delParam(json_object *args, char *out, size_t cap)
{
    json_object *name_value, *probe, *entry, *reply = NULL;
    const char *name = NULL;
    int rc;
    if (json_object_object_length(args) != 1 ||
        !json_object_object_get_ex(args, "name", &name_value)) return invalid(out, cap);
    if (!json_object_is_type(name_value, json_type_null)) name = string_field(args, "name");
    if (!name || !*name || strlen(name) >= 256 || strncmp(name, "Device.Services.", 16))
        return message(out, cap, VL_INVALID_REQUEST, "error: invalid params array");
    probe = json_object_new_array();
    entry = json_object_new_object();
    if (!probe || !entry) {
        if (probe) json_object_put(probe);
        if (entry) json_object_put(entry);
        return message(out, cap, VL_HAL_ERROR, "error: allocation failed");
    }
    json_object_object_add(entry, "name", json_object_new_string(name));
    json_object_array_add(probe, entry);
    /* No delete action exists: probe only, never mutate the object.
     * Preserve a failed exchange's transport/vendor diagnostic verbatim. */
    rc = request_reply("getParameters", "getParametersResponse", probe, &reply, out, cap);
    json_object_put(probe);
    if (rc == VL_OK)
        rc = message(out, cap, VL_HAL_ERROR,
                     "error: HAL operation failed\n"
                     "reason: json-hal exposes no delete action; the existing "
                     "object was left untouched");
    if (reply) json_object_put(reply);
    return rc;
}

#ifdef TELCOVOICE_VL_WITH_DML
/* true means pass a live VL-private object, null means pass NULL. */
static int live_flag(json_object *args, const char *key, int *live)
{
    json_object *v;
    if (!json_object_object_get_ex(args, key, &v)) return 0;
    if (json_object_is_type(v, json_type_null)) { *live = 0; return 1; }
    if (json_object_is_type(v, json_type_boolean) && json_object_get_boolean(v)) {
        *live = 1;
        return 1;
    }
    return 0;
}

static int list_builder_args(json_object *args, int *service, int *instance, int *list)
{
    return json_object_object_length(args) == 3 &&
           live_flag(args, "service", service) &&
           live_flag(args, "instance", instance) && live_flag(args, "list", list);
}

static int reject_null_list_builder(char *out, size_t cap)
{
    return message(out, cap, VL_INVALID_REQUEST,
                   "error: dispatcher rejected NULL argument\n"
                   "reason: native API not called");
}

static int list_builder_result(ANSC_HANDLE handle, ULONG instance, char *out, size_t cap)
{
    char text[96];
    if (!handle)
        return message(out, cap, VL_HAL_ERROR,
                       "error: HAL operation failed\n"
                       "reason: the list builder returned a NULL handle");
    /* SDK allocation belongs to this private list, never the manager's DML tree. */
    AnscFreeMemory(handle);
    snprintf(text, sizeof text, "instance: %lu\nlist: private", (unsigned long)instance);
    return message(out, cap, VL_OK, text);
}

static int call_addCallCtrlOutMap(json_object *args, char *out, size_t cap)
{
    int live_service, live_instance, live_list;
    ULONG instance = 0;
    ANSC_HANDLE handle;
    TELCOVOICEMGR_DML_VOICESERVICE service;
    DML_CALLCONTROL_OUTGOINGMAP_LIST_T list;
    if (!list_builder_args(args, &live_service, &live_instance, &live_list))
        return message(out, cap, VL_INVALID_REQUEST, "error: invalid params array");
    if (!live_service || !live_instance || !live_list)
        return reject_null_list_builder(out, cap);
    memset(&service, 0, sizeof service);
    memset(&list, 0, sizeof list);
    handle = TelcoVoiceMgrHal_AddCallCtrlOutMap(
        live_service ? (void *)&service : NULL,
        live_instance ? &instance : NULL, live_list ? (void *)&list : NULL);
    return list_builder_result(handle, instance, out, cap);
}

static int call_addCallCtrlNumberingPlan(json_object *args, char *out, size_t cap)
{
    int live_service, live_instance, live_list;
    ULONG instance = 0;
    ANSC_HANDLE handle;
    TELCOVOICEMGR_DML_VOICESERVICE service;
    DML_CALLCONTROL_NUMBERINGPLAN_LIST_T list;
    if (!list_builder_args(args, &live_service, &live_instance, &live_list))
        return message(out, cap, VL_INVALID_REQUEST, "error: invalid params array");
    if (!live_service || !live_instance || !live_list)
        return reject_null_list_builder(out, cap);
    memset(&service, 0, sizeof service);
    memset(&list, 0, sizeof list);
    handle = TelcoVoiceMgrHal_AddCallCtrlNumberingPlan(
        live_service ? (void *)&service : NULL,
        live_instance ? &instance : NULL, live_list ? (void *)&list : NULL);
    return list_builder_result(handle, instance, out, cap);
}

static int call_setLinkUp(json_object *args, char *out, size_t cap)
{
    json_object *index, *value;
    const char *keys[] = {"dns_server_address", "ipAddrFamily", "wanIpAddress"};
    const char *strings[3] = {NULL, NULL, NULL};
    int has_null = 0;
    int64_t number;
    if (json_object_object_length(args) != 4 ||
        !json_object_object_get_ex(args, "uVsIndex", &index) ||
        !json_object_is_type(index, json_type_int)) return invalid(out, cap);
    number = json_object_get_int64(index);
    if (number < 0 || (uint64_t)number > ULONG_MAX) return invalid(out, cap);
    for (size_t i = 0; i < 3; ++i) {
        if (!json_object_object_get_ex(args, keys[i], &value)) return invalid(out, cap);
        if (!value || json_object_is_type(value, json_type_null)) has_null = 1;
        else if (!(strings[i] = string_field(args, keys[i]))) return invalid(out, cap);
    }
    /* The SDK rejects NULL arguments before using the JSON HAL client. */
    if (!has_null && !initialize()) return failure("initialization", out, cap);
    if (TelcoVoiceMgrHal_SetLinkUp((ULONG)number, (char *)strings[0],
                                  (char *)strings[1], (char *)strings[2])
        != ANSC_STATUS_SUCCESS)
        return message(out, cap, VL_HAL_ERROR, "error: HAL operation failed");
    return message(out, cap, VL_OK, "SetLinkUp completed");
}
#endif

struct api_entry {
    const char *name;
    int (*call)(json_object *args, char *out, size_t cap);
};

static const struct api_entry api_entries[] = {
    {"init", call_init},
    {"initData", call_initData},
    {"terminate", call_terminate},
    {"getParameters", call_getParameters},
    {"setParameters", call_setParameters},
    {"getSchema", call_getSchema},
    {"subscribeEvent", call_subscribeEvent},
    {"getEvents", call_getEvents},
    {"clearEvents", call_clearEvents},
    {"firewallRuleData", call_firewallRuleData},
    {"nullOutput", call_nullOutput},
    {"delParam", call_delParam},
#ifdef TELCOVOICE_VL_WITH_DML
    {"addCallCtrlOutMap", call_addCallCtrlOutMap},
    {"addCallCtrlNumberingPlan", call_addCallCtrlNumberingPlan},
    {"setLinkUp", call_setLinkUp},
#endif
};

static int list_apis(char *out, size_t cap)
{
    char text[512];
    size_t used = 0;
    for (size_t i = 0; i < sizeof api_entries / sizeof api_entries[0]; ++i) {
        int n = snprintf(text + used, sizeof text - used, "%s%s",
                         i ? " " : "", api_entries[i].name);
        if (n < 0 || (size_t)n >= sizeof text - used)
            return message(out, cap, VL_HAL_ERROR, "error: API list too large");
        used += (size_t)n;
    }
    return message(out, cap, VL_OK, text);
}

static int dispatch(const char *api, json_object *args, char *out, size_t cap)
{
    failure_reason = "API preparation failed";
    for (size_t i = 0; i < sizeof api_entries / sizeof api_entries[0]; ++i)
        if (!strcmp(api, api_entries[i].name))
            return api_entries[i].call(args, out, cap);
    return message(out, cap, VL_INVALID_REQUEST, "error: unknown API; use --list-apis");
}

int telcovoicehal_dispatch_json(char *request, char *out, size_t cap)
{
    json_tokener *tok;
    json_object *args;
    char *body;
    size_t end;
    int rc;
    if (!out || !cap) return VL_INVALID_REQUEST;
    if (!request || !(body = strchr(request, '\n')))
        return message(out, cap, VL_INVALID_REQUEST, "error: missing JSON API envelope");
    *body++ = 0;
    tok = json_tokener_new();
    if (!tok) return message(out, cap, VL_HAL_ERROR, "error: allocation failed");
    json_tokener_set_flags(tok, JSON_TOKENER_STRICT);
    args = json_tokener_parse_ex(tok, body, (int)strlen(body) + 1);
    end = json_tokener_get_parse_end(tok);
    if (end > strlen(body)) end = strlen(body);
    rc = json_tokener_get_error(tok) == json_tokener_success;
    json_tokener_free(tok);
    while (body[end] && strchr(" \t\r\n", body[end])) ++end;
    if (!rc || body[end] || !args || !json_object_is_type(args, json_type_object)) {
        if (args) json_object_put(args);
        return message(out, cap, VL_INVALID_REQUEST, "error: expected a JSON object");
    }
    rc = dispatch(request, args, out, cap);
    json_object_put(args);
    return rc;
}

int telcovoicehal_dispatch_command(char *command, char *out, size_t cap)
{
    char *save = NULL, *token, *api = NULL;
    json_object *args;
    int rc;
    if (!out || !cap) return VL_INVALID_REQUEST;
    if (!command) return message(out, cap, VL_INVALID_REQUEST, "error: missing command");
    token = strtok_r(command, " \t\r\n", &save);
    if (token && !strcmp(token, "--list-apis") && !strtok_r(NULL, " \t\r\n", &save))
        return list_apis(out, cap);
    if (token && !strncmp(token, "--api=", 6)) api = token + 6;
    else if (token && !strcmp(token, "--api")) api = strtok_r(NULL, " \t\r\n", &save);
    if (!api || strtok_r(NULL, " \t\r\n", &save))
        return message(out, cap, VL_INVALID_REQUEST,
                       "error: use --api=NAME; parameterized actions require --json");
    args = json_object_new_object();
    if (!args) return message(out, cap, VL_HAL_ERROR, "error: allocation failed");
    rc = dispatch(api, args, out, cap);
    json_object_put(args);
    return rc;
}

