#ifndef TELCOVOICE_VL_COMMON_H
#define TELCOVOICE_VL_COMMON_H
#include <stdint.h>
#define TELCOVOICE_VL_COMPONENT "telcovoice"
#define TELCOVOICE_VL_MAGIC UINT32_C(0x54564831)
#define TELCOVOICE_VL_MAX_PAYLOAD 8192U
#define TELCOVOICE_VL_MAX_RESPONSE (1024U * 1024U)
#define TELCOVOICE_VL_TIMEOUT_MS 10000
#define TELCOVOICE_VL_DEFAULT_SOCKET_PATH "/tmp/telcovoice_vl-run.sock"
#define TELCOVOICE_VL_SOCKET_ENV "TELCOVOICE_VL_SOCKET_PATH"
/*
 * Three network-byte-order uint32_t header words: magic, type, size.
 * ACK has type 2 and size 0. Request type 3, response type 4.
 * Request payload: byte 1 + NUL-terminated "--api=NAME --FIELD=VALUE",
 * or "--list-apis". JSON payload: byte 2 + API name + newline + JSON + NUL.
 * Response: VL status byte + NUL-terminated result text ("status: N\n").
 * Exchange: request header, ACK, payload, response header, ACK, payload.
 * One request per connection; no pointers or structures cross IPC.
 * JSON supports exactly the API's fields, integer and string/null values;
 * strings have no escapes or control characters.
 */
#endif
