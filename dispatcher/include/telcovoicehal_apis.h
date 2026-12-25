#ifndef TELCOVOICEHAL_APIS_H
#define TELCOVOICEHAL_APIS_H
#include <stddef.h>
#include "vl_common.h"
#include "vl_generic.h"
/* Dispatch mutable NUL-terminated text. Caller owns buffers and serializes
 * calls. Capacity includes NUL; returns a VL status, with HAL status in text.
 * Typed HAL objects remain server-local. */
int telcovoicehal_dispatch_command(char *command, char *response, size_t capacity);
int telcovoicehal_dispatch_json(char *request, char *response, size_t capacity);
void telcovoicehal_shutdown(void);
#endif
