/*
 * If not stated otherwise in this file or this component's LICENSE file the
 * following copyright and licenses apply:
 *
 * Copyright 2026 RDK Management
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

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
