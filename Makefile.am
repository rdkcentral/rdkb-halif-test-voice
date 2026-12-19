# Copyright 2026 RDK Management
# Licensed under the Apache License, Version 2.0.
# SPDX-License-Identifier: Apache-2.0

AM_CPPFLAGS = -I"$(srcdir)/cli" -I"$(srcdir)/dispatcher/include"

noinst_LIBRARIES = libtelcovoice_transport.a
libtelcovoice_transport_a_SOURCES = dispatcher/src/vl_transport.c
noinst_HEADERS = cli/vl_generic.h dispatcher/include/vl_common.h \
    dispatcher/include/telcovoicehal_apis.h

bin_PROGRAMS = telcovoice_cli telcovoice_vl
telcovoice_cli_SOURCES = cli/telcovoice_vl_cli.c
telcovoice_cli_LDADD = libtelcovoice_transport.a

telcovoice_vl_SOURCES = dispatcher/src/telcovoice_vl_main.c \
    dispatcher/src/vl_server.c dispatcher/src/telcovoicehal_apis.c
telcovoice_vl_CPPFLAGS = $(TELCOVOICE_CPPFLAGS) $(AM_CPPFLAGS) \
    -DVL_SERVER $(TELCOVOICE_SERVER_DEFINITIONS)
telcovoice_vl_CFLAGS = $(AM_CFLAGS) $(CFLAGS) -pthread
telcovoice_vl_LDADD = libtelcovoice_transport.a $(TELCOVOICE_LIBS) -pthread
