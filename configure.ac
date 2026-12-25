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

AC_PREREQ([2.69])
AC_INIT([rdkb-halif-test-telcovoice], [1.0])
AC_CONFIG_SRCDIR([dispatcher/src/telcovoicehal_apis.c])
AC_CONFIG_AUX_DIR([build-aux])
AM_INIT_AUTOMAKE([foreign subdir-objects -Wall nostdinc])
AC_PROG_CC
AM_PROG_AR
AC_PROG_RANLIB
AC_PROG_INSTALL

CFLAGS="$CFLAGS -std=c11"
AC_MSG_CHECKING([for ISO C11 support])
AC_COMPILE_IFELSE([AC_LANG_SOURCE([[
#if !defined(__STDC_VERSION__) || __STDC_VERSION__ < 201112L
#error ISO C11 is required
#endif
_Static_assert(_Generic(1, int: 1, default: 0), "C11 required");
int main(void) { return 0; }
]])], [AC_MSG_RESULT([yes])],
    [AC_MSG_FAILURE([a compiler supporting -std=c11 is required])])

AC_ARG_VAR([TELCOVOICE_JSON_HAL_INCLUDE_DIR], [directory containing json_hal_client.h and json_hal_common.h])
AC_ARG_VAR([TELCOVOICE_JSON_HAL_LIBRARY], [BSP JSON HAL client library file])
AC_ARG_VAR([TELCOVOICE_JSON_C_INCLUDE_DIR], [directory containing json-c/json.h])
AC_ARG_VAR([TELCOVOICE_JSON_C_LIBRARY], [json-c library file])
AC_ARG_VAR([TELCOVOICE_DML_HAL_INCLUDE_DIR], [directory containing telcovoicemgr_dml_hal.h])
AC_ARG_VAR([TELCOVOICE_DML_HAL_LIBRARY], [TelcoVoiceManager HAL library file])
AC_ARG_VAR([TELCOVOICE_CCSP_COMMON_LIBRARY], [CCSP common library file])
AC_ARG_ENABLE([dml],
    [AS_HELP_STRING([--disable-dml], [omit TelcoVoiceManager DML APIs (enabled by default)])],
    [], [enable_dml=yes])
AS_CASE([$enable_dml], [yes|no], [],
    [AC_MSG_ERROR([--enable-dml accepts only yes or no])])

# As in the EthSW build, use compiler search paths, including the target sysroot.
vts_quote () {
    printf '"%s"' "$(printf '%s' "[$]1" | sed 's/[[\\$`"]]/\\&/g')"
}
vts_absolute () {
    (cd "$(dirname "[$]1")" && printf '%s/%s\n' "$PWD" "$(basename "[$]1")")
}
vts_find_library () {
    for vts_name in "[$]@"; do
        for vts_ext in so a; do
            vts_file=$(eval "$CC $CFLAGS $CPPFLAGS $LDFLAGS -print-file-name=lib$vts_name.$vts_ext" 2>/dev/null)
            if test -f "$vts_file"; then
                vts_absolute "$vts_file"
                return 0
            fi
        done
    done
    return 1
}
vts_find_header () {
    vts_header=[$]1
    shift
    for vts_suffix in "" "[$]@"; do
        vts_include=${vts_suffix:+$vts_suffix/}$vts_header
        vts_path=$(
            printf '#include <%s>\n' "$vts_include" |
                eval "$CC $CPPFLAGS $CFLAGS -E -x c -" 2>/dev/null |
                sed -n 's/^# [[0-9]][[0-9]]* "\(.*\)".*/\1/p' |
                while IFS= read -r vts_marker; do
                    case "$vts_marker" in
                        */"$vts_header")
                            if test -f "$vts_marker"; then
                                vts_absolute "$vts_marker"
                                break
                            fi ;;
                    esac
                done
        )
        if test -n "$vts_path"; then
            dirname "$vts_path"
            return 0
        fi
    done
    return 1
}
vts_require_library () {
    test -f "[$]1" || AC_MSG_ERROR([Required library missing: [$]2; stage the BSP development files or set its path])
    vts_absolute "[$]1"
}

test -n "$TELCOVOICE_JSON_HAL_INCLUDE_DIR" ||
    TELCOVOICE_JSON_HAL_INCLUDE_DIR=$(vts_find_header json_hal_client.h json-hal json_hal json-hal-library)
test -n "$TELCOVOICE_JSON_C_INCLUDE_DIR" ||
    TELCOVOICE_JSON_C_INCLUDE_DIR=$(vts_find_header json-c/json.h)
test -n "$TELCOVOICE_JSON_HAL_LIBRARY" ||
    TELCOVOICE_JSON_HAL_LIBRARY=$(vts_find_library json_hal_client)
test -n "$TELCOVOICE_JSON_C_LIBRARY" ||
    TELCOVOICE_JSON_C_LIBRARY=$(vts_find_library json-c)

# vts_find_header returns the directory containing the named header.
# For json-c/json.h the include root is its parent.
AS_IF([test -z "$TELCOVOICE_JSON_C_INCLUDE_DIR" ||
       test ! -f "$TELCOVOICE_JSON_C_INCLUDE_DIR/json-c/json.h"], [
    AS_IF([test -f "$TELCOVOICE_JSON_C_INCLUDE_DIR/json.h"], [
        TELCOVOICE_JSON_C_INCLUDE_DIR=$(dirname "$TELCOVOICE_JSON_C_INCLUDE_DIR")
    ])
])
AS_IF([test ! -f "$TELCOVOICE_JSON_HAL_INCLUDE_DIR/json_hal_client.h" ||
       test ! -f "$TELCOVOICE_JSON_HAL_INCLUDE_DIR/json_hal_common.h" ||
       test ! -f "$TELCOVOICE_JSON_C_INCLUDE_DIR/json-c/json.h"],
    [AC_MSG_ERROR([TelcoVoice requires json_hal_client.h, json_hal_common.h and json-c/json.h; set TELCOVOICE_JSON_HAL_INCLUDE_DIR and TELCOVOICE_JSON_C_INCLUDE_DIR or toolchain search paths])])
TELCOVOICE_JSON_HAL_LIBRARY=$(vts_require_library "$TELCOVOICE_JSON_HAL_LIBRARY" TELCOVOICE_JSON_HAL_LIBRARY) || exit 1
TELCOVOICE_JSON_C_LIBRARY=$(vts_require_library "$TELCOVOICE_JSON_C_LIBRARY" TELCOVOICE_JSON_C_LIBRARY) || exit 1
TELCOVOICE_JSON_HAL_INCLUDE_DIR=$(cd "$TELCOVOICE_JSON_HAL_INCLUDE_DIR" && pwd)
TELCOVOICE_JSON_C_INCLUDE_DIR=$(cd "$TELCOVOICE_JSON_C_INCLUDE_DIR" && pwd)
TELCOVOICE_CPPFLAGS="-I$(vts_quote "$TELCOVOICE_JSON_HAL_INCLUDE_DIR") -I$(vts_quote "$TELCOVOICE_JSON_C_INCLUDE_DIR")"
TELCOVOICE_LIBS="$(vts_quote "$TELCOVOICE_JSON_HAL_LIBRARY") $(vts_quote "$TELCOVOICE_JSON_C_LIBRARY")"
TELCOVOICE_SERVER_DEFINITIONS=

AS_IF([test "$enable_dml" = yes], [
    test -n "$TELCOVOICE_DML_HAL_INCLUDE_DIR" ||
        TELCOVOICE_DML_HAL_INCLUDE_DIR=$(vts_find_header telcovoicemgr_dml_hal.h telcovoicemgr TelcoVoiceManager)
    test -n "$TELCOVOICE_DML_HAL_LIBRARY" ||
        TELCOVOICE_DML_HAL_LIBRARY=$(vts_find_library telcovoicemgr_hal)
    test -n "$TELCOVOICE_CCSP_COMMON_LIBRARY" ||
        TELCOVOICE_CCSP_COMMON_LIBRARY=$(vts_find_library ccsp_common)
    AS_IF([test ! -f "$TELCOVOICE_DML_HAL_INCLUDE_DIR/telcovoicemgr_dml_hal.h"],
        [AC_MSG_ERROR([--enable-dml requires TELCOVOICE_DML_HAL_INCLUDE_DIR from the TelcoVoiceManager SDK])])
    TELCOVOICE_DML_HAL_LIBRARY=$(vts_require_library "$TELCOVOICE_DML_HAL_LIBRARY" TELCOVOICE_DML_HAL_LIBRARY) || exit 1
    TELCOVOICE_CCSP_COMMON_LIBRARY=$(vts_require_library "$TELCOVOICE_CCSP_COMMON_LIBRARY" TELCOVOICE_CCSP_COMMON_LIBRARY) || exit 1
    TELCOVOICE_DML_HAL_INCLUDE_DIR=$(cd "$TELCOVOICE_DML_HAL_INCLUDE_DIR" && pwd)
    TELCOVOICE_CPPFLAGS="$TELCOVOICE_CPPFLAGS -I$(vts_quote "$TELCOVOICE_DML_HAL_INCLUDE_DIR")"
    TELCOVOICE_LIBS="$TELCOVOICE_LIBS $(vts_quote "$TELCOVOICE_DML_HAL_LIBRARY") $(vts_quote "$TELCOVOICE_CCSP_COMMON_LIBRARY")"
    TELCOVOICE_SERVER_DEFINITIONS=-DTELCOVOICE_VL_WITH_DML
])

# Keep dependency flags out of global CPPFLAGS/LIBS, and hence out of the CLI.
AC_SUBST([TELCOVOICE_CPPFLAGS])
AC_SUBST([TELCOVOICE_LIBS])
AC_SUBST([TELCOVOICE_SERVER_DEFINITIONS])
AC_CONFIG_FILES([Makefile])
AC_OUTPUT
