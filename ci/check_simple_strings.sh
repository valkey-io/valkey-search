#!/bin/bash -e
#
# Copyright (c) 2026, valkey-search contributors
# All rights reserved.
# SPDX-License-Identifier: BSD 3-Clause
#
# A RESP simple string ends at the first CR LF, and the module API writes it
# unchecked, so a name that holds one breaks the reply. Module code may pass
# ValkeyModule_ReplyWithSimpleString only a string literal; any other text goes
# through vmsdk::ReplyWithSimpleString, which escapes CR and LF.
#
# Usage: check_simple_strings.sh [source-root]

ROOT="${1:-$(dirname "$0")/..}"
cd "${ROOT}"

FILES=$(find src vmsdk/src -name '*.cc' -o -name '*.h' |
    grep -v -e '^vmsdk/src/testing_infra/' -e '^vmsdk/src/valkey_module_api/' \
        -e '^vmsdk/src/utils.cc$')

# shellcheck disable=SC2086
BAD=$(perl -0777 -ne '
    # Blank out comments, keeping string and character literals and line
    # breaks.
    s{("(?:[^"\\]|\\.)*"|\x27(?:[^\x27\\]|\\.)*\x27)|//[^\n]*|/\*(.*?)\*/}{
        defined $1 ? $1 : defined $2 ? $2 =~ tr/\n//cdr : ""}gse;
    my $parens = qr/(\((?:[^()"]++|"(?:[^"\\]|\\.)*"|(?-1))*\))/;
    my $literal = qr/"(?:[^"\\]|\\.)*"/;
    while (/\bValkeyModule_ReplyWithSimpleString\b/g) {
        my $at = pos($_);
        next if substr($_, $at) =~
            /^\s*\((?:[^(),;"]++|$literal|$parens)*,\s*$literal\s*\)/;
        my $line = 1 + (substr($_, 0, $at) =~ tr/\n//);
        print "$ARGV:$line\n";
    }' ${FILES})

if [ -n "${BAD}" ]; then
    echo "check_simple_strings: ValkeyModule_ReplyWithSimpleString takes only a" \
        "string literal; use vmsdk::ReplyWithSimpleString for other text:" >&2
    echo "${BAD}" >&2
    exit 1
fi
echo "check_simple_strings: OK"
