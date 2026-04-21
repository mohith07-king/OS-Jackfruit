#!/usr/bin/env bash

set -euo pipefail

fail=0

check_ok() {
    printf '[OK] %s\n' "$1"
}

check_fail() {
    printf '[FAIL] %s\n' "$1"
    fail=1
}

if [[ $(id -u) -eq 0 ]]; then
    check_ok 'running as root'
else
    check_fail 'run this script with sudo'
fi

if grep -qi microsoft /proc/version 2>/dev/null; then
    check_fail 'WSL detected - use an Ubuntu VM instead'
else
    check_ok 'not running under WSL'
fi

if [[ -d "/lib/modules/$(uname -r)/build" ]]; then
    check_ok 'kernel headers path exists'
else
    check_fail 'kernel headers missing - install linux-headers-$(uname -r)'
fi

if command -v mokutil >/dev/null 2>&1; then
    if mokutil --sb-state 2>/dev/null | grep -qi 'SecureBoot enabled'; then
        check_fail 'Secure Boot is enabled'
    else
        check_ok 'Secure Boot appears disabled'
    fi
else
    printf '[WARN] mokutil not installed - skipping Secure Boot check\n'
fi

if [[ $fail -ne 0 ]]; then
    exit 1
fi

printf 'Environment looks ready for the VM-based demo.\n'
