#!/usr/bin/env bash
# Copyright (C) 2026  X140J
#
# This file is part of Gullix-core and is licensed under the
# GNU Affero General Public License v3.0 or later.
# See <https://www.gnu.org/licenses/>.
# Run from any directory; the core uses paths relative to its working directory.
set -euo pipefail

usage() {
    printf 'Usage: %s [--init-only] [--name NODE] [--port UDP_PORT]\n' "$0" >&2
}

init_only=false
name=''
port=5502
port_set=false
while (($#)); do
    case "$1" in
        --init-only) init_only=true; shift ;;
        --name|--port)
            if (($# < 2)); then usage; exit 2; fi
            if [[ "$1" == --name ]]; then name=$2; else port=$2; port_set=true; fi
            shift 2 ;;
        -h|--help) usage; exit 0 ;;
        *) usage; exit 2 ;;
    esac
done

root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
cd -- "$root"
umask 077

if [[ ! -e config/core.ini && ! -L config/core.ini ]]; then
    if [[ -L config || ( -e config && ! -d config ) ]]; then
        printf 'config must be a real directory.\n' >&2
        exit 1
    fi
    if [[ -z "$name" && -t 0 ]]; then
        read -r -p 'Node name: ' name
    fi
    if [[ -z "$name" ]]; then
        printf 'Missing config/core.ini: supply --name NODE to initialize.\n' >&2
        exit 1
    fi
    if [[ ! -x ./gullix-init ]]; then
        printf 'Missing ./gullix-init; build it with: go build -o gullix-init ./cmd/gullix-init\n' >&2
        exit 1
    fi
    if [[ -d config ]]; then
        chmod 700 -- config
    fi
    ./gullix-init --name "$name" --port "$port"
elif [[ -n "$name" || "$port_set" ]]; then
    printf 'Config already exists; --name/--port only apply on first initialization.\n' >&2
    exit 1
fi

if [[ ! -f config/core.ini || -L config/core.ini || ! -d config || -L config ]]; then
    printf 'Expected a regular config/core.ini in a real config directory.\n' >&2
    exit 1
fi
if [[ -L config/whitelist || ( -e config/whitelist && ! -f config/whitelist ) ]]; then
    printf 'config/whitelist must be a regular file when present.\n' >&2
    exit 1
fi
# Never loosen an existing directory or secret file's permissions automatically.
if [[ $(stat -c %a config) != 700 || $(stat -c %a config/core.ini) != 600 ]]; then
    printf 'Require chmod 700 config and chmod 600 config/core.ini.\n' >&2
    exit 1
fi
if [[ -e config/whitelist && $(stat -c %a config/whitelist) != 600 ]]; then
    printf 'Require chmod 600 config/whitelist.\n' >&2
    exit 1
fi

if "$init_only"; then
    exit 0
fi
if [[ ! -x ./gullix-core ]]; then
    printf 'Missing ./gullix-core; build it with: go build -o gullix-core .\n' >&2
    exit 1
fi
mkdir -p -- logs tmp
exec ./gullix-core