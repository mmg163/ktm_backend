#!/bin/sh
set -eu
if [ -n "${IDENTITY_BOOTSTRAP_PASSWORD_FILE:-}" ]; then
    if [ ! -r "$IDENTITY_BOOTSTRAP_PASSWORD_FILE" ]; then
        echo "Bootstrap password file is not readable" >&2
        exit 1
    fi
    KTM_IDENTITY_LOCAL_ADMIN_PASSWORD=$(cat "$IDENTITY_BOOTSTRAP_PASSWORD_FILE")
    export KTM_IDENTITY_LOCAL_ADMIN_PASSWORD
fi
exec dotnet Ktm.Api.dll "$@"
