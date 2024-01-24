#!/bin/bash

# Usage - source this file and run the functions

# ---------- Functions ----------

check_auth_env () {
    FAILED=""
    if [ -z "$API_HOST" ]; then
        echo "API_HOST env var must be set"
        FAILED="True"
    fi
    if [ -z "$SUPERUSER_EMAIL" ]; then
        echo "SUPERUSER_EMAIL env var must be set"
        FAILED="True"
    fi
    if [ -z "$SUPERUSER_PASSWORD" ]; then
        echo "SUPERUSER_PASSWORD env var must be set"
        FAILED="True"
    fi
    if [ ! -z "$FAILED" ]; then
        echo "Auth environment check failed, please set the required authentication environment variables"
        echo ""
        return 1
    fi
}

get_token () {
    check_auth_env || return 1
    curl -s \
    -H "Content-Type: application/x-www-form-urlencoded" \
    -d "username=$SUPERUSER_EMAIL&password=$SUPERUSER_PASSWORD" \
        ${API_HOST}/api/tokens | \
        jq ".access_token" | tr -d '"'
}

upload_csv () {
    TOKEN=$(get_token)
    URL=${API_HOST}/api/v1/admin/bulk-ingest/cclw
    echo Uploading to ${URL}
    curl -v \
        -H "Authorization: Bearer ${TOKEN}" \
        -F "law_policy_csv=@${CSV_DOCS}" \
        -F "events_csv=@${CSV_EVENTS}" \
        ${URL}
}

echo The following function is now available:
echo "    👉  upload_csv"
echo ""
echo "These use the env vars: "
echo "    👉  API_HOST"
echo "    👉  SUPERUSER_EMAIL"
echo "    👉  SUPERUSER_PASSWORD"
echo ""
