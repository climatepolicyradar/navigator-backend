#!/bin/bash

# Usage - source this file and run trigger_ingest

# ---------- Functions ----------


get_token () {
    API_HOST=https://$(pulumi config get backend:app_domain)
    SUPERUSER_EMAIL=$(pulumi config get backend:superuser_email)
    SUPERUSER_PASSWORD=$(pulumi config get backend:superuser_password)
    curl -s \
    -H "Content-Type: application/x-www-form-urlencoded" \
    -d "username=$SUPERUSER_EMAIL&password=$SUPERUSER_PASSWORD" \
        ${API_HOST}/api/tokens | \
        jq ".access_token" | tr -d '"'
}

trigger_ingest() {
    TOKEN=$(get_token)
    API_HOST=https://$(pulumi config get backend:app_domain)
    URL=${API_HOST}/api/v1/admin/start-ingest
    echo Uploading to ${URL}
    curl -v \
        -X POST \
        -H "Authorization: Bearer ${TOKEN}" \
        ${URL}
}

echo The following function is now available:
echo "    👉  trigger_ingest"
echo ""
echo "These use the env vars: "
echo "    👉  API_HOST"
echo "    👉  SUPERUSER_EMAIL"
echo "    👉  SUPERUSER_PASSWORD"
echo ""

