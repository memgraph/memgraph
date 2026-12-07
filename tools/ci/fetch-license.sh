#!/usr/bin/env bash
# Fetch a Memgraph Enterprise license from the CI license API and export it
# to later steps of the current GitHub Actions job.
#
# Required environment:
#   CI_LICENSE_API_ENDPOINT  URL of the license API (reachable over Tailscale)
#   CI_LICENSE_API_KEY       Bearer token for the license API
#   GITHUB_ENV               Set by GitHub Actions
#
# On success, MEMGRAPH_ENTERPRISE_LICENSE and MEMGRAPH_ORGANIZATION_NAME are
# masked in the job log and written to $GITHUB_ENV. Credentials are read from
# the environment rather than arguments so they never appear in process lists.
set -euo pipefail

if [[ -z "${CI_LICENSE_API_ENDPOINT:-}" || -z "${CI_LICENSE_API_KEY:-}" ]]; then
  echo "::error::CI_LICENSE_API_ENDPOINT or CI_LICENSE_API_KEY is empty; check the org secrets are visible to this repository"
  exit 1
fi
if [[ -z "${GITHUB_ENV:-}" ]]; then
  echo "::error::GITHUB_ENV is not set; this script must run inside a GitHub Actions job"
  exit 1
fi

# json.dumps escapes the hostname, so quotes or backslashes in it cannot break the body.
payload=$(python3 -c 'import json, socket; print(json.dumps({"organizationName": "CI - " + socket.gethostname()}))')
# The Authorization header is passed on stdin (-H @-) so the token never appears in curl's argv.
# <<< is handled by bash itself, so no other process sees the token either.
response=$(curl -sS --fail --retry 3 --retry-connrefused --retry-delay 5 --max-time 30 \
  -X POST "$CI_LICENSE_API_ENDPOINT" \
  -H @- \
  -H "Content-Type: application/json" \
  -d "$payload" <<<"Authorization: Bearer $CI_LICENSE_API_KEY")

# One field per line: licenseKey, organizationName, expirationDate.
if ! fields=$(python3 -c '
import json, sys
data = json.load(sys.stdin)
for field in ("licenseKey", "organizationName", "expirationDate"):
    print(str(data.get(field) or "").replace("\n", " "))
' <<<"$response" 2>/dev/null); then
  echo "::error::License API returned a response that is not valid JSON"
  exit 1
fi
mapfile -t values <<<"$fields"
license_key=${values[0]:-}
organization_name=${values[1]:-}
expiration_date=${values[2]:-}

if [[ -z "$license_key" || -z "$organization_name" ]]; then
  echo "::error::License API response is missing licenseKey or organizationName"
  exit 1
fi

# Mask before the values can appear anywhere in the log.
echo "::add-mask::${license_key}"
echo "::add-mask::${organization_name}"

# Values written to GITHUB_ENV override the workflow-level env for later steps in this job.
echo "MEMGRAPH_ENTERPRISE_LICENSE=${license_key}" >> "$GITHUB_ENV"
echo "MEMGRAPH_ORGANIZATION_NAME=${organization_name}" >> "$GITHUB_ENV"
echo "Fetched enterprise license (expires ${expiration_date:-unknown})"
