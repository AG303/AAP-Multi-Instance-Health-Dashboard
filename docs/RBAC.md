# Read-only access model

The dashboard needs one read-only AAP token per instance and nothing else: no OpenShift, Kubernetes,
Prometheus, database or SSH access. Four instances means four tokens, each created on its own instance.

| Instance | Default token variable | Created on |
|---|---|---|
| `test` (Test) | `AAP_TEST_TOKEN` | the Test platform gateway |
| `qa` (QA) | `AAP_QA_TOKEN` | the QA platform gateway |
| `prod-warren` (PROD Warren) | `AAP_PROD_WARREN_TOKEN` | the PROD Warren platform gateway |
| `prod-milford` (PROD Milford) | `AAP_PROD_MILFORD_TOKEN` | the PROD Milford platform gateway |

A token from one instance is never valid on another, so a mixed-up URL/token pair shows up immediately
as `HTTP 401 token rejected` on that instance only.

Read-only access is enforced in three layers:

1. **Code.** The `Http` class can only send `GET` (the method is a class constant handed to
   `urllib.request.Request`); there is no POST/PUT/PATCH/DELETE code path, no basic auth and no
   password handling. The mock in `tests/` returns `405` for any other verb and `401` for another
   instance's token, and the test suite asserts both.
2. **Token scope.** An OAuth2 token with **scope `read`** cannot make changes even if its user could.
3. **Role.** The token's user is a dedicated, non-superuser account with the **Platform Auditor**
   role, which gives read access across controller, EDA and hub. The dashboard checks this
   (`gateway.least_privilege`) and warns when a token belongs to a superuser.

## Creating the token (repeat on each of the four instances)

1. Platform gateway UI: Access Management > Users > Create user `svc-aap-health` (normal user, not
   superuser). Assign the **Platform Auditor** role (Access Management > Users > Roles).
2. Log in as that user (or have an admin create it): User details > Tokens > Create token,
   scope **Read**. Copy the token once.
3. Put it on the dashboard server, either way:
   - `/etc/aap-health/aap-health.env` (mode 0600, owner `aaphealth`):
     `AAP_PROD_WARREN_TOKEN=<token>`
   - or a token file per instance, referenced by `"aap_token_file"` in `environments.json`:
     ```bash
     sudo install -m 0600 -o aaphealth -g aaphealth /dev/stdin /etc/aap-health/tokens/prod-warren.token <<<'<token>'
     ```
4. Verify without printing the token: `sudo /opt/aap-health/bin/aap-health-run --check-config`.

Token resolution order per instance: `aap_token_file`, then the variable named by `aap_token_env`
(default `AAP_<NAME>_TOKEN` with dashes as underscores), then the JSON object in
`AAP_HEALTH_SECRETS_JSON` (useful for CI). Tokens are never logged, never written to the site and never
appear in `--check-config` output; the instance page shows only where the token came from.

Token lifetime follows the gateway OAuth setting (access token expiry); set a rotation reminder for that
interval on every instance. Rotating one instance's token never affects the others.

## Verifying a token is read-only

```bash
URL=https://aap-prod-warren.example.com; TOKEN=...   # do this in a shell without history
curl -s -H "Authorization: Bearer $TOKEN" $URL/api/gateway/v1/me/ | python3 -m json.tool | grep -E 'username|is_superuser|is_system_auditor'
# expect is_superuser false; a write must be refused:
curl -s -o /dev/null -w '%{http_code}\n' -X POST -H "Authorization: Bearer $TOKEN" \
     -H 'Content-Type: application/json' -d '{"name":"x"}' $URL/api/controller/v2/organizations/   # expect 403
```

## Network access from the dashboard server

| From | To | Port | Why |
|---|---|---|---|
| dashboard server | each instance's platform gateway (`aap_url`) | 443/tcp | AAP API (GET only) and the TLS certificate expiry check |
| users' browsers | dashboard server | 443/tcp | static pages (nginx/Apache) |

Set `HTTPS_PROXY` / `NO_PROXY` in `/etc/aap-health/aap-health.env` when the server reaches the
gateways through a proxy, and `ca_bundle` per instance when the gateways use an internal CA.

## What the published site contains

Check results, metrics, instance hostnames (controller nodes), template names and gateway URLs. It
contains no tokens, passwords or job output. Serve it to an internal audience only (the nginx/Apache
snippets restrict by source network), or set `"redact": true` to mask hostnames, URLs and IP addresses.
