# Security

| Check | Result | Evidence |
|---|---|---|
| Secrets in the log | PASS | The client secret and the access token appear as `[REDACTED]`. No configured secret and no session token was found in the logs of two servers |
| Secrets in the repository | PASS | The 7 configured secrets and ids were searched in 147 files: none found. `.env` is ignored by Git |
| Client id in the log | Accepted | It is printed at startup. It is useless without the secret |
| Injection through values | PASS | Values are escaped or not sent: `testEscaping` |
| Injection through names | PASS | Only names that match an identifier are accepted: `testIdentifierValidation` |
| HTTPS is required | PASS | `testInsecureInstanceUrl` |
| Certificate is verified | PASS | Live: `SSLHandshakeException` for a self-signed certificate |
| Token is not sent to another host | PASS | Redirects are refused: `testRedirectIsNotFollowed` |
| Read-only | PASS | Six kinds of write statement are refused |

## Findings

- **S-1 (P2, configuration):** the integration user can read almost everything, including `OauthToken`, `PermissionSet` and other
  system objects. Everyone who can query the catalog sees the same. Give the user read access to the needed objects only, and restrict
  the catalog in Trino.
- **S-2 (P1, operation):** the credentials of this organization were shared in a chat during the setup. Replace the client secret, the password and
  the security token before any real data is used.
- **S-3 (information):** Trino itself was used without a password at `localhost`. Do not expose this setup.
