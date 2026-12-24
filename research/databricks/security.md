# Security

| Topic | How it is handled |
| --- | --- |
| Token | Read from `connection-password`, which Trino treats as a secret. In the local stack it comes from `.env`, which Git ignores |
| OAuth secret | `databricks.oauth.client-secret` is marked security-sensitive, so it is masked in logs and error messages (tested) |
| Connection URL | Is logged by Trino. It must not hold a token; the documentation says so |
| Permissions | Every query runs as the configured identity. Unity Catalog decides what it can list and read, including row filters and column masks |
| Writes | Denied by the connector's access control for every statement and for the `system.execute` procedure (tested). No raw-query function is exposed |
| Transport | The driver uses HTTPS on port 443 and verifies certificates by default |
| Frontend | The workbench never sees connector credentials; it only sends SQL to Trino |
| Driver telemetry | The driver can send usage telemetry to Databricks. It was not reviewed which data that includes; `EnableTelemetry=0` in the URL is the driver parameter for it |

## Limits to know

- One identity per catalog. Trino users are not mapped to Databricks users, so Trino access control must restrict who may use the catalog.
- A personal access token belongs to a person and expires. For production, use a service principal with OAuth.
- User-to-machine OAuth (browser login) is not supported: a server has no browser.
- The driver JAR was not scanned for known vulnerabilities in this work. Its dependencies are shaded inside it, so a scanner must inspect the JAR itself.
