# Setting up a Salesforce org for the connector — complete guide

This is the full, click-by-click procedure to connect the Trino `salesforce` connector to a
Salesforce org. The connector signs in with **OAuth**, never with a username and password. The
recommended method is an **External Client App** using the **client credentials flow**, which
produces the three values the catalog needs:

```properties
salesforce.instance-url=https://<my-domain>.my.salesforce.com
salesforce.client-id=<Consumer Key>
salesforce.client-secret=<Consumer Secret>
```

Two alternative auth methods (JWT bearer, and a fixed access token for development) are at the end.

---

## 0. Prerequisites

- A Salesforce org you administer. A free **Developer Edition** org works and does not expire:
  sign up at <https://developer.salesforce.com/signup>. A trial org (for example one created from
  salesforce.com) also works but expires in 30 days.
- **My Domain** must be deployed. The client credentials flow requires it. Every org created since
  Winter '21 has it on by default (trial and Developer Edition included). To confirm:
  Setup → Quick Find → **My Domain** → the registration shows "Deployed to Users".
- A user to run the connector as. Use a dedicated, least-privilege **integration user**, not a
  person's admin login, in production. For a trial, the admin user is fine.
- Network access from the Trino coordinator and workers to `https://<my-domain>.my.salesforce.com`
  on port 443.

---

## 1. Log in and find the instance URL

1. Log in at `https://login.salesforce.com` (or your org's My Domain URL). For a sandbox, use
   `https://test.salesforce.com`.
2. The connector's `salesforce.instance-url` is the **My Domain** URL, **not** the Lightning URL:
   - Lightning address bar shows `https://<name>.lightning.force.com` — do **not** use this.
   - Use `https://<name>.my.salesforce.com`.
   - For example, My Domain `example` →
     `https://example.my.salesforce.com`.
3. You can confirm the API host is reachable without logging in:
   ```bash
   curl -s -o /dev/null -w "%{http_code}\n" https://<name>.my.salesforce.com/services/data/
   # 200 means reachable
   ```

---

## 2. Create the External Client App

> Newer orgs show **External Client Apps**. Older orgs show **Connected Apps** instead
> (App Manager → New Connected App); the field names are the same, and the client credentials
> flow and Run-As user live under **Manage → Edit Policies** there.

1. Click the **gear icon** (top right) → **Setup**. Setup opens on `*.my.salesforce-setup.com`.
2. In **Quick Find** (top left), type `App Manager` → click **App Manager**.
3. Top right, click **New App ▾** → **New External Client App**.
4. Fill **Basic Information**:
   - **External Client App Name:** `Trino Connector`
   - **API Name:** auto-fills to `Trino_Connector` (leave it)
   - **Contact Email:** your email (the verification code in step 4 goes here)
   - **Distribution State:** `Local`
   - Contact Phone / Info URL / Logo / Icon / Description: leave blank
5. Click to expand **API (Enable OAuth Settings)**.
6. Tick **Enable OAuth**. A **Callback URL** field and the scope picker appear.
7. **Callback URL:** `https://login.salesforce.com/services/oauth2/callback`
   - Required field. The client credentials flow never redirects, so any valid https URL works;
     this is the conventional placeholder.
8. **OAuth Scopes:** in **Available OAuth Scopes**, select **Manage user data via APIs (api)**,
   then click the **►** arrow to move it into **Selected OAuth Scopes**.
   - Optionally also add **Perform requests at any time (refresh_token, offline_access)**. Not
     needed for client credentials.
9. Scroll to **Flow Enablement** → tick **Enable Client Credentials Flow** → click **OK** on the
   "Anyone with the consumer key and consumer secret can access your org…" warning.
10. Leave the **Security** section at its defaults (PKCE and refresh-token rotation are preselected
    and do not affect client credentials).
11. Click **Create**. A green **Success!** toast confirms it, and the app page shows
    **App Status: Enabled**. Salesforce notes it can take 2–10 minutes to fully activate.

---

## 3. Enable the flow at the policy level and set the Run-As user

The create form's checkbox turns the flow on, but the **Run-As user** is set on the policy. Every
request runs as that user; their object, field, and record permissions decide what the connector
can read.

1. On the app's detail page, open the **Policies** tab.
2. Click **Edit** (top right of the Policies panel). The fields become editable and a **Save**
   button appears at the bottom.
3. Expand **OAuth Policies**. Under **OAuth Flows and External Client App Enhancements**, tick
   **Enable Client Credentials Flow**.
   - A **Run As (Username)** field appears directly below the checkbox.
4. In **Run As (Username)**, enter the integration user's username, for example
   `integration.user@example.com`.
5. **IP Relaxation** (under App Authorization): leave at **Enforce IP restrictions** unless the
   Run-As user's profile sets login-IP ranges. Trial / Developer admin profiles set none, so
   enforcement does not block the token call. If a token request later fails on IP, either add the
   caller's public IP under **Setup → Network Access → New** (start and end = that IP), or change
   this to a relaxed option.
6. Leave **Permitted Users** = "All users can self-authorize" and the refresh-token policy as is.
7. Click **Save**. A **Success!** toast confirms "The external client app Trino Connector was
   saved."

---

## 4. Copy the Consumer Key and Consumer Secret

1. On the app page, open the **Settings** tab.
2. Expand **OAuth Settings**.
3. Click **Consumer Key and Secret**. This opens a new tab.
4. **Verify Your Identity:** Salesforce emails a verification code to the app's Contact Email.
   Open that email, copy the code, paste it into **Verification Code**, click **Verify**.
   - If no email arrives, click **Resend Code**, and check spam.
5. The next page shows:
   - **Consumer Key** → this is `salesforce.client-id`
   - **Consumer Secret** (click **Click to reveal**) → this is `salesforce.client-secret`
6. Copy both somewhere safe. Treat the secret like a password.

---

## 5. Grant the Run-As user data access

The connector sees only what the Run-As user is allowed to see. On that user's **Profile** or a
**Permission Set** assigned to them:

1. **System Permissions → API Enabled** (required; without it every call is refused).
2. **Object Settings** → `Read` on each object the catalog queries. Use `View All` only if the
   connector must read records the user does not own.
3. **Field-Level Security** → `Read` (Visible) on the fields the queries need. A field hidden by
   FLS is simply not returned by the API, so a column can appear missing or always null.
4. For custom objects, use the API name shown in **Setup → Object Manager → <Object> → Details**
   (custom objects end in `__c`, e.g. `Invoice__c`).

---

## 6. Create the Trino catalog

Create `etc/catalog/salesforce.properties` on the coordinator and workers:

```properties
connector.name=salesforce
salesforce.instance-url=https://example.my.salesforce.com
salesforce.auth-type=OAUTH2
salesforce.client-id=${ENV:SALESFORCE_CLIENT_ID}
# Redacted in logs
salesforce.client-secret=${ENV:SALESFORCE_CLIENT_SECRET}
# REST for selective queries, Bulk API 2.0 above the row threshold
salesforce.query-mode=AUTO
```

Keep the secret out of Git with [Trino secrets](https://trino.io/docs/current/security/secrets.html)
or environment variables, as the `${ENV:...}` placeholders do. The full list of properties is in
[`docs/src/main/sphinx/connector/salesforce.md`](../../docs/src/main/sphinx/connector/salesforce.md).

For the local Docker setup in this repo, the catalog file and env wiring already exist:
`docker/cdata/catalog/salesforce.properties` plus `SALESFORCE_*` in `docker/cdata/.env.example`
and `docker-compose.yml`.

---

## 7. Verify

### 7a. Check the token endpoint directly (no Trino needed)

```bash
curl -s https://example.my.salesforce.com/services/oauth2/token \
  --data-urlencode grant_type=client_credentials \
  --data-urlencode client_id="$SALESFORCE_CLIENT_ID" \
  --data-urlencode client_secret="$SALESFORCE_CLIENT_SECRET"
```

Success returns JSON with `access_token` and `instance_url`. Common failures:
`invalid_client` (wrong key/secret or app not active yet), `invalid_grant` with
"no client credentials user enabled" (Run-As user not set — redo step 3).

### 7b. Query from Trino

```sql
SHOW TABLES FROM salesforce.default;
SHOW COLUMNS FROM salesforce.default.account;
SELECT name, annualrevenue FROM salesforce.default.account LIMIT 10;
```

### 7c. Run the automated live test

```bash
export SALESFORCE_INSTANCE_URL=https://example.my.salesforce.com
export SALESFORCE_CLIENT_ID=<Consumer Key>
export SALESFORCE_CLIENT_SECRET=<Consumer Secret>
./mvnw -pl plugin/trino-salesforce test -Dtest=TestSalesforceLive
```

[`TestSalesforceLive`](../../plugin/trino-salesforce/src/test/java/io/trino/plugin/salesforce/TestSalesforceLive.java)
lists metadata and checks that pushed-down results match Trino's own. Without the env vars it is
skipped.

---

## Troubleshooting

| Symptom | Cause | Fix |
| --- | --- | --- |
| `invalid_client` from the token endpoint | Wrong consumer key/secret, or the app is not active yet | Re-copy both; wait a few minutes after creating the app |
| `invalid_grant` – "no client credentials user enabled" | Run-As user not set, or flow not enabled on the policy | Redo step 3 |
| Token request fails on IP / `invalid_grant` ip restricted | Run-As user's profile restricts login IPs | Add the caller IP under Setup → Network Access, or relax IP on the app (step 3.5) |
| `SHOW TABLES` is empty or a table is missing | Run-As user cannot query that object, or lacks API Enabled | Grant API Enabled and object `Read` (step 5) |
| A column is missing or always null | Field-level security hides it from the user | Grant `Read` on the field (step 5) |
| `INVALID_LOGIN` | That is SOAP username/password login, which this connector does not use | Use the client credentials flow above |
| App has no "Enable Client Credentials Flow" option | Org predates External Client Apps | Use App Manager → New Connected App; same fields under Manage → Edit Policies |

---

## Alternative auth methods

### JWT bearer flow (production, no secret shared)

Instead of a consumer secret, the connector signs a JWT with a private key whose certificate is
registered on the app.

1. Generate a key pair and self-signed certificate:
   ```bash
   openssl req -x509 -newkey rsa:2048 -keyout server.key -out server.crt -days 3650 -nodes \
     -subj "/CN=trino-salesforce"
   # Convert the key to PKCS#8 PEM (what the connector reads):
   openssl pkcs8 -topk8 -nocrypt -in server.key -out server.pk8.pem
   ```
2. In the External Client App's OAuth settings, enable **Use digital signatures** and upload
   `server.crt`. Enable the **JWT bearer flow** under Flow Enablement.
3. Pre-authorize the user (Permitted Users = admin-approved, assign a profile/permission set), or
   have the user approve once.
4. Catalog:
   ```properties
   salesforce.auth-type=JWT
   salesforce.client-id=<Consumer Key>
   salesforce.jwt.username=<integration user>
   salesforce.jwt.private-key-file=/etc/trino/salesforce/server.pk8.pem
   salesforce.jwt.audience=https://login.salesforce.com   # https://test.salesforce.com for sandbox
   ```

### Fixed access token (development only)

For a quick local test you can paste a session/access token the connector uses as-is. It cannot be
renewed, so it stops working when it expires.

```properties
salesforce.auth-type=ACCESS_TOKEN
salesforce.access-token=${ENV:SALESFORCE_ACCESS_TOKEN}
```

Obtain a token from step 7a (`access_token`) or any OAuth flow.

---

## Why not username/password

Salesforce's SOAP `login()` with a username, password, and security token is a different
mechanism. It breaks whenever the token is reset or the password changes, is blocked by login-IP
checks from new locations (`LOGIN_MUST_USE_SECURITY_TOKEN` / `INVALID_LOGIN`), and is not a flow
this connector implements. The client credentials flow above needs no password or token and is the
supported path.
