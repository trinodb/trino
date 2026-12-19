/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.jdbc;

import io.trino.client.uri.PropertyName;

public enum TrinoConnectionProperty
{
    ACCESS_TOKEN(PropertyName.ACCESS_TOKEN),
    CATALOG(PropertyName.CATALOG),
    CLIENT_INFO(PropertyName.CLIENT_INFO),
    CLIENT_TAGS(PropertyName.CLIENT_TAGS),
    DISABLE_COMPRESSION(PropertyName.DISABLE_COMPRESSION),
    ENCODING(PropertyName.ENCODING),
    EXTERNAL_AUTHENTICATION(PropertyName.EXTERNAL_AUTHENTICATION),
    EXTERNAL_AUTHENTICATION_REDIRECT_HANDLERS(PropertyName.EXTERNAL_AUTHENTICATION_REDIRECT_HANDLERS),
    EXTERNAL_AUTHENTICATION_TOKEN_CACHE(PropertyName.EXTERNAL_AUTHENTICATION_TOKEN_CACHE),
    EXTRA_CREDENTIALS(PropertyName.EXTRA_CREDENTIALS),
    EXTRA_HEADERS(PropertyName.EXTRA_HEADERS),
    HTTP_LOGGING_LEVEL(PropertyName.HTTP_LOGGING_LEVEL),
    HTTP_PROXY(PropertyName.HTTP_PROXY),
    KERBEROS_CONFIG_PATH(PropertyName.KERBEROS_CONFIG_PATH),
    KERBEROS_CREDENTIAL_CACHE_PATH(PropertyName.KERBEROS_CREDENTIAL_CACHE_PATH),
    KERBEROS_KEYTAB_PATH(PropertyName.KERBEROS_KEYTAB_PATH),
    KERBEROS_PRINCIPAL(PropertyName.KERBEROS_PRINCIPAL),
    KERBEROS_REMOTE_SERVICE_NAME(PropertyName.KERBEROS_REMOTE_SERVICE_NAME),
    KERBEROS_SERVICE_PRINCIPAL_PATTERN(PropertyName.KERBEROS_SERVICE_PRINCIPAL_PATTERN),
    KERBEROS_USE_CANONICAL_HOSTNAME(PropertyName.KERBEROS_USE_CANONICAL_HOSTNAME),
    OAUTH2_CLIENT_ID(PropertyName.OAUTH2_CLIENT_ID),
    OAUTH2_CLIENT_SECRET(PropertyName.OAUTH2_CLIENT_SECRET),
    OAUTH2_SCOPE(PropertyName.OAUTH2_SCOPE),
    OAUTH2_TOKEN_ENDPOINT(PropertyName.OAUTH2_TOKEN_ENDPOINT),
    PASSWORD(PropertyName.PASSWORD),
    RESOURCE_ESTIMATES(PropertyName.RESOURCE_ESTIMATES),
    SCHEMA(PropertyName.SCHEMA),
    SESSION_PROPERTIES(PropertyName.SESSION_PROPERTIES),
    SESSION_USER(PropertyName.SESSION_USER),
    SOCKS_PROXY(PropertyName.SOCKS_PROXY),
    SOURCE(PropertyName.SOURCE),
    SQL_PATH(PropertyName.SQL_PATH),
    SSL(PropertyName.SSL),
    SSL_KEY_STORE_PASSWORD(PropertyName.SSL_KEY_STORE_PASSWORD),
    SSL_KEY_STORE_PATH(PropertyName.SSL_KEY_STORE_PATH),
    SSL_KEY_STORE_TYPE(PropertyName.SSL_KEY_STORE_TYPE),
    SSL_TRUST_STORE_PASSWORD(PropertyName.SSL_TRUST_STORE_PASSWORD),
    SSL_TRUST_STORE_PATH(PropertyName.SSL_TRUST_STORE_PATH),
    SSL_TRUST_STORE_TYPE(PropertyName.SSL_TRUST_STORE_TYPE),
    SSL_USE_SYSTEM_KEY_STORE(PropertyName.SSL_USE_SYSTEM_KEY_STORE),
    SSL_USE_SYSTEM_TRUST_STORE(PropertyName.SSL_USE_SYSTEM_TRUST_STORE),
    SSL_VERIFICATION(PropertyName.SSL_VERIFICATION),
    TIMEOUT(PropertyName.TIMEOUT),
    TIMEZONE(PropertyName.TIMEZONE),
    TRACE_TOKEN(PropertyName.TRACE_TOKEN),
    USER(PropertyName.USER);

    private final String key;

    TrinoConnectionProperty(PropertyName propertyName)
    {
        key = propertyName.toString();
    }

    public String getKey()
    {
        return key;
    }
}
