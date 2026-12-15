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
package io.trino.tests.product.jdbc;

/**
 * OIDC environment with refresh-token support and short access-token TTL.
 */
public class JdbcOidcRefreshEnvironment
        extends JdbcOidcEnvironment
{
    static final int SHORT_ACCESS_TOKEN_TTL_SECONDS = 5;
    static final int ISSUED_TOKEN_TIMEOUT_SECONDS = 25;

    @Override
    protected int accessTokenTtlSeconds()
    {
        return SHORT_ACCESS_TOKEN_TTL_SECONDS;
    }

    @Override
    protected String getBaseConfigProperties()
    {
        return super.getBaseConfigProperties() +
                "http-server.authentication.oauth2.scopes=openid,offline\n" +
                "http-server.authentication.oauth2.refresh-tokens=true\n" +
                "http-server.authentication.oauth2.refresh-tokens.issued-token.timeout=" + ISSUED_TOKEN_TIMEOUT_SECONDS + "s\n";
    }
}
