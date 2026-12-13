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
package io.trino.tests.product.ldap;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.images.builder.Transferable;

/**
 * LDAP environment with referral-enabled OpenLDAP over LDAPS and a fallback file password authenticator.
 */
public class LdapBasicEnvironment
        extends LdapEnvironment
{
    private static final String ONLY_FILE_USER_PASSWORD = "secondFILEPass123";

    @Override
    protected String getOpenLdapImage()
    {
        return OPENLDAP_REFERRALS_IMAGE;
    }

    @Override
    protected String getBaseConfigProperties()
    {
        return super.getBaseConfigProperties() +
                "password-authenticator.config-files=etc/password-authenticator.properties,etc/file-authenticator.properties\n";
    }

    private String getLdapPasswordAuthenticatorProperties()
    {
        return """
               password-authenticator.name=ldap
               ldap.url=ldaps://ldapserver:636
               ldap.ssl.keystore.path=/etc/trino/certs/%s
               ldap.ssl.truststore.path=/etc/trino/certs/openldap-certificate.pem
               ldap.user-bind-pattern=uid=${USER},ou=America,dc=trino,dc=testldap,dc=com:uid=${USER},ou=Asia,dc=trino,dc=testldap,dc=com
               ldap.user-base-dn=ou=World,dc=trino,dc=testldap,dc=com
               ldap.ignore-referrals=false
               ldap.group-auth-pattern=(&(objectClass=inetOrgPerson)(uid=${USER})(memberof=cn=DefaultGroup,ou=America,dc=trino,dc=testldap,dc=com))
               """.formatted(TRINO_LDAP_CLIENT_CERT_FILE);
    }

    @Override
    protected void configureTrino(GenericContainer<?> container)
    {
        container.withCopyToContainer(
                Transferable.of(getBaseConfigProperties()),
                "/etc/trino/config.properties");

        container.withCopyToContainer(
                Transferable.of(getLdapPasswordAuthenticatorProperties()),
                "/etc/trino/password-authenticator.properties");

        container.withCopyToContainer(
                Transferable.of(
                        """
                        password-authenticator.name=file
                        file.password-file=etc/password.db
                        """),
                "/etc/trino/file-authenticator.properties");

        // OnlyFileUser:secondFILEPass123 (bcrypt hash)
        container.withCopyToContainer(
                Transferable.of("OnlyFileUser:$2y$10$002FmBq75Pos5V5esmi2k.86UpK6BbJRYHt9fpehdj1pJ6xZy5c1S\n"),
                "/etc/trino/password.db");
    }

    public String getOnlyFileUser()
    {
        return "OnlyFileUser";
    }

    public String getOnlyFileUserPassword()
    {
        return ONLY_FILE_USER_PASSWORD;
    }
}
