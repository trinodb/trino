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
package io.trino.plugin.ldapgroup;

import com.google.common.collect.ImmutableSet;
import io.airlift.units.Duration;
import io.trino.plugin.base.ldap.LdapClient;
import io.trino.plugin.base.ldap.LdapQuery;
import io.trino.spi.security.GroupProvider;
import org.junit.jupiter.api.Test;

import javax.naming.NamingEnumeration;
import javax.naming.NamingException;
import javax.naming.directory.SearchResult;

import java.util.NoSuchElementException;

import static org.assertj.core.api.Assertions.assertThat;

class TestLdapGroupProviderFailureCaching
{
    @Test
    public void testSingleQueryProviderRetriesAfterFailure()
    {
        FailingOnceLdapClient ldapClient = new FailingOnceLdapClient();
        GroupProvider provider = new LdapSingleQueryGroupProvider(
                ldapClient,
                cacheEnabledConfig(),
                new LdapSingleQueryGroupProviderConfig());

        assertFailureIsNotCached(provider, ldapClient);
    }

    @Test
    public void testFilteringProviderRetriesAfterFailure()
    {
        FailingOnceLdapClient ldapClient = new FailingOnceLdapClient();
        GroupProvider provider = new LdapFilteringGroupProvider(
                ldapClient,
                _ -> ImmutableSet.of(),
                cacheEnabledConfig());

        assertFailureIsNotCached(provider, ldapClient);
    }

    private static LdapGroupProviderConfig cacheEnabledConfig()
    {
        return new LdapGroupProviderConfig()
                .setLdapUserBaseDN("ou=users,dc=trino,dc=testldap,dc=com")
                .setLdapGroupCacheTtl(Duration.valueOf("10m"));
    }

    private static void assertFailureIsNotCached(GroupProvider provider, FailingOnceLdapClient ldapClient)
    {
        assertThat(provider.getGroups("alicea")).isEmpty();
        assertThat(provider.getGroups("alicea")).isEmpty();
        assertThat(provider.getGroups("alicea")).isEmpty();
        assertThat(ldapClient.queryCount).isEqualTo(2);
    }

    private static class FailingOnceLdapClient
            implements LdapClient
    {
        private int queryCount;

        @Override
        public <T> T processLdapContext(String userName, String password, LdapContextProcessor<T> contextProcessor)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public <T> T executeLdapQuery(
                String userName,
                String password,
                LdapQuery ldapQuery,
                LdapSearchResultProcessor<T> resultProcessor)
                throws NamingException
        {
            queryCount++;
            if (queryCount == 1) {
                throw new NamingException("LDAP unavailable");
            }
            return resultProcessor.process(new EmptySearchResults());
        }
    }

    private static class EmptySearchResults
            implements NamingEnumeration<SearchResult>
    {
        @Override
        public SearchResult next()
        {
            throw new NoSuchElementException();
        }

        @Override
        public boolean hasMore()
        {
            return false;
        }

        @Override
        public void close() {}

        @Override
        public boolean hasMoreElements()
        {
            return false;
        }

        @Override
        public SearchResult nextElement()
        {
            throw new NoSuchElementException();
        }
    }
}
