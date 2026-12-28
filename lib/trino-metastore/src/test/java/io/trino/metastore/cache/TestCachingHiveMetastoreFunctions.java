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
package io.trino.metastore.cache;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.airlift.units.Duration;
import io.trino.metastore.Database;
import io.trino.metastore.HiveColumnStatistics;
import io.trino.metastore.HiveMetastore;
import io.trino.metastore.HivePrincipal;
import io.trino.metastore.HivePrivilegeInfo;
import io.trino.metastore.HivePrivilegeInfo.HivePrivilege;
import io.trino.metastore.HiveType;
import io.trino.metastore.Partition;
import io.trino.metastore.PartitionStatistics;
import io.trino.metastore.PartitionWithStatistics;
import io.trino.metastore.PrincipalPrivileges;
import io.trino.metastore.StatisticsUpdateMode;
import io.trino.metastore.Table;
import io.trino.metastore.TableInfo;
import io.trino.metastore.cache.CachingHiveMetastore.ObjectType;
import io.trino.metastore.cache.CachingHiveMetastore.StatsRecording;
import io.trino.metastore.cache.SharedHiveMetastoreCache.ImpersonationCachingHiveMetastoreFactory;
import io.trino.spi.TrinoException;
import io.trino.spi.function.LanguageFunction;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.spi.security.RoleGrant;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.trino.metastore.cache.CachingHiveMetastore.ObjectType.OTHER;
import static io.trino.metastore.cache.CachingHiveMetastore.ObjectType.PARTITION;
import static io.trino.metastore.cache.CachingHiveMetastore.ObjectType.STATS;
import static io.trino.metastore.cache.CachingHiveMetastore.createPerTransactionCache;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.security.PrincipalType.USER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestCachingHiveMetastoreFunctions
{
    private static final Duration CACHE_TTL = new Duration(5, TimeUnit.MINUTES);
    private static final Duration REFRESH_INTERVAL = new Duration(1, TimeUnit.MINUTES);

    private static final LanguageFunction FUNCTION_FOO = languageFunction("foo_v1", "FUNCTION foo() RETURNS int RETURN 1");
    private static final LanguageFunction FUNCTION_FOO_V2 = languageFunction("foo_v2", "FUNCTION foo() RETURNS int RETURN 2");
    private static final LanguageFunction FUNCTION_BAR = languageFunction("bar_v1", "FUNCTION bar() RETURNS int RETURN 3");
    private static final LanguageFunction FUNCTION_OTHER_DB = languageFunction("baz_v1", "FUNCTION baz() RETURNS int RETURN 4");

    @Test
    public void testGetFunctionsCachedForExistingAndMissingLookups()
    {
        CountingFunctionMetastore delegate = new CountingFunctionMetastore();
        delegate.putFunction("db1", "foo", FUNCTION_FOO);

        CachingHiveMetastore metastore = createCachingMetastore(delegate, CACHE_TTL, true, ImmutableSet.copyOf(ObjectType.values()));

        // Existing function: 15 repeated probes -> 1 delegate RPC
        for (int i = 0; i < 15; i++) {
            assertThat(metastore.getFunctions("db1", "foo")).containsExactly(FUNCTION_FOO);
        }
        assertThat(delegate.getFunctionsCalls()).isEqualTo(1);

        // Missing function (e.g., built-in function probed via sql.path): 15 repeated probes -> 1 delegate RPC
        for (int i = 0; i < 15; i++) {
            assertThat(metastore.getFunctions("db1", "abs")).isEmpty();
        }
        assertThat(delegate.getFunctionsCalls()).isEqualTo(2);

        assertThat(metastore.getFunctionsStats().getRequestCount()).isEqualTo(30);
        assertThat(metastore.getFunctionsStats().getHitRate()).isEqualTo(28.0 / 30.0);
    }

    @Test
    public void testGetAllFunctionsCached()
    {
        CountingFunctionMetastore delegate = new CountingFunctionMetastore();
        delegate.putFunction("db1", "foo", FUNCTION_FOO);
        delegate.putFunction("db1", "bar", FUNCTION_BAR);

        CachingHiveMetastore metastore = createCachingMetastore(delegate, CACHE_TTL, true, ImmutableSet.copyOf(ObjectType.values()));

        // 10 repeated calls -> 1 delegate RPC
        for (int i = 0; i < 10; i++) {
            assertThat(metastore.getAllFunctions("db1")).containsExactlyInAnyOrder(FUNCTION_FOO, FUNCTION_BAR);
        }
        assertThat(delegate.getAllFunctionsCalls()).isEqualTo(1);
        assertThat(metastore.getAllFunctionsStats().getRequestCount()).isEqualTo(10);
        assertThat(metastore.getAllFunctionsStats().getHitRate()).isEqualTo(0.9);
    }

    @Test
    public void testFunctionDdlInvalidation()
    {
        CountingFunctionMetastore delegate = new CountingFunctionMetastore();
        delegate.putFunction("db1", "bar", FUNCTION_BAR);
        delegate.putFunction("db2", "baz", FUNCTION_OTHER_DB);

        CachingHiveMetastore metastore = createCachingMetastore(delegate, CACHE_TTL, true, ImmutableSet.copyOf(ObjectType.values()));

        // Warm caches for db1 (foo missing, bar present, allFunctions) and db2
        assertThat(metastore.getFunctions("db1", "foo")).isEmpty();
        assertThat(metastore.getFunctions("db1", "bar")).containsExactly(FUNCTION_BAR);
        assertThat(metastore.getAllFunctions("db1")).containsExactly(FUNCTION_BAR);
        assertThat(metastore.getFunctions("db2", "baz")).containsExactly(FUNCTION_OTHER_DB);
        assertThat(metastore.getAllFunctions("db2")).containsExactly(FUNCTION_OTHER_DB);
        assertThat(delegate.getFunctionsCalls()).isEqualTo(3);
        assertThat(delegate.getAllFunctionsCalls()).isEqualTo(2);

        // createFunction invalidates db1.foo and db1 allFunctions, leaving db1.bar and db2 cached
        metastore.createFunction("db1", "foo", FUNCTION_FOO);
        assertThat(metastore.getFunctions("db1", "foo")).containsExactly(FUNCTION_FOO);
        assertThat(metastore.getAllFunctions("db1")).containsExactlyInAnyOrder(FUNCTION_FOO, FUNCTION_BAR);
        assertThat(metastore.getFunctions("db1", "bar")).containsExactly(FUNCTION_BAR);
        assertThat(metastore.getFunctions("db2", "baz")).containsExactly(FUNCTION_OTHER_DB);
        assertThat(metastore.getAllFunctions("db2")).containsExactly(FUNCTION_OTHER_DB);
        assertThat(delegate.getFunctionsCalls()).isEqualTo(4);
        assertThat(delegate.getAllFunctionsCalls()).isEqualTo(3);

        // replaceFunction invalidates db1.foo and db1 allFunctions, leaving db1.bar and db2 cached
        metastore.replaceFunction("db1", "foo", FUNCTION_FOO_V2);
        assertThat(metastore.getFunctions("db1", "foo")).containsExactly(FUNCTION_FOO_V2);
        assertThat(metastore.getAllFunctions("db1")).containsExactlyInAnyOrder(FUNCTION_FOO_V2, FUNCTION_BAR);
        assertThat(metastore.getFunctions("db1", "bar")).containsExactly(FUNCTION_BAR);
        assertThat(metastore.getFunctions("db2", "baz")).containsExactly(FUNCTION_OTHER_DB);
        assertThat(metastore.getAllFunctions("db2")).containsExactly(FUNCTION_OTHER_DB);
        assertThat(delegate.getFunctionsCalls()).isEqualTo(5);
        assertThat(delegate.getAllFunctionsCalls()).isEqualTo(4);

        // dropFunction invalidates db1.foo and db1 allFunctions, leaving db1.bar and db2 cached
        metastore.dropFunction("db1", "foo", FUNCTION_FOO_V2.signatureToken());
        assertThat(metastore.getFunctions("db1", "foo")).isEmpty();
        assertThat(metastore.getAllFunctions("db1")).containsExactly(FUNCTION_BAR);
        assertThat(metastore.getFunctions("db1", "bar")).containsExactly(FUNCTION_BAR);
        assertThat(metastore.getFunctions("db2", "baz")).containsExactly(FUNCTION_OTHER_DB);
        assertThat(metastore.getAllFunctions("db2")).containsExactly(FUNCTION_OTHER_DB);
        assertThat(delegate.getFunctionsCalls()).isEqualTo(6);
        assertThat(delegate.getAllFunctionsCalls()).isEqualTo(5);
    }

    @Test
    public void testFunctionDdlInvalidationWhenDelegateThrows()
    {
        CountingFunctionMetastore delegate = new CountingFunctionMetastore();
        delegate.putFunction("db1", "foo", FUNCTION_FOO);
        delegate.putFunction("db1", "bar", FUNCTION_BAR);

        CachingHiveMetastore metastore = createCachingMetastore(delegate, CACHE_TTL, true, ImmutableSet.copyOf(ObjectType.values()));

        // Warm caches
        assertThat(metastore.getFunctions("db1", "foo")).containsExactly(FUNCTION_FOO);
        assertThat(metastore.getFunctions("db1", "bar")).containsExactly(FUNCTION_BAR);
        assertThat(metastore.getAllFunctions("db1")).containsExactlyInAnyOrder(FUNCTION_FOO, FUNCTION_BAR);
        assertThat(delegate.getFunctionsCalls()).isEqualTo(2);
        assertThat(delegate.getAllFunctionsCalls()).isEqualTo(1);

        delegate.setFailDdl(true);

        // createFunction failure still invalidates target function and allFunctions
        assertThatThrownBy(() -> metastore.createFunction("db1", "foo", FUNCTION_FOO_V2))
                .isInstanceOf(TrinoException.class)
                .hasMessage("createFunction failed");
        assertThat(metastore.getFunctions("db1", "foo")).containsExactly(FUNCTION_FOO);
        assertThat(metastore.getAllFunctions("db1")).containsExactlyInAnyOrder(FUNCTION_FOO, FUNCTION_BAR);
        assertThat(metastore.getFunctions("db1", "bar")).containsExactly(FUNCTION_BAR);
        assertThat(delegate.getFunctionsCalls()).isEqualTo(3);
        assertThat(delegate.getAllFunctionsCalls()).isEqualTo(2);

        // replaceFunction failure still invalidates target function and allFunctions
        assertThatThrownBy(() -> metastore.replaceFunction("db1", "foo", FUNCTION_FOO_V2))
                .isInstanceOf(TrinoException.class)
                .hasMessage("replaceFunction failed");
        assertThat(metastore.getFunctions("db1", "foo")).containsExactly(FUNCTION_FOO);
        assertThat(metastore.getAllFunctions("db1")).containsExactlyInAnyOrder(FUNCTION_FOO, FUNCTION_BAR);
        assertThat(metastore.getFunctions("db1", "bar")).containsExactly(FUNCTION_BAR);
        assertThat(delegate.getFunctionsCalls()).isEqualTo(4);
        assertThat(delegate.getAllFunctionsCalls()).isEqualTo(3);

        // dropFunction failure still invalidates target function and allFunctions
        assertThatThrownBy(() -> metastore.dropFunction("db1", "foo", FUNCTION_FOO.signatureToken()))
                .isInstanceOf(TrinoException.class)
                .hasMessage("dropFunction failed");
        assertThat(metastore.getFunctions("db1", "foo")).containsExactly(FUNCTION_FOO);
        assertThat(metastore.getAllFunctions("db1")).containsExactlyInAnyOrder(FUNCTION_FOO, FUNCTION_BAR);
        assertThat(metastore.getFunctions("db1", "bar")).containsExactly(FUNCTION_BAR);
        assertThat(delegate.getFunctionsCalls()).isEqualTo(5);
        assertThat(delegate.getAllFunctionsCalls()).isEqualTo(4);
    }

    @Test
    public void testDatabaseDdlInvalidatesFunctionCaches()
    {
        CountingFunctionMetastore delegate = new CountingFunctionMetastore();
        delegate.putFunction("db1", "foo", FUNCTION_FOO);
        delegate.putFunction("db1", "bar", FUNCTION_BAR);
        delegate.putFunction("db2", "baz", FUNCTION_OTHER_DB);

        CachingHiveMetastore metastore = createCachingMetastore(delegate, CACHE_TTL, true, ImmutableSet.copyOf(ObjectType.values()));

        // Warm caches for db1 and db2
        assertThat(metastore.getFunctions("db1", "foo")).containsExactly(FUNCTION_FOO);
        assertThat(metastore.getFunctions("db1", "bar")).containsExactly(FUNCTION_BAR);
        assertThat(metastore.getAllFunctions("db1")).containsExactlyInAnyOrder(FUNCTION_FOO, FUNCTION_BAR);
        assertThat(metastore.getFunctions("db2", "baz")).containsExactly(FUNCTION_OTHER_DB);
        assertThat(metastore.getAllFunctions("db2")).containsExactly(FUNCTION_OTHER_DB);
        assertThat(delegate.getFunctionsCalls()).isEqualTo(3);
        assertThat(delegate.getAllFunctionsCalls()).isEqualTo(2);

        // dropDatabase invalidates all function entries in db1, leaving db2 cached
        metastore.dropDatabase("db1", false);
        assertThat(metastore.getFunctions("db1", "foo")).containsExactly(FUNCTION_FOO);
        assertThat(metastore.getFunctions("db1", "bar")).containsExactly(FUNCTION_BAR);
        assertThat(metastore.getAllFunctions("db1")).containsExactlyInAnyOrder(FUNCTION_FOO, FUNCTION_BAR);
        assertThat(metastore.getFunctions("db2", "baz")).containsExactly(FUNCTION_OTHER_DB);
        assertThat(metastore.getAllFunctions("db2")).containsExactly(FUNCTION_OTHER_DB);
        assertThat(delegate.getFunctionsCalls()).isEqualTo(5);
        assertThat(delegate.getAllFunctionsCalls()).isEqualTo(3);

        // createDatabase invalidates all function entries in db1, leaving db2 cached
        metastore.createDatabase(Database.builder()
                .setDatabaseName("db1")
                .setOwnerName(Optional.empty())
                .setOwnerType(Optional.empty())
                .build());
        assertThat(metastore.getFunctions("db1", "foo")).containsExactly(FUNCTION_FOO);
        assertThat(metastore.getAllFunctions("db1")).containsExactlyInAnyOrder(FUNCTION_FOO, FUNCTION_BAR);
        assertThat(metastore.getFunctions("db2", "baz")).containsExactly(FUNCTION_OTHER_DB);
        assertThat(metastore.getAllFunctions("db2")).containsExactly(FUNCTION_OTHER_DB);
        assertThat(delegate.getFunctionsCalls()).isEqualTo(6);
        assertThat(delegate.getAllFunctionsCalls()).isEqualTo(4);

        // renameDatabase invalidates both source and target databases, leaving db2 cached
        assertThat(metastore.getFunctions("db3", "foo")).isEmpty();
        assertThat(metastore.getAllFunctions("db3")).isEmpty();
        assertThat(delegate.getFunctionsCalls()).isEqualTo(7);
        assertThat(delegate.getAllFunctionsCalls()).isEqualTo(5);

        metastore.renameDatabase("db1", "db3");
        assertThat(metastore.getFunctions("db1", "foo")).containsExactly(FUNCTION_FOO);
        assertThat(metastore.getAllFunctions("db1")).containsExactlyInAnyOrder(FUNCTION_FOO, FUNCTION_BAR);
        assertThat(metastore.getFunctions("db3", "foo")).isEmpty();
        assertThat(metastore.getAllFunctions("db3")).isEmpty();
        assertThat(metastore.getFunctions("db2", "baz")).containsExactly(FUNCTION_OTHER_DB);
        assertThat(metastore.getAllFunctions("db2")).containsExactly(FUNCTION_OTHER_DB);
        assertThat(delegate.getFunctionsCalls()).isEqualTo(9);
        assertThat(delegate.getAllFunctionsCalls()).isEqualTo(7);

        // setDatabaseOwner also goes through invalidateDatabase
        metastore.setDatabaseOwner("db1", new HivePrincipal(USER, "alice"));
        assertThat(metastore.getFunctions("db1", "foo")).containsExactly(FUNCTION_FOO);
        assertThat(metastore.getAllFunctions("db1")).containsExactlyInAnyOrder(FUNCTION_FOO, FUNCTION_BAR);
        assertThat(metastore.getFunctions("db2", "baz")).containsExactly(FUNCTION_OTHER_DB);
        assertThat(metastore.getAllFunctions("db2")).containsExactly(FUNCTION_OTHER_DB);
        assertThat(delegate.getFunctionsCalls()).isEqualTo(10);
        assertThat(delegate.getAllFunctionsCalls()).isEqualTo(8);
    }

    @Test
    public void testFlushCacheClearsFunctionCaches()
    {
        CountingFunctionMetastore delegate = new CountingFunctionMetastore();
        delegate.putFunction("db1", "foo", FUNCTION_FOO);
        delegate.putFunction("db2", "baz", FUNCTION_OTHER_DB);

        CachingHiveMetastore metastore = createCachingMetastore(delegate, CACHE_TTL, true, ImmutableSet.copyOf(ObjectType.values()));

        assertThat(metastore.getFunctions("db1", "foo")).containsExactly(FUNCTION_FOO);
        assertThat(metastore.getAllFunctions("db1")).containsExactly(FUNCTION_FOO);
        assertThat(metastore.getFunctions("db2", "baz")).containsExactly(FUNCTION_OTHER_DB);
        assertThat(metastore.getAllFunctions("db2")).containsExactly(FUNCTION_OTHER_DB);
        assertThat(delegate.getFunctionsCalls()).isEqualTo(2);
        assertThat(delegate.getAllFunctionsCalls()).isEqualTo(2);

        metastore.flushCache();

        assertThat(metastore.getFunctions("db1", "foo")).containsExactly(FUNCTION_FOO);
        assertThat(metastore.getAllFunctions("db1")).containsExactly(FUNCTION_FOO);
        assertThat(metastore.getFunctions("db2", "baz")).containsExactly(FUNCTION_OTHER_DB);
        assertThat(metastore.getAllFunctions("db2")).containsExactly(FUNCTION_OTHER_DB);
        assertThat(delegate.getFunctionsCalls()).isEqualTo(4);
        assertThat(delegate.getAllFunctionsCalls()).isEqualTo(4);
    }

    @Test
    public void testCacheMissingDisabled()
    {
        CountingFunctionMetastore delegate = new CountingFunctionMetastore();
        delegate.putFunction("db1", "foo", FUNCTION_FOO);

        // cacheMissing does not include OTHER
        CachingHiveMetastore metastore = createCachingMetastore(delegate, CACHE_TTL, true, ImmutableSet.of(PARTITION, STATS));

        // Non-empty result stays cached
        for (int i = 0; i < 5; i++) {
            assertThat(metastore.getFunctions("db1", "foo")).containsExactly(FUNCTION_FOO);
        }
        assertThat(delegate.getFunctionsCalls()).isEqualTo(1);

        // Empty result is not retained when OTHER is absent from cacheMissing
        for (int i = 0; i < 5; i++) {
            assertThat(metastore.getFunctions("db1", "missing")).isEmpty();
        }
        assertThat(delegate.getFunctionsCalls()).isEqualTo(6);

        // Once created, the function is returned immediately and cached
        delegate.putFunction("db1", "missing", FUNCTION_BAR);
        assertThat(metastore.getFunctions("db1", "missing")).containsExactly(FUNCTION_BAR);
        assertThat(metastore.getFunctions("db1", "missing")).containsExactly(FUNCTION_BAR);
        assertThat(delegate.getFunctionsCalls()).isEqualTo(7);
    }

    @Test
    public void testPartitionCacheDisabledStillCachesFunctions()
    {
        CountingFunctionMetastore delegate = new CountingFunctionMetastore();
        delegate.putFunction("db1", "foo", FUNCTION_FOO);

        CachingHiveMetastore metastore = createCachingMetastore(delegate, CACHE_TTL, false, ImmutableSet.of(OTHER));

        for (int i = 0; i < 5; i++) {
            assertThat(metastore.getFunctions("db1", "foo")).containsExactly(FUNCTION_FOO);
            assertThat(metastore.getFunctions("db1", "missing")).isEmpty();
            assertThat(metastore.getAllFunctions("db1")).containsExactly(FUNCTION_FOO);
        }
        assertThat(delegate.getFunctionsCalls()).isEqualTo(2);
        assertThat(delegate.getAllFunctionsCalls()).isEqualTo(1);
    }

    @Test
    public void testStatsOnlyModeDoesNotCacheFunctions()
    {
        CountingFunctionMetastore delegate = new CountingFunctionMetastore();
        delegate.putFunction("db1", "foo", FUNCTION_FOO);

        CachingHiveMetastore statsOnlyCacheMetastore = createCachingMetastore(delegate, Duration.ZERO, true, ImmutableSet.copyOf(ObjectType.values()));

        for (int i = 0; i < 5; i++) {
            assertThat(statsOnlyCacheMetastore.getFunctions("db1", "foo")).containsExactly(FUNCTION_FOO);
            assertThat(statsOnlyCacheMetastore.getAllFunctions("db1")).containsExactly(FUNCTION_FOO);
        }
        assertThat(delegate.getFunctionsCalls()).isEqualTo(5);
        assertThat(delegate.getAllFunctionsCalls()).isEqualTo(5);
        assertThat(statsOnlyCacheMetastore.getFunctionsStats().getRequestCount()).isEqualTo(0);
        assertThat(statsOnlyCacheMetastore.getFunctionsStats().getHitRate()).isEqualTo(1.0);
        assertThat(statsOnlyCacheMetastore.getAllFunctionsStats().getRequestCount()).isEqualTo(0);
        assertThat(statsOnlyCacheMetastore.getAllFunctionsStats().getHitRate()).isEqualTo(1.0);
    }

    @Test
    public void testPerTransactionCacheCachesFunctions()
    {
        CountingFunctionMetastore delegate = new CountingFunctionMetastore();
        delegate.putFunction("db1", "foo", FUNCTION_FOO);

        CachingHiveMetastore metastore = createPerTransactionCache(delegate, 1000);

        for (int i = 0; i < 5; i++) {
            assertThat(metastore.getFunctions("db1", "foo")).containsExactly(FUNCTION_FOO);
            assertThat(metastore.getFunctions("db1", "missing")).isEmpty();
            assertThat(metastore.getAllFunctions("db1")).containsExactly(FUNCTION_FOO);
        }
        assertThat(delegate.getFunctionsCalls()).isEqualTo(2);
        assertThat(delegate.getAllFunctionsCalls()).isEqualTo(1);
    }

    @Test
    public void testFunctionExistsRemainsUncached()
    {
        CountingFunctionMetastore delegate = new CountingFunctionMetastore();
        delegate.putFunction("db1", "foo", FUNCTION_FOO);

        CachingHiveMetastore metastore = createCachingMetastore(delegate, CACHE_TTL, true, ImmutableSet.copyOf(ObjectType.values()));

        for (int i = 0; i < 5; i++) {
            assertThat(metastore.functionExists("db1", "foo", FUNCTION_FOO.signatureToken())).isTrue();
            assertThat(metastore.functionExists("db1", "foo", "unknown")).isFalse();
        }
        assertThat(delegate.functionExistsCalls()).isEqualTo(10);
    }

    @Test
    public void testExceptionsNotCached()
    {
        CountingFunctionMetastore delegate = new CountingFunctionMetastore();
        delegate.putFunction("db1", "foo", FUNCTION_FOO);
        delegate.setFailReads(true);

        CachingHiveMetastore metastore = createCachingMetastore(delegate, CACHE_TTL, true, ImmutableSet.copyOf(ObjectType.values()));

        assertThatThrownBy(() -> metastore.getFunctions("db1", "foo"))
                .isInstanceOf(TrinoException.class)
                .hasMessage("getFunctions failed");
        assertThatThrownBy(() -> metastore.getAllFunctions("db1"))
                .isInstanceOf(TrinoException.class)
                .hasMessage("getAllFunctions failed");
        assertThat(delegate.getFunctionsCalls()).isEqualTo(1);
        assertThat(delegate.getAllFunctionsCalls()).isEqualTo(1);

        delegate.setFailReads(false);
        assertThat(metastore.getFunctions("db1", "foo")).containsExactly(FUNCTION_FOO);
        assertThat(metastore.getAllFunctions("db1")).containsExactly(FUNCTION_FOO);
        assertThat(delegate.getFunctionsCalls()).isEqualTo(2);
        assertThat(delegate.getAllFunctionsCalls()).isEqualTo(2);
    }

    @Test
    public void testImpersonationAggregateFunctionStats()
    {
        CountingFunctionMetastore delegate = new CountingFunctionMetastore();
        delegate.putFunction("db1", "foo", FUNCTION_FOO);

        ImpersonationCachingHiveMetastoreFactory factory = new ImpersonationCachingHiveMetastoreFactory(
                _ -> createCachingMetastore(delegate, CACHE_TTL, true, ImmutableSet.copyOf(ObjectType.values())),
                CACHE_TTL,
                100);

        HiveMetastore aliceMetastore = factory.createMetastore(Optional.of(ConnectorIdentity.ofUser("alice")));
        HiveMetastore bobMetastore = factory.createMetastore(Optional.of(ConnectorIdentity.ofUser("bob")));

        for (int i = 0; i < 3; i++) {
            assertThat(aliceMetastore.getFunctions("db1", "foo")).containsExactly(FUNCTION_FOO);
            assertThat(aliceMetastore.getAllFunctions("db1")).containsExactly(FUNCTION_FOO);
        }
        for (int i = 0; i < 2; i++) {
            assertThat(bobMetastore.getFunctions("db1", "foo")).containsExactly(FUNCTION_FOO);
            assertThat(bobMetastore.getAllFunctions("db1")).containsExactly(FUNCTION_FOO);
        }

        assertThat(factory.getFunctionsStats().getRequestCount()).isEqualTo(5);
        assertThat(factory.getFunctionsStats().getHitRate()).isEqualTo(3.0 / 5.0);
        assertThat(factory.getFunctionsStats().size()).isEqualTo(2);

        assertThat(factory.getAllFunctionsStats().getRequestCount()).isEqualTo(5);
        assertThat(factory.getAllFunctionsStats().getHitRate()).isEqualTo(3.0 / 5.0);
        assertThat(factory.getAllFunctionsStats().size()).isEqualTo(2);

        factory.flushCache();
        assertThat(factory.getFunctionsStats().size()).isEqualTo(0);
        assertThat(factory.getAllFunctionsStats().size()).isEqualTo(0);
    }

    private static CachingHiveMetastore createCachingMetastore(
            HiveMetastore delegate,
            Duration metadataCacheTtl,
            boolean partitionCacheEnabled,
            Set<ObjectType> cacheMissing)
    {
        return CachingHiveMetastore.createCachingHiveMetastore(
                delegate,
                metadataCacheTtl,
                CACHE_TTL,
                Optional.of(REFRESH_INTERVAL),
                directExecutor(),
                1000,
                StatsRecording.ENABLED,
                partitionCacheEnabled,
                cacheMissing);
    }

    private static LanguageFunction languageFunction(String signatureToken, String sql)
    {
        return new LanguageFunction(signatureToken, sql, ImmutableList.of(), Optional.of("owner"));
    }

    private static final class CountingFunctionMetastore
            implements HiveMetastore
    {
        private final Map<String, Map<String, List<LanguageFunction>>> functionsByDatabase = new HashMap<>();
        private final AtomicInteger getAllFunctionsCalls = new AtomicInteger();
        private final AtomicInteger getFunctionsCalls = new AtomicInteger();
        private final AtomicInteger functionExistsCalls = new AtomicInteger();
        private boolean failDdl;
        private boolean failReads;

        public void putFunction(String databaseName, String functionName, LanguageFunction function)
        {
            functionsByDatabase
                    .computeIfAbsent(databaseName, _ -> new HashMap<>())
                    .computeIfAbsent(functionName, _ -> new ArrayList<>())
                    .add(function);
        }

        public void setFailDdl(boolean failDdl)
        {
            this.failDdl = failDdl;
        }

        public void setFailReads(boolean failReads)
        {
            this.failReads = failReads;
        }

        public int getAllFunctionsCalls()
        {
            return getAllFunctionsCalls.get();
        }

        public int getFunctionsCalls()
        {
            return getFunctionsCalls.get();
        }

        public int functionExistsCalls()
        {
            return functionExistsCalls.get();
        }

        @Override
        public boolean functionExists(String databaseName, String functionName, String signatureToken)
        {
            functionExistsCalls.incrementAndGet();
            return functionsByDatabase.getOrDefault(databaseName, Map.of())
                    .getOrDefault(functionName, List.of())
                    .stream()
                    .anyMatch(function -> function.signatureToken().equals(signatureToken));
        }

        @Override
        public Collection<LanguageFunction> getAllFunctions(String databaseName)
        {
            getAllFunctionsCalls.incrementAndGet();
            if (failReads) {
                throw new TrinoException(GENERIC_INTERNAL_ERROR, "getAllFunctions failed");
            }
            return functionsByDatabase.getOrDefault(databaseName, Map.of()).values().stream()
                    .flatMap(Collection::stream)
                    .toList();
        }

        @Override
        public Collection<LanguageFunction> getFunctions(String databaseName, String functionName)
        {
            getFunctionsCalls.incrementAndGet();
            if (failReads) {
                throw new TrinoException(GENERIC_INTERNAL_ERROR, "getFunctions failed");
            }
            return List.copyOf(functionsByDatabase.getOrDefault(databaseName, Map.of()).getOrDefault(functionName, List.of()));
        }

        @Override
        public void createFunction(String databaseName, String functionName, LanguageFunction function)
        {
            if (failDdl) {
                throw new TrinoException(GENERIC_INTERNAL_ERROR, "createFunction failed");
            }
            putFunction(databaseName, functionName, function);
        }

        @Override
        public void replaceFunction(String databaseName, String functionName, LanguageFunction function)
        {
            if (failDdl) {
                throw new TrinoException(GENERIC_INTERNAL_ERROR, "replaceFunction failed");
            }
            functionsByDatabase
                    .computeIfAbsent(databaseName, _ -> new HashMap<>())
                    .put(functionName, new ArrayList<>(List.of(function)));
        }

        @Override
        public void dropFunction(String databaseName, String functionName, String signatureToken)
        {
            if (failDdl) {
                throw new TrinoException(GENERIC_INTERNAL_ERROR, "dropFunction failed");
            }
            Map<String, List<LanguageFunction>> dbFunctions = functionsByDatabase.get(databaseName);
            if (dbFunctions != null) {
                List<LanguageFunction> overloads = dbFunctions.get(functionName);
                if (overloads != null) {
                    overloads.removeIf(function -> function.signatureToken().equals(signatureToken));
                }
            }
        }

        @Override
        public void createDatabase(Database database) {}

        @Override
        public void dropDatabase(String databaseName, boolean deleteData) {}

        @Override
        public void renameDatabase(String databaseName, String newDatabaseName) {}

        @Override
        public void setDatabaseOwner(String databaseName, HivePrincipal principal) {}

        @Override
        public Optional<Database> getDatabase(String databaseName)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public List<String> getAllDatabases()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<Table> getTable(String databaseName, String tableName)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Map<String, HiveColumnStatistics> getTableColumnStatistics(String databaseName, String tableName, Set<String> columnNames)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Map<String, Map<String, HiveColumnStatistics>> getPartitionColumnStatistics(String databaseName, String tableName, Set<String> partitionNames, Set<String> columnNames)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void updateTableStatistics(String databaseName, String tableName, OptionalLong acidWriteId, StatisticsUpdateMode mode, PartitionStatistics statisticsUpdate)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void updatePartitionStatistics(Table table, StatisticsUpdateMode mode, Map<String, PartitionStatistics> partitionUpdates)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public List<TableInfo> getTables(String databaseName)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public List<String> getTableNamesWithParameters(String databaseName, String parameterKey, Set<String> parameterValues)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void createTable(Table table, PrincipalPrivileges principalPrivileges)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void dropTable(String databaseName, String tableName, boolean deleteData)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void replaceTable(String databaseName, String tableName, Table newTable, PrincipalPrivileges principalPrivileges, Map<String, String> environmentContext)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void renameTable(String databaseName, String tableName, String newDatabaseName, String newTableName)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void commentTable(String databaseName, String tableName, Optional<String> comment)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void setTableOwner(String databaseName, String tableName, HivePrincipal principal)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void commentColumn(String databaseName, String tableName, String columnName, Optional<String> comment)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void addColumn(String databaseName, String tableName, String columnName, HiveType columnType, String columnComment)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void renameColumn(String databaseName, String tableName, String oldColumnName, String newColumnName)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void dropColumn(String databaseName, String tableName, String columnName)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<Partition> getPartition(Table table, List<String> partitionValues)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<List<String>> getPartitionNamesByFilter(String databaseName, String tableName, List<String> columnNames, TupleDomain<String> partitionKeysFilter)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Map<String, Optional<Partition>> getPartitionsByNames(Table table, List<String> partitionNames)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void addPartitions(String databaseName, String tableName, List<PartitionWithStatistics> partitions)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void dropPartition(String databaseName, String tableName, List<String> parts, boolean deleteData)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void alterPartition(String databaseName, String tableName, PartitionWithStatistics partition)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void createRole(String role, String grantor)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void dropRole(String role)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Set<String> listRoles()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void grantRoles(Set<String> roles, Set<HivePrincipal> grantees, boolean adminOption, HivePrincipal grantor)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void revokeRoles(Set<String> roles, Set<HivePrincipal> grantees, boolean adminOption, HivePrincipal grantor)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Set<RoleGrant> listRoleGrants(HivePrincipal principal)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void grantTablePrivileges(String databaseName, String tableName, String tableOwner, HivePrincipal grantee, HivePrincipal grantor, Set<HivePrivilege> privileges, boolean grantOption)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void revokeTablePrivileges(String databaseName, String tableName, String tableOwner, HivePrincipal grantee, HivePrincipal grantor, Set<HivePrivilege> privileges, boolean grantOption)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Set<HivePrivilegeInfo> listTablePrivileges(String databaseName, String tableName, Optional<String> tableOwner, Optional<HivePrincipal> principal)
        {
            throw new UnsupportedOperationException();
        }
    }
}
