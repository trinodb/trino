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
package io.trino.plugin.hive;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.filesystem.hdfs.HdfsFileSystemFactory;
import io.trino.metastore.Column;
import io.trino.metastore.Database;
import io.trino.metastore.HiveMetastore;
import io.trino.metastore.HiveMetastoreFactory;
import io.trino.metastore.PrincipalPrivileges;
import io.trino.metastore.Table;
import io.trino.plugin.hive.containers.Hive3FlociDataLake;
import io.trino.plugin.hive.containers.HiveHadoop;
import io.trino.plugin.hive.metastore.thrift.BridgingHiveMetastore;
import io.trino.plugin.hive.metastore.thrift.TestingTokenAwareMetastoreClientFactory;
import io.trino.plugin.hive.metastore.thrift.ThriftHiveMetastoreFactory;
import io.trino.plugin.hive.metastore.thrift.ThriftMetastoreConfig;
import io.trino.plugin.hive.metastore.thrift.UgiBasedMetastoreClientFactory;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.spi.security.Identity;
import io.trino.spi.security.PrincipalType;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.Optional;
import java.util.concurrent.ExecutorService;

import static io.airlift.testing.Closeables.closeAllSuppress;
import static io.trino.hdfs.HdfsTestUtils.HDFS_ENVIRONMENT;
import static io.trino.hdfs.HdfsTestUtils.HDFS_FILE_SYSTEM_STATS;
import static io.trino.metastore.HiveType.HIVE_INT;
import static io.trino.metastore.StorageFormat.VIEW_STORAGE_FORMAT;
import static io.trino.plugin.base.security.UserNameProvider.SIMPLE_USER_NAME_PROVIDER;
import static io.trino.plugin.hive.TableType.VIRTUAL_VIEW;
import static io.trino.plugin.hive.containers.HiveHadoop.HIVE3_IMAGE;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.containers.Floci.FLOCI_ACCESS_KEY;
import static io.trino.testing.containers.Floci.FLOCI_REGION;
import static io.trino.testing.containers.Floci.FLOCI_SECRET_KEY;
import static io.trino.testing.containers.TestContainers.getPathFromClassPathResource;
import static java.util.concurrent.Executors.newFixedThreadPool;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

/**
 * Runs a DEFINER Hive view through Coral against a Hive metastore with storage-based authorization.
 * The view reads a schema whose directory only the view owner can read.
 */
@TestInstance(PER_CLASS)
@Execution(SAME_THREAD)
final class TestHiveViewsCoralImpersonation
        extends AbstractTestQueryFramework
{
    private static final String OWNER = "view_owner";
    private static final String INVOKER = "view_invoker";
    private static final String DATA_SCHEMA = "data_schema";
    private static final String RESTRICTED_SCHEMA = "restricted_schema";
    private static final String VIEWS_SCHEMA = "views_schema";
    private static final String HIVE_VIEW = "hive_view";
    private static final String INVOKER_SCHEMA = "invoker_schema";
    private static final String ROLE_OWNED_VIEW = "role_owned_view";
    private static final String VIEW_ROLE = "view_role";
    private static final String GROUP_OWNED_VIEW = "group_owned_view";
    private static final String VIEW_GROUP = "view_group";

    private final String bucketName = "test-coral-impersonation-" + randomNameSuffix();

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        Hive3FlociDataLake dataLake = closeAfterClass(new Hive3FlociDataLake(
                bucketName,
                ImmutableMap.of(
                        "/opt/hadoop/etc/hadoop/core-site.xml", getPathFromClassPathResource("hive_floci_datalake/hive-core-site.xml"),
                        "/opt/hadoop/etc/hadoop/hdfs-site.xml", getPathFromClassPathResource("hive_views_coral_impersonation/hdfs-site.xml"),
                        "/opt/hive/conf/hive-site.xml", getPathFromClassPathResource("hive_views_coral_impersonation/hive-site.xml")),
                HIVE3_IMAGE));
        dataLake.start();

        ThriftMetastoreConfig thriftConfig = new ThriftMetastoreConfig().setImpersonationEnabled(true);
        ExecutorService executor = newFixedThreadPool(thriftConfig.getWriteStatisticsThreads());
        closeAfterClass(executor::shutdownNow);

        ThriftHiveMetastoreFactory thriftFactory = new ThriftHiveMetastoreFactory(
                new UgiBasedMetastoreClientFactory(
                        new TestingTokenAwareMetastoreClientFactory(Optional.empty(), dataLake.getHiveMetastoreEndpoint(), TestingTokenAwareMetastoreClientFactory.TIMEOUT),
                        SIMPLE_USER_NAME_PROVIDER,
                        thriftConfig),
                false,
                thriftConfig,
                new HdfsFileSystemFactory(HDFS_ENVIRONMENT, HDFS_FILE_SYSTEM_STATS),
                executor);

        HiveMetastoreFactory metastoreFactory = new HiveMetastoreFactory()
        {
            @Override
            public boolean isImpersonationEnabled()
            {
                return thriftFactory.isImpersonationEnabled();
            }

            @Override
            public HiveMetastore createMetastore(Optional<ConnectorIdentity> identity)
            {
                return new BridgingHiveMetastore(thriftFactory.createMetastore(identity));
            }
        };

        QueryRunner queryRunner = HiveQueryRunner.builder(testSessionBuilder().build())
                .setCreateTpchSchemas(false)
                .setSkipTimezoneSetup(true)
                .setHiveProperties(ImmutableMap.<String, String>builder()
                        .put("hive.metastore", "thrift")
                        .put("hive.metastore.uri", dataLake.getHiveMetastoreEndpoint().toString())
                        .put("hive.metastore.thrift.impersonation.enabled", "true")
                        .put("hive.security", "allow-all")
                        .put("hive.hive-views.enabled", "true")
                        .put("hive.hive-views.legacy-translation", "false")
                        .put("hive.hive-views.run-as-invoker", "false")
                        .put("fs.s3.enabled", "true")
                        .put("s3.region", FLOCI_REGION)
                        .put("s3.endpoint", dataLake.floci().endpoint().toString())
                        .put("s3.aws-access-key", FLOCI_ACCESS_KEY)
                        .put("s3.aws-secret-key", FLOCI_SECRET_KEY)
                        .put("s3.path-style-access", "true")
                        .buildOrThrow())
                .build();

        try {
            createRestrictedHiveView(queryRunner, dataLake.getHiveHadoop(), metastoreFactory.createMetastore(Optional.of(ConnectorIdentity.ofUser(OWNER))));
            createNonUserOwnedHiveViews(dataLake.getHiveHadoop(), metastoreFactory.createMetastore(Optional.of(ConnectorIdentity.ofUser(OWNER))), metastoreFactory.createMetastore(Optional.of(ConnectorIdentity.ofUser(INVOKER))));
            return queryRunner;
        }
        catch (Throwable e) {
            closeAllSuppress(e, queryRunner);
            throw e;
        }
    }

    @Test
    void testInvokerCannotReadRestrictedSchema()
    {
        assertThat(query(sessionFor(INVOKER), "SHOW TABLES FROM hive." + RESTRICTED_SCHEMA))
                .failure().hasMessageContaining("Permission denied: user=" + INVOKER);
    }

    @Test
    void testQueryViewAsInvoker()
    {
        assertThat(query(sessionFor(INVOKER), "SELECT * FROM hive.%s.%s".formatted(VIEWS_SCHEMA, HIVE_VIEW)))
                .matches("VALUES 42");
    }

    @Test
    void testQueryViewAsOwner()
    {
        assertThat(query(sessionFor(OWNER), "SELECT * FROM hive.%s.%s".formatted(VIEWS_SCHEMA, HIVE_VIEW)))
                .matches("VALUES 42");
    }

    @Test
    void testCoralTranslationOfRoleOwnedView()
    {
        assertThat(query(sessionFor(INVOKER), "SELECT * FROM hive.%s.%s".formatted(VIEWS_SCHEMA, ROLE_OWNED_VIEW)))
                .matches("VALUES 42");
    }

    @Test
    void testCoralTranslationOfGroupOwnedView()
    {
        assertThat(query(sessionFor(INVOKER), "SELECT * FROM hive.%s.%s".formatted(VIEWS_SCHEMA, GROUP_OWNED_VIEW)))
                .matches("VALUES 42");
    }

    private void createRestrictedHiveView(QueryRunner queryRunner, HiveHadoop hiveHadoop, HiveMetastore ownerMetastore)
    {
        Session owner = Session.builder(queryRunner.getDefaultSession())
                .setIdentity(Identity.ofUser(OWNER))
                .build();
        queryRunner.execute(owner, "CREATE SCHEMA hive.%s WITH (location = 's3a://%s/%s')".formatted(DATA_SCHEMA, bucketName, DATA_SCHEMA));
        queryRunner.execute(owner, "CREATE TABLE hive.%s.base_table AS SELECT 42 AS a".formatted(DATA_SCHEMA));

        // Storage-based authorization checks the schema directory, so only the owner can read the restricted schema
        hiveHadoop.executeInContainerFailOnError("hdfs", "dfs", "-chmod", "1777", "/tmp");
        hiveHadoop.executeInContainerFailOnError("hdfs", "dfs", "-mkdir", "-p", schemaDirectory(RESTRICTED_SCHEMA), schemaDirectory(VIEWS_SCHEMA));
        hiveHadoop.executeInContainerFailOnError("hdfs", "dfs", "-chown", OWNER, schemaDirectory(RESTRICTED_SCHEMA), schemaDirectory(VIEWS_SCHEMA));
        hiveHadoop.executeInContainerFailOnError("hdfs", "dfs", "-chmod", "700", schemaDirectory(RESTRICTED_SCHEMA));
        hiveHadoop.executeInContainerFailOnError("hdfs", "dfs", "-chmod", "755", schemaDirectory(VIEWS_SCHEMA));
        ownerMetastore.createDatabase(ownedDatabase(RESTRICTED_SCHEMA));
        ownerMetastore.createDatabase(ownedDatabase(VIEWS_SCHEMA));

        Table baseTable = ownerMetastore.getTable(DATA_SCHEMA, "base_table").orElseThrow();
        ownerMetastore.createTable(Table.builder(baseTable).setDatabaseName(RESTRICTED_SCHEMA).build(), PrincipalPrivileges.NO_PRIVILEGES);

        ownerMetastore.createTable(hiveView(HIVE_VIEW, RESTRICTED_SCHEMA), PrincipalPrivileges.NO_PRIVILEGES);
    }

    private static void createNonUserOwnedHiveViews(HiveHadoop hiveHadoop, HiveMetastore ownerMetastore, HiveMetastore invokerMetastore)
    {
        // Only the invoker can read this schema, and the views reading it are owned by a role and a group
        hiveHadoop.executeInContainerFailOnError("hdfs", "dfs", "-mkdir", "-p", schemaDirectory(INVOKER_SCHEMA));
        hiveHadoop.executeInContainerFailOnError("hdfs", "dfs", "-chown", INVOKER, schemaDirectory(INVOKER_SCHEMA));
        hiveHadoop.executeInContainerFailOnError("hdfs", "dfs", "-chmod", "700", schemaDirectory(INVOKER_SCHEMA));
        invokerMetastore.createDatabase(ownedDatabase(INVOKER_SCHEMA, INVOKER));

        Table baseTable = ownerMetastore.getTable(DATA_SCHEMA, "base_table").orElseThrow();
        invokerMetastore.createTable(Table.builder(baseTable).setDatabaseName(INVOKER_SCHEMA).setOwner(Optional.of(INVOKER)).build(), PrincipalPrivileges.NO_PRIVILEGES);

        ownerMetastore.createTable(hiveView(ROLE_OWNED_VIEW, INVOKER_SCHEMA), PrincipalPrivileges.NO_PRIVILEGES);
        ownerMetastore.createTable(hiveView(GROUP_OWNED_VIEW, INVOKER_SCHEMA), PrincipalPrivileges.NO_PRIVILEGES);
        // Trino cannot create a table owned by a role or a group, so change the owner in the metastore database
        hiveHadoop.runOnMetastore("UPDATE TBLS SET OWNER = '%s', OWNER_TYPE = 'ROLE' WHERE TBL_NAME = '%s'".formatted(VIEW_ROLE, ROLE_OWNED_VIEW));
        hiveHadoop.runOnMetastore("UPDATE TBLS SET OWNER = '%s', OWNER_TYPE = 'GROUP' WHERE TBL_NAME = '%s'".formatted(VIEW_GROUP, GROUP_OWNED_VIEW));
    }

    private static Table hiveView(String name, String baseSchema)
    {
        Table.Builder view = Table.builder()
                .setDatabaseName(VIEWS_SCHEMA)
                .setTableName(name)
                .setOwner(Optional.of(OWNER))
                .setTableType(VIRTUAL_VIEW.name())
                .setDataColumns(ImmutableList.of(new Column("a", HIVE_INT, Optional.empty(), ImmutableMap.of())))
                .setPartitionColumns(ImmutableList.of())
                .setParameters(ImmutableMap.of())
                .setViewOriginalText(Optional.of("SELECT a FROM %s.base_table".formatted(baseSchema)))
                .setViewExpandedText(Optional.of("SELECT `base_table`.`a` FROM `%s`.`base_table`".formatted(baseSchema)));
        view.getStorageBuilder()
                .setStorageFormat(VIEW_STORAGE_FORMAT)
                .setLocation("");
        return view.build();
    }

    private static Database ownedDatabase(String name)
    {
        return ownedDatabase(name, OWNER);
    }

    private static Database ownedDatabase(String name, String owner)
    {
        return Database.builder()
                .setDatabaseName(name)
                .setLocation(Optional.of("hdfs://" + HiveHadoop.HOST_NAME + ":9000" + schemaDirectory(name)))
                .setOwnerName(Optional.of(owner))
                .setOwnerType(Optional.of(PrincipalType.USER))
                .build();
    }

    private static String schemaDirectory(String schema)
    {
        return "/tmp/" + schema + ".db";
    }

    private Session sessionFor(String user)
    {
        return Session.builder(getSession())
                .setIdentity(Identity.ofUser(user))
                .build();
    }
}
