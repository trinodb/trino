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
package io.trino.plugin.iceberg;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.io.Resources;
import com.google.inject.Module;
import io.airlift.http.server.testing.TestingHttpServer;
import io.airlift.json.JsonMapperProvider;
import io.airlift.log.Level;
import io.airlift.log.Logger;
import io.airlift.log.Logging;
import io.trino.blob.cache.memory.MemoryBlobCachePlugin;
import io.trino.plugin.hive.TestingHivePlugin;
import io.trino.plugin.hive.containers.Hive3FlociDataLake;
import io.trino.plugin.hive.containers.HiveHadoop;
import io.trino.plugin.iceberg.catalog.jdbc.TestingIcebergJdbcServer;
import io.trino.plugin.iceberg.catalog.rest.TestingPolarisCatalog;
import io.trino.plugin.iceberg.containers.NessieContainer;
import io.trino.plugin.iceberg.containers.UnityCatalogContainer;
import io.trino.plugin.tpcds.TpcdsPlugin;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import io.trino.testing.containers.Floci;
import io.trino.testing.containers.IcebergS3RestCatalogBackendContainer;
import io.trino.tpch.TpchTable;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.rest.DelegatingRestSessionCatalog;
import org.testcontainers.containers.Network;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;
import software.amazon.awssdk.services.sts.model.AssumeRoleResponse;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static io.airlift.testing.Closeables.closeAllSuppress;
import static io.trino.plugin.iceberg.catalog.jdbc.TestingIcebergJdbcServer.PASSWORD;
import static io.trino.plugin.iceberg.catalog.jdbc.TestingIcebergJdbcServer.USER;
import static io.trino.plugin.iceberg.catalog.rest.RestCatalogTestUtils.backendCatalog;
import static io.trino.testing.SystemEnvironmentUtils.requireEnv;
import static io.trino.testing.TestingProperties.requiredNonEmptySystemProperty;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.containers.Floci.FLOCI_ACCESS_KEY;
import static io.trino.testing.containers.Floci.FLOCI_PORT;
import static io.trino.testing.containers.Floci.FLOCI_REGION;
import static io.trino.testing.containers.Floci.FLOCI_SECRET_KEY;
import static java.lang.String.format;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.nio.file.Files.createTempDirectory;
import static java.util.Objects.requireNonNull;

public final class IcebergQueryRunner
{
    private IcebergQueryRunner() {}

    public static final String ICEBERG_CATALOG = "iceberg";

    static {
        Logging logging = Logging.initialize();
        logging.setLevel("org.apache.iceberg", Level.OFF);
        logging.setLevel("org.apache.parquet.filter2.compat.FilterCompat", Level.OFF);
        logging.setLevel("net.snowflake.client.internal.core", Level.WARN);
    }

    public static Builder builder()
    {
        return new Builder();
    }

    public static Builder builder(String schema)
    {
        return new Builder(schema);
    }

    public static class Builder
            extends DistributedQueryRunner.Builder<Builder>
    {
        private ImmutableMap.Builder<String, String> icebergProperties = ImmutableMap.builder();
        private Optional<SchemaInitializer> schemaInitializer = Optional.of(SchemaInitializer.builder().build());
        private boolean tpcdsCatalogEnabled;
        private Optional<Module> additionalOverrideModule = Optional.empty();

        protected Builder()
        {
            super(testSessionBuilder()
                    .setCatalog(ICEBERG_CATALOG)
                    .setSchema("tpch")
                    .build());
        }

        protected Builder(String schema)
        {
            super(testSessionBuilder()
                    .setCatalog(ICEBERG_CATALOG)
                    .setSchema(schema)
                    .build());
        }

        public Builder setIcebergProperties(Map<String, String> icebergProperties)
        {
            this.icebergProperties = ImmutableMap.<String, String>builder()
                    .putAll(requireNonNull(icebergProperties, "icebergProperties is null"));
            return self();
        }

        public Builder addIcebergProperty(String key, String value)
        {
            this.icebergProperties.put(key, value);
            return self();
        }

        public Builder addIcebergProperties(Map<String, String> icebergProperties)
        {
            this.icebergProperties.putAll(requireNonNull(icebergProperties, "icebergProperties is null"));
            return self();
        }

        public Builder setInitialTables(TpchTable<?>... initialTables)
        {
            return setInitialTables(ImmutableList.copyOf(initialTables));
        }

        public Builder setInitialTables(Iterable<TpchTable<?>> initialTables)
        {
            setSchemaInitializer(SchemaInitializer.builder().withClonedTpchTables(initialTables).build());
            return self();
        }

        public Builder setSchemaInitializer(SchemaInitializer schemaInitializer)
        {
            this.schemaInitializer = Optional.of(requireNonNull(schemaInitializer, "schemaInitializer is null"));
            amendSession(sessionBuilder -> sessionBuilder.setSchema(schemaInitializer.getSchemaName()));
            return self();
        }

        public Builder disableSchemaInitializer()
        {
            schemaInitializer = Optional.empty();
            return self();
        }

        public Builder setTpcdsCatalogEnabled(boolean tpcdsCatalogEnabled)
        {
            this.tpcdsCatalogEnabled = tpcdsCatalogEnabled;
            return self();
        }

        public Builder setAdditionalOverrideModule(Module additionalOverrideModule)
        {
            this.additionalOverrideModule = Optional.of(requireNonNull(additionalOverrideModule, "additionalOverrideModule is null"));
            return self();
        }

        @Override
        public DistributedQueryRunner build()
                throws Exception
        {
            DistributedQueryRunner queryRunner = super.build();
            try {
                queryRunner.installPlugin(new TpchPlugin());
                queryRunner.createCatalog("tpch", "tpch");

                if (tpcdsCatalogEnabled) {
                    queryRunner.installPlugin(new TpcdsPlugin());
                    queryRunner.createCatalog("tpcds", "tpcds");
                }

                Path dataDir = queryRunner.getCoordinator().getBaseDataDir().resolve("iceberg_data");
                queryRunner.installPlugin(new TestingIcebergPlugin(dataDir, Optional::empty, () -> additionalOverrideModule));
                queryRunner.installPlugin(new MemoryBlobCachePlugin());
                queryRunner.loadBlobCacheManager("memory", Map.of("fs.memory-cache.max-size", "128MB"));
                Map<String, String> catalogProperties = new HashMap<>();
                catalogProperties.put("iceberg.split-manager-threads", "4");
                catalogProperties.put("iceberg.planning-threads", "4");
                catalogProperties.put("iceberg.file-delete-threads", "4");
                catalogProperties.putAll(icebergProperties.buildOrThrow());
                queryRunner.createCatalog(ICEBERG_CATALOG, "iceberg", catalogProperties);
                schemaInitializer.ifPresent(initializer -> initializer.accept(queryRunner));

                return queryRunner;
            }
            catch (Exception e) {
                closeAllSuppress(e, queryRunner);
                throw e;
            }
        }
    }

    private static Builder icebergQueryRunnerMainBuilder()
    {
        return IcebergQueryRunner.builder()
                .addIcebergProperty("fs.hadoop.enabled", "true")
                .addCoordinatorProperty("http-server.http.port", "8080")
                .setTpcdsCatalogEnabled(true);
    }

    public static final class IcebergRestQueryRunnerMain
    {
        private IcebergRestQueryRunnerMain() {}

        static void main()
                throws Exception
        {
            Path warehouseLocation = Files.createTempDirectory(null);
            warehouseLocation.toFile().deleteOnExit();

            Catalog backend = backendCatalog(warehouseLocation);

            @SuppressWarnings("resource")
            DelegatingRestSessionCatalog delegatingCatalog = DelegatingRestSessionCatalog.builder()
                    .delegate(backend)
                    .build();

            TestingHttpServer testServer = delegatingCatalog.testServer();
            testServer.start();

            @SuppressWarnings("resource")
            QueryRunner queryRunner = icebergQueryRunnerMainBuilder()
                    .setBaseDataDir(Optional.of(warehouseLocation))
                    .setIcebergProperties(ImmutableMap.of(
                            "iceberg.catalog.type", "rest",
                            "iceberg.rest-catalog.uri", testServer.getBaseUrl().toString()))
                    .setInitialTables(TpchTable.getTables())
                    .build();

            Logger log = Logger.get(IcebergRestQueryRunnerMain.class);
            log.info("======== SERVER STARTED ========");
            log.info("\n====\n%s\n====", queryRunner.getCoordinator().getBaseUrl());
        }
    }

    public static final class IcebergFlociRestQueryRunnerMain
    {
        private IcebergFlociRestQueryRunnerMain() {}

        static void main()
                throws Exception
        {
            String bucketName = "test-bucket";
            Network network = Network.newNetwork();
            @SuppressWarnings("resource")
            Floci floci = new Floci().withNetwork(network).withNetworkAliases("floci");
            floci.start();
            floci.createBucket(bucketName);
            floci.createRole("iceberg");

            String warehouseLocation = "s3://%s/default/".formatted(bucketName);

            @SuppressWarnings("resource")
            StsClient stsClient = StsClient.builder()
                    .applyMutation(floci::updateClient)
                    .build();

            AssumeRoleResponse assumeRoleResponse = stsClient.assumeRole(AssumeRoleRequest.builder()
                    .roleArn("arn:aws:iam::000000000000:role/iceberg")
                    .roleSessionName("iceberg-rest")
                    .build());
            @SuppressWarnings("resource")
            IcebergS3RestCatalogBackendContainer restCatalogBackendContainer = new IcebergS3RestCatalogBackendContainer(
                    Optional.of(network),
                    warehouseLocation,
                    assumeRoleResponse.credentials().accessKeyId(),
                    assumeRoleResponse.credentials().secretAccessKey(),
                    assumeRoleResponse.credentials().sessionToken(),
                    "http://floci:" + FLOCI_PORT,
                    FLOCI_REGION);
            restCatalogBackendContainer.start();

            @SuppressWarnings("resource")
            QueryRunner queryRunner = IcebergQueryRunner.builder()
                    .addCoordinatorProperty("http-server.http.port", "8080")
                    .setIcebergProperties(
                            ImmutableMap.<String, String>builder()
                                    .put("iceberg.catalog.type", "rest")
                                    .put("iceberg.rest-catalog.uri", "http://" + restCatalogBackendContainer.getRestCatalogEndpoint())
                                    .put("iceberg.writer-sort-buffer-size", "1MB")
                                    .put("fs.s3.enabled", "true")
                                    .put("s3.aws-access-key", FLOCI_ACCESS_KEY)
                                    .put("s3.aws-secret-key", FLOCI_SECRET_KEY)
                                    .put("s3.region", FLOCI_REGION)
                                    .put("s3.endpoint", floci.endpoint().toString())
                                    .put("s3.path-style-access", "true")
                                    .buildOrThrow())
                    .setInitialTables(TpchTable.getTables())
                    .build();

            Logger log = Logger.get(IcebergFlociRestQueryRunnerMain.class);
            log.info("======== SERVER STARTED ========");
            log.info("\n====\n%s\n====", queryRunner.getCoordinator().getBaseUrl());
        }
    }

    public static final class IcebergFlociRestVendingQueryRunnerMain
    {
        private IcebergFlociRestVendingQueryRunnerMain() {}

        static void main()
                throws Exception
        {
            String bucketName = "test-bucket";
            Network network = Network.newNetwork();
            @SuppressWarnings("resource")
            Floci floci = new Floci().withNetwork(network).withNetworkAliases("floci");
            floci.start();
            floci.createBucket(bucketName);
            floci.createRole("iceberg");

            String warehouseLocation = "s3://%s/default/".formatted(bucketName);

            @SuppressWarnings("resource")
            StsClient stsClient = StsClient.builder()
                    .applyMutation(floci::updateClient)
                    .build();

            AssumeRoleResponse assumeRoleResponse = stsClient.assumeRole(AssumeRoleRequest.builder()
                    .roleArn("arn:aws:iam::000000000000:role/iceberg")
                    .roleSessionName("iceberg-rest")
                    .build());
            @SuppressWarnings("resource")
            IcebergS3RestCatalogBackendContainer restCatalogBackendContainer = new IcebergS3RestCatalogBackendContainer(
                    Optional.of(network),
                    warehouseLocation,
                    assumeRoleResponse.credentials().accessKeyId(),
                    assumeRoleResponse.credentials().secretAccessKey(),
                    assumeRoleResponse.credentials().sessionToken(),
                    "http://floci:" + FLOCI_PORT,
                    FLOCI_REGION);
            restCatalogBackendContainer.start();

            @SuppressWarnings("resource")
            QueryRunner queryRunner = IcebergQueryRunner.builder()
                    .addCoordinatorProperty("http-server.http.port", "8080")
                    .setIcebergProperties(
                            ImmutableMap.<String, String>builder()
                                    .put("iceberg.catalog.type", "rest")
                                    .put("iceberg.rest-catalog.uri", "http://" + restCatalogBackendContainer.getRestCatalogEndpoint())
                                    .put("iceberg.rest-catalog.vended-credentials-enabled", "true")
                                    .put("iceberg.writer-sort-buffer-size", "1MB")
                                    .put("fs.s3.enabled", "true")
                                    .put("s3.region", FLOCI_REGION)
                                    .put("s3.endpoint", floci.endpoint().toString())
                                    .put("s3.path-style-access", "true")
                                    .buildOrThrow())
                    .setInitialTables(TpchTable.getTables())
                    .build();

            Logger log = Logger.get(IcebergFlociRestVendingQueryRunnerMain.class);
            log.info("======== SERVER STARTED ========");
            log.info("\n====\n%s\n====", queryRunner.getCoordinator().getBaseUrl());
        }
    }

    public static final class IcebergBigLakeMetastoreQueryRunnerMain
    {
        private IcebergBigLakeMetastoreQueryRunnerMain() {}

        static void main()
                throws Exception
        {
            byte[] jsonKeyBytes = Base64.getDecoder().decode(requireEnv("GCP_CREDENTIALS_KEY"));
            Path gcpCredentialsFile = Files.createTempFile("gcp-credentials", ".json");
            gcpCredentialsFile.toFile().deleteOnExit();
            Files.write(gcpCredentialsFile, jsonKeyBytes);
            String projectId = new JsonMapperProvider().get().readTree(jsonKeyBytes).get("project_id").asString();

            @SuppressWarnings("resource")
            DistributedQueryRunner queryRunner = IcebergQueryRunner.builder()
                    .addCoordinatorProperty("http-server.http.port", "8080")
                    .addIcebergProperty("iceberg.register-table-procedure.enabled", "true")
                    .addIcebergProperty("iceberg.unique-table-location", "false")
                    .addIcebergProperty("iceberg.catalog.type", "rest")
                    .addIcebergProperty("iceberg.rest-catalog.uri", "https://biglake.googleapis.com/iceberg/v1/restcatalog")
                    .addIcebergProperty("iceberg.rest-catalog.warehouse", "gs://" + requireEnv("GCP_STORAGE_BUCKET"))
                    .addIcebergProperty("iceberg.rest-catalog.security", "GOOGLE")
                    .addIcebergProperty("iceberg.rest-catalog.google-project-id", projectId)
                    .addIcebergProperty("iceberg.rest-catalog.google-json-key-file-path", gcpCredentialsFile.toString())
                    .addIcebergProperty("iceberg.rest-catalog.view-endpoints-enabled", "false")
                    .addIcebergProperty("fs.gcs.enabled", "true")
                    .addIcebergProperty("gcs.json-key-file-path", gcpCredentialsFile.toString())
                    .disableSchemaInitializer()
                    .build();

            Logger log = Logger.get(IcebergBigLakeMetastoreQueryRunnerMain.class);
            log.info("======== SERVER STARTED ========");
            log.info("\n====\n%s\n====", queryRunner.getCoordinator().getBaseUrl());
        }
    }

    public static final class IcebergPolarisQueryRunnerMain
    {
        private IcebergPolarisQueryRunnerMain() {}

        static void main()
                throws Exception
        {
            String bucketName = "test-bucket";
            String warehouseLocation = "s3://%s/default/".formatted(bucketName);

            @SuppressWarnings("resource")
            TestingPolarisCatalog polarisCatalog = new TestingPolarisCatalog(warehouseLocation, bucketName);

            @SuppressWarnings("resource")
            QueryRunner queryRunner = icebergQueryRunnerMainBuilder()
                    .addIcebergProperty("iceberg.catalog.type", "rest")
                    .addIcebergProperty("iceberg.rest-catalog.uri", polarisCatalog.restUri() + "/api/catalog")
                    .addIcebergProperty("iceberg.rest-catalog.warehouse", TestingPolarisCatalog.WAREHOUSE)
                    .addIcebergProperty("iceberg.rest-catalog.security", "OAUTH2")
                    .addIcebergProperty("iceberg.rest-catalog.oauth2.credential", TestingPolarisCatalog.CREDENTIAL)
                    .addIcebergProperty("iceberg.rest-catalog.oauth2.scope", "PRINCIPAL_ROLE:ALL")
                    .addIcebergProperty("iceberg.rest-catalog.http-headers", TestingPolarisCatalog.POLARIS_REALM_HEADER + ": " + TestingPolarisCatalog.POLARIS_REALM_NAME)
                    .addIcebergProperty("iceberg.rest-catalog.vended-credentials-enabled", "true")
                    .addIcebergProperty("fs.s3.enabled", "true")
                    .addIcebergProperty("s3.region", FLOCI_REGION)
                    .addIcebergProperty("s3.endpoint", polarisCatalog.floci().endpoint().toString())
                    .addIcebergProperty("s3.path-style-access", "true")
                    .setInitialTables(TpchTable.getTables())
                    .build();

            Logger log = Logger.get(IcebergPolarisQueryRunnerMain.class);
            log.info("======== SERVER STARTED ========");
            log.info("\n====\n%s\n====", queryRunner.getCoordinator().getBaseUrl());
        }
    }

    public static final class IcebergS3TablesQueryRunnerMain
    {
        private IcebergS3TablesQueryRunnerMain() {}

        static void main()
                throws Exception
        {
            Logging.initialize();

            @SuppressWarnings("resource")
            QueryRunner queryRunner = icebergQueryRunnerMainBuilder()
                    .setIcebergProperties(ImmutableMap.<String, String>builder()
                            .put("iceberg.security", "SYSTEM")
                            .put("iceberg.catalog.type", "rest")
                            .put("iceberg.rest-catalog.uri", "https://s3tables.%s.amazonaws.com/iceberg".formatted(requireEnv("AWS_REGION")))
                            .put("iceberg.rest-catalog.warehouse", requireEnv("S3_TABLES_BUCKET_ARN"))
                            .put("iceberg.rest-catalog.security", "SIGV4")
                            .put("iceberg.rest-catalog.signing-name", "s3tables")
                            .put("iceberg.rest-catalog.view-endpoints-enabled", "false")
                            .put("fs.hadoop.enabled", "false")
                            .put("fs.s3.enabled", "true")
                            .put("s3.aws-access-key", requireEnv("S3_TABLES_ACCESS_KEY"))
                            .put("s3.aws-secret-key", requireEnv("S3_TABLES_SECRET_KEY"))
                            .put("s3.region", requireEnv("AWS_REGION"))
                            .buildOrThrow())
                    .build();

            Logger log = Logger.get(IcebergS3TablesQueryRunnerMain.class);
            log.info("======== SERVER STARTED ========");
            log.info("\n====\n%s\n====", queryRunner.getCoordinator().getBaseUrl());
        }
    }

    public static final class IcebergDatabricksUnityS3QueryRunnerMain
    {
        private IcebergDatabricksUnityS3QueryRunnerMain() {}

        static void main()
                throws Exception
        {
            @SuppressWarnings("resource")
            QueryRunner queryRunner = IcebergQueryRunner.builder()
                    .addCoordinatorProperty("http-server.http.port", "8080")
                    .addIcebergProperty("iceberg.catalog.type", "rest")
                    .addIcebergProperty("iceberg.rest-catalog.uri", format("https://%s/api/2.1/unity-catalog/iceberg-rest", requireEnv("DATABRICKS_WORKSPACE_HOST")))
                    .addIcebergProperty("iceberg.rest-catalog.warehouse", "main")
                    .addIcebergProperty("iceberg.rest-catalog.security", "OAUTH2")
                    .addIcebergProperty("iceberg.rest-catalog.oauth2.token", requireEnv("DATABRICKS_TOKEN"))
                    .addIcebergProperty("iceberg.rest-catalog.vended-credentials-enabled", "true")
                    .addIcebergProperty("fs.s3.enabled", "true")
                    .addIcebergProperty("s3.region", requireEnv("AWS_REGION"))
                    .disableSchemaInitializer()
                    .build();

            Logger log = Logger.get(IcebergDatabricksUnityS3QueryRunnerMain.class);
            log.info("======== SERVER STARTED ========");
            log.info("\n====\n%s\n====", queryRunner.getCoordinator().getBaseUrl());
        }
    }

    public static final class IcebergUnityQueryRunnerMain
    {
        private IcebergUnityQueryRunnerMain() {}

        static void main()
                throws Exception
        {
            Path warehouseLocation = Files.createTempDirectory(null);
            warehouseLocation.toFile().deleteOnExit();

            @SuppressWarnings("resource")
            UnityCatalogContainer unityCatalog = new UnityCatalogContainer("unity", "tpch");

            @SuppressWarnings("resource")
            QueryRunner queryRunner = IcebergQueryRunner.builder()
                    .addIcebergProperty("fs.hadoop.enabled", "true")
                    .addCoordinatorProperty("http-server.http.port", "8080")
                    .setBaseDataDir(Optional.of(warehouseLocation))
                    .addIcebergProperty("iceberg.security", "read_only")
                    .addIcebergProperty("iceberg.catalog.type", "rest")
                    .addIcebergProperty("iceberg.rest-catalog.uri", unityCatalog.uri() + "/iceberg")
                    .addIcebergProperty("iceberg.rest-catalog.warehouse", "unity")
                    .addIcebergProperty("iceberg.register-table-procedure.enabled", "true")
                    .disableSchemaInitializer()
                    .build();

            unityCatalog.copyTpchTables(TpchTable.getTables());

            Logger log = Logger.get(IcebergUnityQueryRunnerMain.class);
            log.info("======== SERVER STARTED ========");
            log.info("\n====\n%s\n====", queryRunner.getCoordinator().getBaseUrl());
        }
    }

    public static final class IcebergExternalQueryRunnerMain
    {
        private IcebergExternalQueryRunnerMain() {}

        static void main()
                throws Exception
        {
            // Please set Iceberg connector properties via VM options. e.g. -Diceberg.catalog.type=glue -D..
            @SuppressWarnings("resource")
            QueryRunner queryRunner = icebergQueryRunnerMainBuilder()
                    .setIcebergProperties(ImmutableMap.of("iceberg.catalog.type", System.getProperty("iceberg.catalog.type")))
                    .build();

            Logger log = Logger.get(IcebergExternalQueryRunnerMain.class);
            log.info("======== SERVER STARTED ========");
            log.info("\n====\n%s\n====", queryRunner.getCoordinator().getBaseUrl());
        }
    }

    public static final class IcebergFlociHiveMetastoreQueryRunnerMain
    {
        private IcebergFlociHiveMetastoreQueryRunnerMain() {}

        static void main()
                throws Exception
        {
            String bucketName = "test-bucket";
            @SuppressWarnings("resource")
            Hive3FlociDataLake hiveFlociDataLake = new Hive3FlociDataLake(bucketName);
            hiveFlociDataLake.start();

            @SuppressWarnings("resource")
            QueryRunner queryRunner = IcebergQueryRunner.builder()
                    .addCoordinatorProperty("http-server.http.port", "8080")
                    .setIcebergProperties(Map.of(
                            "iceberg.catalog.type", "HIVE_METASTORE",
                            "hive.metastore.uri", hiveFlociDataLake.getHiveHadoop().getHiveMetastoreEndpoint().toString(),
                            "fs.s3.enabled", "true",
                            "s3.aws-access-key", FLOCI_ACCESS_KEY,
                            "s3.aws-secret-key", FLOCI_SECRET_KEY,
                            "s3.endpoint", hiveFlociDataLake.floci().endpoint().toString(),
                            "s3.region", FLOCI_REGION,
                            "s3.path-style-access", "true",
                            "s3.streaming.part-size", "5MB"))
                    .setSchemaInitializer(
                            SchemaInitializer.builder()
                                    .withSchemaName("tpch")
                                    .withClonedTpchTables(TpchTable.getTables())
                                    .withSchemaProperties(Map.of("location", "'s3://" + bucketName + "/tpch'"))
                                    .build())
                    .build();

            Logger log = Logger.get(IcebergFlociHiveMetastoreQueryRunnerMain.class);
            log.info("======== SERVER STARTED ========");
            log.info("\n====\n%s\n====", queryRunner.getCoordinator().getBaseUrl());
        }
    }

    public static final class IcebergFlociQueryRunnerMain
    {
        private IcebergFlociQueryRunnerMain() {}

        static void main()
                throws Exception
        {
            Logging.initialize();

            String bucketName = "test-bucket";
            @SuppressWarnings("resource")
            Floci floci = new Floci();
            floci.start();
            floci.createBucket(bucketName);

            @SuppressWarnings("resource")
            QueryRunner queryRunner = icebergQueryRunnerMainBuilder()
                    .setIcebergProperties(Map.of(
                            "iceberg.catalog.type", "TESTING_FILE_METASTORE",
                            "hive.metastore.catalog.dir", "s3://%s/".formatted(bucketName),
                            "fs.s3.enabled", "true",
                            "s3.aws-access-key", FLOCI_ACCESS_KEY,
                            "s3.aws-secret-key", FLOCI_SECRET_KEY,
                            "s3.region", FLOCI_REGION,
                            "s3.endpoint", floci.endpoint().toString(),
                            "s3.path-style-access", "true",
                            "s3.streaming.part-size", "5MB"))
                    .setSchemaInitializer(
                            SchemaInitializer.builder()
                                    .withSchemaName("tpch")
                                    .withClonedTpchTables(TpchTable.getTables())
                                    .build())
                    .build();

            Logger log = Logger.get(IcebergFlociQueryRunnerMain.class);
            log.info("======== SERVER STARTED ========");
            log.info("\n====\n%s\n====", queryRunner.getCoordinator().getBaseUrl());
        }
    }

    public static final class IcebergFlociHiveMetastoreSparkQueryRunnerMain
    {
        private IcebergFlociHiveMetastoreSparkQueryRunnerMain() {}

        static void main()
                throws Exception
        {
            String bucketName = "test-bucket";
            @SuppressWarnings("resource")
            SparkIcebergHive3FlociDataLake sparkIcebergHive3FlociDataLake = new SparkIcebergHive3FlociDataLake(bucketName);

            @SuppressWarnings("resource")
            QueryRunner queryRunner = builder()
                    .addCoordinatorProperty("http-server.http.port", "8080")
                    .setIcebergProperties(Map.of(
                            "iceberg.catalog.type", "HIVE_METASTORE",
                            "hive.metastore.uri", sparkIcebergHive3FlociDataLake.hiveHadoop().getHiveMetastoreEndpoint().toString(),
                            "fs.s3.enabled", "true",
                            "s3.aws-access-key", FLOCI_ACCESS_KEY,
                            "s3.aws-secret-key", FLOCI_SECRET_KEY,
                            "s3.endpoint", sparkIcebergHive3FlociDataLake.floci().endpoint().toString(),
                            "s3.region", FLOCI_REGION,
                            "s3.path-style-access", "true",
                            "s3.streaming.part-size", "5MB"))
                    .setSchemaInitializer(
                            SchemaInitializer.builder()
                                    .withSchemaName("tpch")
                                    .withClonedTpchTables(TpchTable.getTables())
                                    .withSchemaProperties(Map.of("location", "'s3://" + bucketName + "/tpch'"))
                                    .build())
                    .build();

            Logger log = Logger.get(IcebergFlociHiveMetastoreSparkQueryRunnerMain.class);
            log.info("======== SERVER STARTED ========");
            log.info("\n====\n%s\n====", queryRunner.getCoordinator().getBaseUrl());
        }
    }

    public static final class IcebergFlociRestSparkQueryRunnerMain
    {
        private IcebergFlociRestSparkQueryRunnerMain() {}

        static void main()
                throws Exception
        {
            String bucketName = "test-bucket";
            @SuppressWarnings("resource")
            SparkIcebergRestFlociDataLake sparkIcebergRestFlociDataLake = new SparkIcebergRestFlociDataLake(bucketName);

            @SuppressWarnings("resource")
            QueryRunner queryRunner = builder()
                    .addCoordinatorProperty("http-server.http.port", "8080")
                    .setIcebergProperties(
                            ImmutableMap.<String, String>builder()
                                    .put("iceberg.catalog.type", "rest")
                                    .put("iceberg.rest-catalog.uri", "http://" + sparkIcebergRestFlociDataLake.restCatalogBackendContainer().getRestCatalogEndpoint())
                                    .put("iceberg.writer-sort-buffer-size", "1MB")
                                    .put("fs.s3.enabled", "true")
                                    .put("s3.aws-access-key", sparkIcebergRestFlociDataLake.accessKey())
                                    .put("s3.aws-secret-key", sparkIcebergRestFlociDataLake.secretKey())
                                    .put("s3.region", FLOCI_REGION)
                                    .put("s3.endpoint", sparkIcebergRestFlociDataLake.floci().endpoint().toString())
                                    .put("s3.path-style-access", "true")
                                    .buildOrThrow())
                    .setInitialTables(TpchTable.getTables())
                    .build();

            Logger log = Logger.get(IcebergFlociRestSparkQueryRunnerMain.class);
            log.info("======== SERVER STARTED ========");
            log.info("\n====\n%s\n====", queryRunner.getCoordinator().getBaseUrl());
        }
    }

    // TODO: Add a new query runner for table encryption

    public static final class IcebergAzureQueryRunnerMain
    {
        private IcebergAzureQueryRunnerMain() {}

        static void main()
                throws Exception
        {
            String azureContainer = requiredNonEmptySystemProperty("testing.azure-abfs-container");
            String azureAccount = requiredNonEmptySystemProperty("testing.azure-abfs-account");
            String azureAccessKey = requiredNonEmptySystemProperty("testing.azure-abfs-access-key");

            String abfsSpecificCoreSiteXmlContent = Resources.toString(Resources.getResource("core-site.xml.abfs-template"), UTF_8)
                    .replace("%ABFS_ACCESS_KEY%", azureAccessKey)
                    .replace("%ABFS_ACCOUNT%", azureAccount);

            FileAttribute<Set<PosixFilePermission>> posixFilePermissions = PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-r--r--"));
            Path hadoopCoreSiteXmlTempFile = Files.createTempFile("core-site", ".xml", posixFilePermissions);
            hadoopCoreSiteXmlTempFile.toFile().deleteOnExit();
            Files.writeString(hadoopCoreSiteXmlTempFile, abfsSpecificCoreSiteXmlContent);

            @SuppressWarnings("resource")
            HiveHadoop hiveHadoop = HiveHadoop.builder()
                    .withImage(HiveHadoop.HIVE3_IMAGE)
                    .withFilesToMount(ImmutableMap.of("/opt/hadoop/etc/hadoop/core-site.xml", hadoopCoreSiteXmlTempFile.normalize().toAbsolutePath().toString()))
                    .build();
            hiveHadoop.start();

            @SuppressWarnings("resource")
            QueryRunner queryRunner = icebergQueryRunnerMainBuilder()
                    .setIcebergProperties(Map.of(
                            "iceberg.catalog.type", "HIVE_METASTORE",
                            "hive.metastore.uri", hiveHadoop.getHiveMetastoreEndpoint().toString(),
                            "fs.azure.enabled", "true",
                            "azure.auth-type", "ACCESS_KEY",
                            "azure.access-key", azureAccessKey))
                    .setSchemaInitializer(
                            SchemaInitializer.builder()
                                    .withSchemaName("tpch")
                                    .withClonedTpchTables(TpchTable.getTables())
                                    .withSchemaProperties(Map.of("location", "'abfs://%s@%s.dfs.core.windows.net/test-bucket/'".formatted(azureContainer, azureAccount)))
                                    .build())
                    .build();

            Logger log = Logger.get(IcebergAzureQueryRunnerMain.class);
            log.info("======== SERVER STARTED ========");
            log.info("\n====\n%s\n====", queryRunner.getCoordinator().getBaseUrl());
        }
    }

    public static final class IcebergJdbcQueryRunnerMain
    {
        private IcebergJdbcQueryRunnerMain() {}

        static void main()
                throws Exception
        {
            Path warehouseLocation = Files.createTempDirectory(null);
            warehouseLocation.toFile().deleteOnExit();

            @SuppressWarnings("resource")
            TestingIcebergJdbcServer server = new TestingIcebergJdbcServer();

            @SuppressWarnings("resource")
            QueryRunner queryRunner = icebergQueryRunnerMainBuilder()
                    .setIcebergProperties(ImmutableMap.<String, String>builder()
                            .put("iceberg.catalog.type", "jdbc")
                            .put("iceberg.jdbc-catalog.driver-class", "org.postgresql.Driver")
                            .put("iceberg.jdbc-catalog.connection-url", server.getJdbcUrl())
                            .put("iceberg.jdbc-catalog.connection-user", USER)
                            .put("iceberg.jdbc-catalog.connection-password", PASSWORD)
                            .put("iceberg.jdbc-catalog.catalog-name", "tpch")
                            .put("iceberg.jdbc-catalog.default-warehouse-dir", warehouseLocation.toAbsolutePath().toString())
                            .buildOrThrow())
                    .setInitialTables(TpchTable.getTables())
                    .build();

            Logger log = Logger.get(IcebergJdbcQueryRunnerMain.class);
            log.info("======== SERVER STARTED ========");
            log.info("\n====\n%s\n====", queryRunner.getCoordinator().getBaseUrl());
        }
    }

    public static final class IcebergSnowflakeQueryRunnerMain
    {
        private IcebergSnowflakeQueryRunnerMain() {}

        static void main()
                throws Exception
        {
            @SuppressWarnings("resource")
            QueryRunner queryRunner = icebergQueryRunnerMainBuilder()
                    .setIcebergProperties(ImmutableMap.<String, String>builder()
                            .put("iceberg.catalog.type", "snowflake")
                            .put("fs.s3.enabled", "true")
                            .put("s3.aws-access-key", requiredNonEmptySystemProperty("testing.snowflake.catalog.s3.access-key"))
                            .put("s3.aws-secret-key", requiredNonEmptySystemProperty("testing.snowflake.catalog.s3.secret-key"))
                            .put("s3.region", requiredNonEmptySystemProperty("testing.snowflake.catalog.s3.region"))
                            .put("iceberg.file-format", "PARQUET")
                            .put("iceberg.snowflake-catalog.account-uri", requiredNonEmptySystemProperty("testing.snowflake.catalog.account-url"))
                            .put("iceberg.snowflake-catalog.user", requiredNonEmptySystemProperty("testing.snowflake.catalog.user"))
                            .put("iceberg.snowflake-catalog.password", requiredNonEmptySystemProperty("testing.snowflake.catalog.password"))
                            .put("iceberg.snowflake-catalog.database", requiredNonEmptySystemProperty("testing.snowflake.catalog.database"))
                            .buildOrThrow())
                    .setSchemaInitializer(
                            SchemaInitializer.builder()
                                    .withSchemaName("tpch") // Requires schema to pre-exist as Iceberg Snowflake catalog doesn't support creating schemas
                                    .build())
                    .build();

            Logger log = Logger.get(IcebergSnowflakeQueryRunnerMain.class);
            log.info("======== SERVER STARTED ========");
            log.info("\n====\n%s\n====", queryRunner.getCoordinator().getBaseUrl());
        }
    }

    public static final class IcebergNessieQueryRunnerMain
    {
        private IcebergNessieQueryRunnerMain() {}

        static void main()
                throws Exception
        {
            @SuppressWarnings("resource")
            NessieContainer nessieContainer = NessieContainer.builder().build();
            nessieContainer.start();

            Path tempDir = createTempDirectory("trino_nessie_catalog");

            @SuppressWarnings("resource")
            QueryRunner queryRunner = IcebergQueryRunner.builder()
                    .addCoordinatorProperty("http-server.http.port", "8080")
                    .setBaseDataDir(Optional.of(tempDir))
                    .setIcebergProperties(ImmutableMap.<String, String>builder()
                            .put("iceberg.catalog.type", "nessie")
                            .put("iceberg.nessie-catalog.uri", nessieContainer.getRestApiUri())
                            .put("iceberg.nessie-catalog.default-warehouse-dir", tempDir.toString())
                            .buildOrThrow())
                    .addIcebergProperty("fs.hadoop.enabled", "true")
                    .setInitialTables(TpchTable.getTables())
                    .build();

            Logger log = Logger.get(IcebergNessieQueryRunnerMain.class);
            log.info("======== SERVER STARTED ========");
            log.info("\n====\n%s\n====", queryRunner.getCoordinator().getBaseUrl());
        }
    }

    public static final class DefaultIcebergQueryRunnerMain
    {
        private DefaultIcebergQueryRunnerMain() {}

        static void main()
                throws Exception
        {
            Logger log = Logger.get(DefaultIcebergQueryRunnerMain.class);
            File metastoreDir = createTempDirectory("iceberg_query_runner").toFile();
            metastoreDir.deleteOnExit();

            @SuppressWarnings("resource")
            QueryRunner queryRunner = icebergQueryRunnerMainBuilder()
                    .addIcebergProperty("hive.metastore.catalog.dir", metastoreDir.toURI().toString())
                    .setInitialTables(TpchTable.getTables())
                    .build();
            queryRunner.installPlugin(new TestingHivePlugin(metastoreDir.toPath()));
            queryRunner.createCatalog("hive", "hive", ImmutableMap.<String, String>builder()
                    .put("hive.security", "allow-all")
                    .buildOrThrow());
            log.info("======== SERVER STARTED ========");
            log.info("\n====\n%s\n====", queryRunner.getCoordinator().getBaseUrl());
        }
    }

    public static final class IcebergQueryRunnerWithTaskRetries
    {
        private IcebergQueryRunnerWithTaskRetries() {}

        static void main()
                throws Exception
        {
            Logger log = Logger.get(IcebergQueryRunnerWithTaskRetries.class);

            File exchangeManagerDirectory = createTempDirectory("exchange_manager").toFile();
            Map<String, String> exchangeManagerProperties = ImmutableMap.<String, String>builder()
                    .put("exchange.base-directories", exchangeManagerDirectory.getAbsolutePath())
                    .buildOrThrow();
            exchangeManagerDirectory.deleteOnExit();

            File metastoreDir = createTempDirectory("iceberg_query_runner").toFile();
            metastoreDir.deleteOnExit();

            @SuppressWarnings("resource")
            QueryRunner queryRunner = icebergQueryRunnerMainBuilder()
                    .addIcebergProperty("hive.metastore.catalog.dir", metastoreDir.toURI().toString())
                    .setExtraProperties(ImmutableMap.<String, String>builder()
                            .put("retry-policy", "TASK")
                            .put("fault-tolerant-execution-task-memory", "1GB")
                            .buildOrThrow())
                    .setInitialTables(TpchTable.getTables())
                    .withExchange("filesystem", exchangeManagerProperties)
                    .build();

            log.info("======== SERVER STARTED ========");
            log.info("\n====\n%s\n====", queryRunner.getCoordinator().getBaseUrl());
        }
    }
}
