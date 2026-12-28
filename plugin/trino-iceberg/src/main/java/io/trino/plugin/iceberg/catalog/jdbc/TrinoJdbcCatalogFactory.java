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
package io.trino.plugin.iceberg.catalog.jdbc;

import com.google.common.collect.ImmutableMap;
import com.google.inject.Inject;
import io.airlift.concurrent.BoundedExecutor;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.plugin.iceberg.ForIcebergMetadata;
import io.trino.plugin.iceberg.IcebergConfig;
import io.trino.plugin.iceberg.catalog.IcebergTableOperationsProvider;
import io.trino.plugin.iceberg.catalog.TrinoCatalog;
import io.trino.plugin.iceberg.catalog.TrinoCatalogFactory;
import io.trino.plugin.iceberg.fileio.ForwardingFileIoFactory;
import io.trino.spi.TrinoException;
import io.trino.spi.catalog.CatalogName;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.spi.type.TypeManager;
import jakarta.annotation.PreDestroy;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.jdbc.JdbcClientPool;

import java.util.Map;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;

import static com.google.common.base.Throwables.throwIfInstanceOf;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_CATALOG_ERROR;
import static java.util.Objects.requireNonNull;
import static org.apache.iceberg.CatalogProperties.URI;
import static org.apache.iceberg.CatalogProperties.WAREHOUSE_LOCATION;
import static org.apache.iceberg.jdbc.JdbcCatalog.PROPERTY_PREFIX;

public class TrinoJdbcCatalogFactory
        implements TrinoCatalogFactory
{
    private final CatalogName catalogName;
    private final TypeManager typeManager;
    private final IcebergTableOperationsProvider tableOperationsProvider;
    private final TrinoFileSystemFactory fileSystemFactory;
    private final ForwardingFileIoFactory fileIoFactory;
    private final IcebergJdbcClient jdbcClient;
    private final String jdbcCatalogName;
    private final IcebergJdbcCatalogConfig.SchemaVersion schemaVersion;
    private final String defaultWarehouseDir;
    private final boolean isUniqueTableLocation;
    private final Map<String, String> catalogProperties;
    private final JdbcClientPool clientPool;
    private final Executor metadataFetchingExecutor;

    @Inject
    public TrinoJdbcCatalogFactory(
            CatalogName catalogName,
            TypeManager typeManager,
            IcebergTableOperationsProvider tableOperationsProvider,
            TrinoFileSystemFactory fileSystemFactory,
            ForwardingFileIoFactory fileIoFactory,
            IcebergJdbcClient jdbcClient,
            IcebergJdbcCatalogConfig jdbcConfig,
            IcebergConfig icebergConfig,
            @ForIcebergMetadata ExecutorService metadataExecutorService)
    {
        this.catalogName = requireNonNull(catalogName, "catalogName is null");
        this.typeManager = requireNonNull(typeManager, "typeManager is null");
        this.tableOperationsProvider = requireNonNull(tableOperationsProvider, "tableOperationsProvider is null");
        this.fileSystemFactory = requireNonNull(fileSystemFactory, "fileSystemFactory is null");
        this.fileIoFactory = requireNonNull(fileIoFactory, "fileIoFactory is null");
        this.isUniqueTableLocation = requireNonNull(icebergConfig, "icebergConfig is null").isUniqueTableLocation();
        this.jdbcClient = requireNonNull(jdbcClient, "jdbcClient is null");
        this.jdbcCatalogName = jdbcConfig.getCatalogName();
        this.schemaVersion = jdbcConfig.getSchemaVersion();
        this.defaultWarehouseDir = jdbcConfig.getDefaultWarehouseDir();

        ImmutableMap.Builder<String, String> properties = ImmutableMap.builder();
        properties.put(URI, jdbcConfig.getConnectionUrl());
        properties.put(WAREHOUSE_LOCATION, defaultWarehouseDir);
        properties.put(PROPERTY_PREFIX + "schema-version", schemaVersion.toString());
        jdbcConfig.getConnectionUser().ifPresent(user -> properties.put(PROPERTY_PREFIX + "user", user));
        jdbcConfig.getConnectionPassword().ifPresent(password -> properties.put(PROPERTY_PREFIX + "password", password));
        jdbcConfig.getRetryableStatusCodes().ifPresent(codes -> properties.put("retryable_status_codes", codes));
        this.catalogProperties = properties.buildOrThrow();

        this.clientPool = new JdbcClientPool(jdbcConfig.getConnectionUrl(), catalogProperties);

        if (icebergConfig.getMetadataParallelism() == 1) {
            this.metadataFetchingExecutor = directExecutor();
        }
        else {
            this.metadataFetchingExecutor = new BoundedExecutor(metadataExecutorService, icebergConfig.getMetadataParallelism());
        }
    }

    @PreDestroy
    public void shutdown()
    {
        clientPool.close();
    }

    @Override
    public TrinoCatalog create(ConnectorIdentity identity)
    {
        JdbcCatalog jdbcCatalog = new JdbcCatalog(
                _ -> fileIoFactory.create(fileSystemFactory.create(identity)),
                _ -> clientPool,
                false);

        try {
            jdbcCatalog.initialize(jdbcCatalogName, catalogProperties);
        }
        catch (RuntimeException e) {
            throwIfInstanceOf(e, TrinoException.class);
            throw new TrinoException(ICEBERG_CATALOG_ERROR, "Failed to initialize Iceberg JDBC catalog", e);
        }

        return new TrinoJdbcCatalog(
                catalogName,
                typeManager,
                tableOperationsProvider,
                jdbcCatalog,
                clientPool,
                jdbcClient,
                fileSystemFactory,
                fileIoFactory,
                isUniqueTableLocation,
                defaultWarehouseDir,
                schemaVersion,
                metadataFetchingExecutor);
    }
}
