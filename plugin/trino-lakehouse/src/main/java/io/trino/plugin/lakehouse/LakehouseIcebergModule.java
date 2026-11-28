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
package io.trino.plugin.lakehouse;

import com.google.inject.Binder;
import com.google.inject.Key;
import com.google.inject.Provides;
import com.google.inject.Scopes;
import com.google.inject.Singleton;
import io.airlift.configuration.AbstractConfigurationAwareModule;
import io.trino.metastore.HiveMetastoreFactory;
import io.trino.metastore.RawHiveMetastoreFactory;
import io.trino.parquet.cache.MemoryParquetFooterCache;
import io.trino.parquet.cache.MemoryParquetMetadataCache;
import io.trino.parquet.cache.ParquetFooterCache;
import io.trino.parquet.cache.ParquetMetadataCache;
import io.trino.plugin.hive.metastore.MetastoreTypeConfig;
import io.trino.plugin.iceberg.CommitTaskData;
import io.trino.plugin.iceberg.DefaultIcebergFileNameProvider;
import io.trino.plugin.iceberg.DefaultIcebergFileSystemFactory;
import io.trino.plugin.iceberg.IcebergConfig;
import io.trino.plugin.iceberg.IcebergExecutorModule;
import io.trino.plugin.iceberg.IcebergFileNameProvider;
import io.trino.plugin.iceberg.IcebergFileSystemFactory;
import io.trino.plugin.iceberg.IcebergFileWriterFactory;
import io.trino.plugin.iceberg.IcebergMaterializedViewProperties;
import io.trino.plugin.iceberg.IcebergMetadataFactory;
import io.trino.plugin.iceberg.IcebergNodePartitioningProvider;
import io.trino.plugin.iceberg.IcebergPageSinkProvider;
import io.trino.plugin.iceberg.IcebergPageSourceProviderFactory;
import io.trino.plugin.iceberg.IcebergSessionProperties;
import io.trino.plugin.iceberg.IcebergSplitManager;
import io.trino.plugin.iceberg.IcebergTableProperties;
import io.trino.plugin.iceberg.IcebergTransactionManager;
import io.trino.plugin.iceberg.TableStatisticsReader;
import io.trino.plugin.iceberg.TableStatisticsWriter;
import io.trino.plugin.iceberg.catalog.file.IcebergFileMetastoreCatalogModule;
import io.trino.plugin.iceberg.catalog.glue.IcebergGlueCatalogModule;
import io.trino.plugin.iceberg.catalog.hms.IcebergHiveMetastoreCatalogModule;
import io.trino.plugin.iceberg.delete.DefaultDeletionVectorWriter;
import io.trino.plugin.iceberg.delete.DeletionVectorWriter;
import io.trino.plugin.iceberg.encryption.IcebergEncryptionModule;
import io.trino.plugin.iceberg.fileio.ForwardingFileIoFactory;
import io.trino.plugin.iceberg.procedure.AddFilesTableFromTableProcedure;
import io.trino.plugin.iceberg.procedure.AddFilesTableProcedure;
import io.trino.plugin.iceberg.procedure.DropExtendedStatsTableProcedure;
import io.trino.plugin.iceberg.procedure.ExpireSnapshotsTableProcedure;
import io.trino.plugin.iceberg.procedure.OptimizeManifestsTableProcedure;
import io.trino.plugin.iceberg.procedure.RegisterTableProcedure;
import io.trino.plugin.iceberg.procedure.RemoveOrphanFilesTableProcedure;
import io.trino.plugin.iceberg.procedure.RollbackToSnapshotTableProcedure;
import io.trino.plugin.iceberg.procedure.UnregisterTableProcedure;
import io.trino.plugin.lakehouse.procedure.OptimizeTableProcedure;
import io.trino.spi.connector.TableProcedureMetadata;
import io.trino.spi.procedure.Procedure;

import static com.google.inject.multibindings.MapBinder.newMapBinder;
import static com.google.inject.multibindings.OptionalBinder.newOptionalBinder;
import static io.airlift.configuration.ConfigBinder.configBinder;
import static io.airlift.json.JsonCodecBinder.jsonCodecBinder;
import static io.trino.plugin.lakehouse.TableType.ICEBERG;

public class LakehouseIcebergModule
        extends AbstractConfigurationAwareModule
{
    @Override
    protected void setup(Binder binder)
    {
        configBinder(binder).bindConfig(IcebergConfig.class);
        install(new IcebergEncryptionModule());

        binder.bind(IcebergNodePartitioningProvider.class).in(Scopes.SINGLETON);
        binder.bind(IcebergPageSinkProvider.class).in(Scopes.SINGLETON);
        binder.bind(IcebergPageSourceProviderFactory.class).in(Scopes.SINGLETON);
        binder.bind(IcebergSessionProperties.class).in(Scopes.SINGLETON);
        binder.bind(IcebergSplitManager.class).in(Scopes.SINGLETON);
        binder.bind(IcebergTableProperties.class).in(Scopes.SINGLETON);
        binder.bind(IcebergMaterializedViewProperties.class).in(Scopes.SINGLETON);

        binder.bind(IcebergTransactionManager.class).in(Scopes.SINGLETON);
        binder.bind(DeletionVectorWriter.class).to(DefaultDeletionVectorWriter.class).in(Scopes.SINGLETON);
        binder.bind(IcebergMetadataFactory.class).in(Scopes.SINGLETON);
        binder.bind(IcebergFileWriterFactory.class).in(Scopes.SINGLETON);
        binder.bind(TableStatisticsReader.class).in(Scopes.SINGLETON);
        binder.bind(TableStatisticsWriter.class).in(Scopes.SINGLETON);
        binder.bind(IcebergFileSystemFactory.class).to(DefaultIcebergFileSystemFactory.class).in(Scopes.SINGLETON);
        binder.bind(IcebergFileNameProvider.class).to(DefaultIcebergFileNameProvider.class).in(Scopes.SINGLETON);

        newOptionalBinder(binder, Key.get(HiveMetastoreFactory.class, RawHiveMetastoreFactory.class));

        jsonCodecBinder(binder).bindJsonCodec(CommitTaskData.class);

        binder.bind(ForwardingFileIoFactory.class).in(Scopes.SINGLETON);

        var procedures = newMapBinder(binder, TableType.class, Procedure.class).permitDuplicates();
        procedures.addBinding(ICEBERG).toProvider(RegisterTableProcedure.class).in(Scopes.SINGLETON);
        procedures.addBinding(ICEBERG).toProvider(UnregisterTableProcedure.class).in(Scopes.SINGLETON);

        var tableProcedures = newMapBinder(binder, TableType.class, TableProcedureMetadata.class).permitDuplicates();
        tableProcedures.addBinding(ICEBERG).toProvider(OptimizeTableProcedure.class).in(Scopes.SINGLETON);
        tableProcedures.addBinding(ICEBERG).toProvider(OptimizeManifestsTableProcedure.class).in(Scopes.SINGLETON);
        tableProcedures.addBinding(ICEBERG).toProvider(DropExtendedStatsTableProcedure.class).in(Scopes.SINGLETON);
        tableProcedures.addBinding(ICEBERG).toProvider(RollbackToSnapshotTableProcedure.class).in(Scopes.SINGLETON);
        tableProcedures.addBinding(ICEBERG).toProvider(ExpireSnapshotsTableProcedure.class).in(Scopes.SINGLETON);
        tableProcedures.addBinding(ICEBERG).toProvider(RemoveOrphanFilesTableProcedure.class).in(Scopes.SINGLETON);
        tableProcedures.addBinding(ICEBERG).toProvider(AddFilesTableProcedure.class).in(Scopes.SINGLETON);
        tableProcedures.addBinding(ICEBERG).toProvider(AddFilesTableFromTableProcedure.class).in(Scopes.SINGLETON);

        install(switch (buildConfigObject(MetastoreTypeConfig.class).getMetastoreType()) {
            case THRIFT -> new IcebergHiveMetastoreCatalogModule();
            case FILE -> new IcebergFileMetastoreCatalogModule();
            case GLUE -> new IcebergGlueCatalogModule();
        });

        binder.install(new IcebergExecutorModule());
    }

    @Provides
    @Singleton
    public static ParquetFooterCache createParquetFooterCache(IcebergConfig config)
    {
        return switch (config.getParquetFooterCacheType()) {
            case NONE -> ParquetFooterCache.noop();
            case MEMORY -> new MemoryParquetFooterCache(config.getParquetFooterCacheMemoryMaxSize());
        };
    }

    @Provides
    @Singleton
    public static ParquetMetadataCache createParquetMetadataCache(IcebergConfig config)
    {
        if (config.getParquetMetadataCacheMaxSize().toBytes() == 0) {
            return ParquetMetadataCache.noop();
        }
        return new MemoryParquetMetadataCache(config.getParquetMetadataCacheMaxSize());
    }
}
