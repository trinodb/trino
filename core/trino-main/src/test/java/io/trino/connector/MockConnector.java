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
package io.trino.connector;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.slice.Slice;
import io.trino.connector.MockConnectorFactory.ApplyAggregation;
import io.trino.connector.MockConnectorFactory.ApplyFilter;
import io.trino.connector.MockConnectorFactory.ApplyJoin;
import io.trino.connector.MockConnectorFactory.ApplyProjection;
import io.trino.connector.MockConnectorFactory.ApplyTableFunction;
import io.trino.connector.MockConnectorFactory.ApplyTableScanRedirect;
import io.trino.connector.MockConnectorFactory.ApplyTopN;
import io.trino.connector.MockConnectorFactory.ListRoleGrants;
import io.trino.spi.Page;
import io.trino.spi.RefreshType;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.AggregateFunction;
import io.trino.spi.connector.AggregationApplicationResult;
import io.trino.spi.connector.BeginTableExecuteResult;
import io.trino.spi.connector.CatalogSchemaTableName;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ColumnPosition;
import io.trino.spi.connector.ConcurrentConnectorMetadata;
import io.trino.spi.connector.Connector;
import io.trino.spi.connector.ConnectorAccessControl;
import io.trino.spi.connector.ConnectorCapabilities;
import io.trino.spi.connector.ConnectorInsertTableHandle;
import io.trino.spi.connector.ConnectorMaterializedViewDefinition;
import io.trino.spi.connector.ConnectorMergeSink;
import io.trino.spi.connector.ConnectorMergeTableHandle;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorNodePartitioningProvider;
import io.trino.spi.connector.ConnectorOutputMetadata;
import io.trino.spi.connector.ConnectorOutputTableHandle;
import io.trino.spi.connector.ConnectorPageSink;
import io.trino.spi.connector.ConnectorPageSinkId;
import io.trino.spi.connector.ConnectorPageSinkProvider;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorPageSourceProvider;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorSplitManager;
import io.trino.spi.connector.ConnectorSplitSource;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.connector.ConnectorTableExecuteHandle;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTableLayout;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.ConnectorTableProperties;
import io.trino.spi.connector.ConnectorTableSchema;
import io.trino.spi.connector.ConnectorTableVersion;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.ConnectorViewDefinition;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.FixedSplitSource;
import io.trino.spi.connector.InMemoryRecordSet;
import io.trino.spi.connector.JoinApplicationResult;
import io.trino.spi.connector.JoinStatistics;
import io.trino.spi.connector.JoinType;
import io.trino.spi.connector.MaterializedViewFreshness;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.ProjectionApplicationResult;
import io.trino.spi.connector.RecordPageSource;
import io.trino.spi.connector.ReferencingView;
import io.trino.spi.connector.RelationColumnsMetadata;
import io.trino.spi.connector.RetryMode;
import io.trino.spi.connector.RowChangeParadigm;
import io.trino.spi.connector.SaveMode;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.SchemaTablePrefix;
import io.trino.spi.connector.SortItem;
import io.trino.spi.connector.TableColumnsMetadata;
import io.trino.spi.connector.TableFunctionApplicationResult;
import io.trino.spi.connector.TableProcedureMetadata;
import io.trino.spi.connector.TableScanRedirectApplicationResult;
import io.trino.spi.connector.TopNApplicationResult;
import io.trino.spi.connector.WriterScalingOptions;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.FunctionDependencyDeclaration;
import io.trino.spi.function.FunctionId;
import io.trino.spi.function.FunctionMetadata;
import io.trino.spi.function.FunctionProvider;
import io.trino.spi.function.SchemaFunctionName;
import io.trino.spi.function.table.ConnectorTableFunction;
import io.trino.spi.function.table.ConnectorTableFunctionHandle;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.procedure.Procedure;
import io.trino.spi.security.GrantInfo;
import io.trino.spi.security.Privilege;
import io.trino.spi.security.RoleGrant;
import io.trino.spi.security.TrinoPrincipal;
import io.trino.spi.session.PropertyMetadata;
import io.trino.spi.statistics.ComputedStatistics;
import io.trino.spi.statistics.TableStatistics;
import io.trino.spi.transaction.IsolationLevel;
import io.trino.spi.type.Type;

import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.connector.MockConnector.MockConnectorSplit.MOCK_CONNECTOR_SPLIT;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.connector.RowChangeParadigm.DELETE_ROW_AND_INSERT_ROW;
import static io.trino.spi.function.FunctionDependencyDeclaration.NO_DEPENDENCIES;
import static io.trino.spi.type.BigintType.BIGINT;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.CompletableFuture.completedFuture;

public class MockConnector
        implements Connector
{
    private static final String DELETE_ROW_ID = "delete_row_id";
    private static final String UPDATE_ROW_ID = "update_row_id";
    private static final String MERGE_ROW_ID = "merge_row_id";

    private final List<PropertyMetadata<?>> sessionProperties;
    private final Function<ConnectorMetadata, ConnectorMetadata> metadataWrapper;
    private final Consumer<ConnectorSession> cleanupQuery;
    private final Function<ConnectorSession, List<String>> listSchemaNames;
    private final BiFunction<ConnectorSession, String, List<String>> listTables;
    private final Optional<BiFunction<ConnectorSession, SchemaTablePrefix, Iterator<TableColumnsMetadata>>> streamTableColumns;
    private final Optional<MockConnectorFactory.StreamRelationColumns> streamRelationColumns;
    private final BiFunction<ConnectorSession, SchemaTablePrefix, Map<SchemaTableName, ConnectorViewDefinition>> getViews;
    private final Supplier<List<PropertyMetadata<?>>> getViewProperties;
    private final Supplier<List<PropertyMetadata<?>>> getMaterializedViewProperties;
    private final BiFunction<ConnectorSession, SchemaTablePrefix, Map<SchemaTableName, ConnectorMaterializedViewDefinition>> getMaterializedViews;
    private final BiFunction<ConnectorSession, SchemaTableName, MaterializedViewFreshness> getMaterializedViewFreshness;
    private final BiFunction<ConnectorSession, SchemaTableName, ConnectorTableHandle> getTableHandle;
    private final BiFunction<ConnectorSession, ConnectorTableHandle, Optional<ConnectorTableCredentials>> getTableCredentials;
    private final BiConsumer<SchemaTableName, List<ReferencingView>> getTableHandleObserver;
    private final BiConsumer<SchemaTableName, List<ReferencingView>> getViewObserver;
    private final boolean managesViewSecurity;
    private final Consumer<ConnectorSession> sessionObserver;
    private final Function<SchemaTableName, List<ColumnMetadata>> getColumns;
    private final Function<SchemaTableName, Optional<String>> getComment;
    private final Optional<Function<SchemaTableName, List<MockConnectorColumnHandle>>> getColumnHandles;
    private final Function<SchemaTableName, TableStatistics> getTableStatistics;
    private final Function<SchemaTableName, List<String>> checkConstraints;
    private final MockConnectorFactory.ApplyProjection applyProjection;
    private final MockConnectorFactory.ApplyAggregation applyAggregation;
    private final MockConnectorFactory.ApplyJoin applyJoin;
    private final MockConnectorFactory.ApplyTopN applyTopN;
    private final MockConnectorFactory.ApplyFilter applyFilter;
    private final MockConnectorFactory.ApplyTableFunction applyTableFunction;
    private final MockConnectorFactory.ApplyTableScanRedirect applyTableScanRedirect;
    private final BiFunction<ConnectorSession, SchemaTableName, Optional<CatalogSchemaTableName>> redirectTable;
    private final BiFunction<ConnectorSession, SchemaTableName, Optional<ConnectorTableLayout>> getInsertLayout;
    private final BiFunction<ConnectorSession, ConnectorTableMetadata, Optional<ConnectorTableLayout>> getNewTableLayout;
    private final BiFunction<ConnectorSession, Type, Optional<Type>> getSupportedType;
    private final BiFunction<ConnectorSession, ConnectorTableHandle, ConnectorTableProperties> getTableProperties;
    private final BiFunction<ConnectorSession, SchemaTablePrefix, List<GrantInfo>> listTablePrivileges;
    private final Collection<FunctionMetadata> functions;
    private final Collection<String> branches;
    private final MockConnectorFactory.ListRoleGrants roleGrants;
    private final Optional<Function<ConnectorSession, Set<String>>> listEnabledRoles;
    private final Optional<ConnectorNodePartitioningProvider> partitioningProvider;
    private final Optional<ConnectorAccessControl> accessControl;
    private final BiFunction<SchemaTableName, ConnectorSplit, List<List<?>>> data;
    private final Function<SchemaTableName, Metrics> metrics;
    private final Function<SchemaTableName, Metrics> splitSourceMetrics;
    private final Function<SchemaTableName, Optional<ConnectorSplitSource>> splitSources;
    private final Set<Procedure> procedures;
    private final Set<TableProcedureMetadata> tableProcedures;
    private final Set<ConnectorTableFunction> tableFunctions;
    private final Optional<FunctionProvider> functionProvider;
    private final boolean allowMissingColumnsOnInsert;
    private final Supplier<List<PropertyMetadata<?>>> analyzeProperties;
    private final Supplier<List<PropertyMetadata<?>>> schemaProperties;
    private final Supplier<List<PropertyMetadata<?>>> tableProperties;
    private final Supplier<List<PropertyMetadata<?>>> columnProperties;
    private final Function<ConnectorTableFunctionHandle, ConnectorSplitSource> tableFunctionSplitsSources;
    private final OptionalInt maxWriterTasks;
    private final BiFunction<ConnectorSession, ConnectorTableExecuteHandle, Optional<ConnectorTableLayout>> getLayoutForTableExecute;
    private final WriterScalingOptions writerScalingOptions;
    private final Supplier<Set<ConnectorCapabilities>> capabilities;
    private final boolean allowSplittingReadIntoMultipleSubQueries;
    private final boolean concurrentMetadata;
    private final boolean singleStatementWritesOnly;
    private final Supplier<ConnectorTransactionHandle> beginTransaction;
    private final Consumer<ConnectorTransactionHandle> commit;
    private final Consumer<ConnectorTransactionHandle> rollback;
    private final MockConnectorFactory.CreateTable createTable;

    MockConnector(
            List<PropertyMetadata<?>> sessionProperties,
            Function<ConnectorMetadata, ConnectorMetadata> metadataWrapper,
            Consumer<ConnectorSession> cleanupQuery,
            Function<ConnectorSession, List<String>> listSchemaNames,
            BiFunction<ConnectorSession, String, List<String>> listTables,
            Optional<BiFunction<ConnectorSession, SchemaTablePrefix, Iterator<TableColumnsMetadata>>> streamTableColumns,
            Optional<MockConnectorFactory.StreamRelationColumns> streamRelationColumns,
            BiFunction<ConnectorSession, SchemaTablePrefix, Map<SchemaTableName, ConnectorViewDefinition>> getViews,
            Supplier<List<PropertyMetadata<?>>> getViewProperties,
            Supplier<List<PropertyMetadata<?>>> getMaterializedViewProperties,
            BiFunction<ConnectorSession, SchemaTablePrefix, Map<SchemaTableName, ConnectorMaterializedViewDefinition>> getMaterializedViews,
            BiFunction<ConnectorSession, SchemaTableName, MaterializedViewFreshness> getMaterializedViewFreshness,
            BiFunction<ConnectorSession, SchemaTableName, ConnectorTableHandle> getTableHandle,
            BiFunction<ConnectorSession, ConnectorTableHandle, Optional<ConnectorTableCredentials>> getTableCredentials,
            BiConsumer<SchemaTableName, List<ReferencingView>> getTableHandleObserver,
            BiConsumer<SchemaTableName, List<ReferencingView>> getViewObserver,
            boolean managesViewSecurity,
            Consumer<ConnectorSession> sessionObserver,
            Function<SchemaTableName, List<ColumnMetadata>> getColumns,
            Function<SchemaTableName, Optional<String>> getComment,
            Optional<Function<SchemaTableName, List<MockConnectorColumnHandle>>> getColumnHandles,
            Function<SchemaTableName, TableStatistics> getTableStatistics,
            Function<SchemaTableName, List<String>> checkConstraints,
            ApplyProjection applyProjection,
            ApplyAggregation applyAggregation,
            ApplyJoin applyJoin,
            ApplyTopN applyTopN,
            ApplyFilter applyFilter,
            ApplyTableFunction applyTableFunction,
            ApplyTableScanRedirect applyTableScanRedirect,
            BiFunction<ConnectorSession, SchemaTableName, Optional<CatalogSchemaTableName>> redirectTable,
            BiFunction<ConnectorSession, SchemaTableName, Optional<ConnectorTableLayout>> getInsertLayout,
            BiFunction<ConnectorSession, ConnectorTableMetadata, Optional<ConnectorTableLayout>> getNewTableLayout,
            BiFunction<ConnectorSession, Type, Optional<Type>> getSupportedType,
            BiFunction<ConnectorSession, ConnectorTableHandle, ConnectorTableProperties> getTableProperties,
            BiFunction<ConnectorSession, SchemaTablePrefix, List<GrantInfo>> listTablePrivileges,
            Collection<FunctionMetadata> functions,
            Collection<String> branches,
            ListRoleGrants roleGrants,
            Optional<Function<ConnectorSession, Set<String>>> listEnabledRoles,
            Optional<ConnectorNodePartitioningProvider> partitioningProvider,
            Optional<ConnectorAccessControl> accessControl,
            BiFunction<SchemaTableName, ConnectorSplit, List<List<?>>> data,
            Function<SchemaTableName, Metrics> metrics,
            Function<SchemaTableName, Metrics> splitSourceMetrics,
            Function<SchemaTableName, Optional<ConnectorSplitSource>> splitSources,
            Set<Procedure> procedures,
            Set<TableProcedureMetadata> tableProcedures,
            Set<ConnectorTableFunction> tableFunctions,
            Optional<FunctionProvider> functionProvider,
            boolean allowMissingColumnsOnInsert,
            Supplier<List<PropertyMetadata<?>>> analyzeProperties,
            Supplier<List<PropertyMetadata<?>>> schemaProperties,
            Supplier<List<PropertyMetadata<?>>> tableProperties,
            Supplier<List<PropertyMetadata<?>>> columnProperties,
            Function<ConnectorTableFunctionHandle, ConnectorSplitSource> tableFunctionSplitsSources,
            OptionalInt maxWriterTasks,
            BiFunction<ConnectorSession, ConnectorTableExecuteHandle, Optional<ConnectorTableLayout>> getLayoutForTableExecute,
            WriterScalingOptions writerScalingOptions,
            Supplier<Set<ConnectorCapabilities>> capabilities,
            boolean allowSplittingReadIntoMultipleSubQueries,
            boolean concurrentMetadata,
            boolean singleStatementWritesOnly,
            Supplier<ConnectorTransactionHandle> beginTransaction,
            Consumer<ConnectorTransactionHandle> commit,
            Consumer<ConnectorTransactionHandle> rollback,
            MockConnectorFactory.CreateTable createTable)
    {
        this.sessionProperties = ImmutableList.copyOf(requireNonNull(sessionProperties, "sessionProperties is null"));
        this.metadataWrapper = requireNonNull(metadataWrapper, "metadataWrapper is null");
        this.cleanupQuery = requireNonNull(cleanupQuery, "cleanupQuery is null");
        this.listSchemaNames = requireNonNull(listSchemaNames, "listSchemaNames is null");
        this.listTables = requireNonNull(listTables, "listTables is null");
        this.streamTableColumns = requireNonNull(streamTableColumns, "streamTableColumns is null");
        this.streamRelationColumns = requireNonNull(streamRelationColumns, "streamRelationColumns is null");
        this.getViews = requireNonNull(getViews, "getViews is null");
        this.getViewProperties = requireNonNull(getViewProperties, "getViewProperties is null");
        this.getMaterializedViewProperties = requireNonNull(getMaterializedViewProperties, "getMaterializedViewProperties is null");
        this.getMaterializedViews = requireNonNull(getMaterializedViews, "getMaterializedViews is null");
        this.getMaterializedViewFreshness = requireNonNull(getMaterializedViewFreshness, "getMaterializedViewFreshness is null");
        this.getTableHandle = requireNonNull(getTableHandle, "getTableHandle is null");
        this.getTableCredentials = requireNonNull(getTableCredentials, "getTableCredentials is null");
        this.getTableHandleObserver = requireNonNull(getTableHandleObserver, "getTableHandleObserver is null");
        this.getViewObserver = requireNonNull(getViewObserver, "getViewObserver is null");
        this.managesViewSecurity = managesViewSecurity;
        this.sessionObserver = requireNonNull(sessionObserver, "sessionObserver is null");
        this.getColumns = requireNonNull(getColumns, "getColumns is null");
        this.getComment = requireNonNull(getComment, "getComment is null");
        this.getColumnHandles = requireNonNull(getColumnHandles, "getColumnHandles is null");
        this.getTableStatistics = requireNonNull(getTableStatistics, "getTableStatistics is null");
        this.checkConstraints = requireNonNull(checkConstraints, "checkConstraints is null");
        this.applyProjection = requireNonNull(applyProjection, "applyProjection is null");
        this.applyAggregation = requireNonNull(applyAggregation, "applyAggregation is null");
        this.applyJoin = requireNonNull(applyJoin, "applyJoin is null");
        this.applyTopN = requireNonNull(applyTopN, "applyTopN is null");
        this.applyFilter = requireNonNull(applyFilter, "applyFilter is null");
        this.applyTableFunction = requireNonNull(applyTableFunction, "applyTableFunction is null");
        this.applyTableScanRedirect = requireNonNull(applyTableScanRedirect, "applyTableScanRedirection is null");
        this.redirectTable = requireNonNull(redirectTable, "redirectTable is null");
        this.getInsertLayout = requireNonNull(getInsertLayout, "getInsertLayout is null");
        this.getNewTableLayout = requireNonNull(getNewTableLayout, "getNewTableLayout is null");
        this.getSupportedType = requireNonNull(getSupportedType, "getSupportedType is null");
        this.getTableProperties = requireNonNull(getTableProperties, "getTableProperties is null");
        this.listTablePrivileges = requireNonNull(listTablePrivileges, "listTablePrivileges is null");
        this.functions = ImmutableList.copyOf(functions);
        this.branches = ImmutableList.copyOf(branches);
        this.roleGrants = requireNonNull(roleGrants, "roleGrants is null");
        this.listEnabledRoles = requireNonNull(listEnabledRoles, "listEnabledRoles is null");
        this.partitioningProvider = requireNonNull(partitioningProvider, "partitioningProvider is null");
        this.accessControl = requireNonNull(accessControl, "accessControl is null");
        this.data = requireNonNull(data, "data is null");
        this.metrics = requireNonNull(metrics, "metrics is null");
        this.splitSourceMetrics = requireNonNull(splitSourceMetrics, "splitSourceMetrics is null");
        this.splitSources = requireNonNull(splitSources, "splitSources is null");
        this.procedures = requireNonNull(procedures, "procedures is null");
        this.tableProcedures = requireNonNull(tableProcedures, "tableProcedures is null");
        this.tableFunctions = requireNonNull(tableFunctions, "tableFunctions is null");
        this.functionProvider = requireNonNull(functionProvider, "functionProvider is null");
        this.allowMissingColumnsOnInsert = allowMissingColumnsOnInsert;
        this.analyzeProperties = requireNonNull(analyzeProperties, "analyzeProperties is null");
        this.schemaProperties = requireNonNull(schemaProperties, "schemaProperties is null");
        this.tableProperties = requireNonNull(tableProperties, "tableProperties is null");
        this.columnProperties = requireNonNull(columnProperties, "columnProperties is null");
        this.tableFunctionSplitsSources = requireNonNull(tableFunctionSplitsSources, "tableFunctionSplitsSources is null");
        this.maxWriterTasks = requireNonNull(maxWriterTasks, "maxWriterTasks is null");
        this.getLayoutForTableExecute = requireNonNull(getLayoutForTableExecute, "getLayoutForTableExecute is null");
        this.writerScalingOptions = requireNonNull(writerScalingOptions, "writerScalingOptions is null");
        this.capabilities = requireNonNull(capabilities, "capabilities is null");
        this.allowSplittingReadIntoMultipleSubQueries = allowSplittingReadIntoMultipleSubQueries;
        this.concurrentMetadata = concurrentMetadata;
        this.singleStatementWritesOnly = singleStatementWritesOnly;
        this.beginTransaction = requireNonNull(beginTransaction, "beginTransaction is null");
        this.commit = requireNonNull(commit, "commit is null");
        this.rollback = requireNonNull(rollback, "rollback is null");
        this.createTable = requireNonNull(createTable, "createTable is null");
    }

    @Override
    public List<PropertyMetadata<?>> getSessionProperties()
    {
        return sessionProperties;
    }

    @Override
    public boolean isSingleStatementWritesOnly()
    {
        return singleStatementWritesOnly;
    }

    @Override
    public ConnectorTransactionHandle beginTransaction(IsolationLevel isolationLevel, boolean readOnly, boolean autoCommit)
    {
        return beginTransaction.get();
    }

    @Override
    public void commit(ConnectorTransactionHandle transactionHandle)
    {
        commit.accept(transactionHandle);
    }

    @Override
    public void rollback(ConnectorTransactionHandle transactionHandle)
    {
        rollback.accept(transactionHandle);
    }

    @Override
    public ConnectorMetadata getMetadata(ConnectorSession session, ConnectorTransactionHandle transaction)
    {
        return metadataWrapper.apply(new MockConnectorMetadata(transaction));
    }

    @Override
    public ConnectorPageSourceProvider getPageSourceProvider()
    {
        return new MockConnectorPageSourceProvider();
    }

    @Override
    public ConnectorPageSinkProvider getPageSinkProvider()
    {
        return new MockPageSinkProvider();
    }

    @Override
    public ConnectorSplitManager getSplitManager()
    {
        return new ConnectorSplitManager()
        {
            @Override
            public ConnectorSplitSource getSplits(
                    ConnectorTransactionHandle transaction,
                    ConnectorSession session,
                    ConnectorTableHandle table,
                    Set<ColumnHandle> dynamicFilterColumns,
                    Constraint constraint)
            {
                SchemaTableName tableName = ((MockConnectorTableHandle) table).getTableName();
                Optional<ConnectorSplitSource> splitSource = splitSources.apply(tableName);
                if (splitSource.isPresent()) {
                    return splitSource.get();
                }
                return new FixedSplitSource(MOCK_CONNECTOR_SPLIT)
                {
                    @Override
                    public Metrics getMetrics()
                    {
                        return splitSourceMetrics.apply(tableName);
                    }
                };
            }

            @Override
            public ConnectorSplitSource getSplits(ConnectorTransactionHandle transaction, ConnectorSession session, ConnectorTableFunctionHandle functionHandle)
            {
                ConnectorSplitSource splits = tableFunctionSplitsSources.apply(functionHandle);
                return requireNonNull(splits, "missing ConnectorSplitSource for table function handle " + functionHandle.getClass().getSimpleName());
            }
        };
    }

    @Override
    public ConnectorNodePartitioningProvider getNodePartitioningProvider()
    {
        return partitioningProvider.orElseThrow(UnsupportedOperationException::new);
    }

    @Override
    public ConnectorAccessControl getAccessControl()
    {
        return accessControl.orElseThrow(UnsupportedOperationException::new);
    }

    @Override
    public void shutdown() {}

    @Override
    public Set<Procedure> getProcedures()
    {
        return procedures;
    }

    @Override
    public Set<TableProcedureMetadata> getTableProcedures()
    {
        return tableProcedures;
    }

    @Override
    public Set<ConnectorTableFunction> getTableFunctions()
    {
        return tableFunctions;
    }

    @Override
    public Optional<FunctionProvider> getFunctionProvider()
    {
        return functionProvider;
    }

    @Override
    public List<PropertyMetadata<?>> getSchemaProperties()
    {
        return schemaProperties.get();
    }

    @Override
    public List<PropertyMetadata<?>> getAnalyzeProperties()
    {
        return analyzeProperties.get();
    }

    @Override
    public List<PropertyMetadata<?>> getTableProperties()
    {
        return tableProperties.get();
    }

    @Override
    public List<PropertyMetadata<?>> getViewProperties()
    {
        return getViewProperties.get();
    }

    @Override
    public List<PropertyMetadata<?>> getMaterializedViewProperties()
    {
        return getMaterializedViewProperties.get();
    }

    @Override
    public List<PropertyMetadata<?>> getColumnProperties()
    {
        return columnProperties.get();
    }

    @Override
    public Set<ConnectorCapabilities> getCapabilities()
    {
        return capabilities.get();
    }

    private class MockConnectorMetadata
            implements ConnectorMetadata
    {
        private final ConnectorTransactionHandle transaction;

        private MockConnectorMetadata(ConnectorTransactionHandle transaction)
        {
            this.transaction = requireNonNull(transaction, "transaction is null");
        }

        @Override
        public boolean schemaExists(ConnectorSession session, String schemaName)
        {
            return listSchemaNames.apply(session).contains(schemaName);
        }

        @Override
        public Optional<ProjectionApplicationResult<ConnectorTableHandle>> applyProjection(
                ConnectorSession session,
                ConnectorTableHandle handle,
                List<ConnectorExpression> projections,
                Map<String, ColumnHandle> assignments)
        {
            return applyProjection.apply(session, handle, projections, assignments);
        }

        @Override
        public Optional<AggregationApplicationResult<ConnectorTableHandle>> applyAggregation(
                ConnectorSession session,
                ConnectorTableHandle handle,
                List<AggregateFunction> aggregates,
                Map<String, ColumnHandle> assignments,
                List<List<ColumnHandle>> groupingSets)
        {
            return applyAggregation.apply(session, handle, aggregates, assignments, groupingSets);
        }

        @Override
        public Optional<JoinApplicationResult<ConnectorTableHandle>> applyJoin(
                ConnectorSession session,
                JoinType joinType,
                ConnectorTableHandle left,
                ConnectorTableHandle right,
                ConnectorExpression joinCondition,
                Map<String, ColumnHandle> leftAssignments,
                Map<String, ColumnHandle> rightAssignments,
                JoinStatistics statistics)
        {
            return applyJoin.apply(session, joinType, left, right, joinCondition, leftAssignments, rightAssignments, statistics);
        }

        @Override
        public Optional<TopNApplicationResult<ConnectorTableHandle>> applyTopN(
                ConnectorSession session,
                ConnectorTableHandle handle,
                long topNCount,
                List<SortItem> sortItems,
                Map<String, ColumnHandle> assignments)
        {
            return applyTopN.apply(session, handle, topNCount, sortItems, assignments);
        }

        @Override
        public Optional<ConstraintApplicationResult<ConnectorTableHandle>> applyFilter(ConnectorSession session, ConnectorTableHandle handle, Constraint constraint)
        {
            return applyFilter.apply(session, handle, constraint);
        }

        @Override
        public Optional<TableFunctionApplicationResult<ConnectorTableHandle>> applyTableFunction(ConnectorSession session, ConnectorTableFunctionHandle handle)
        {
            return applyTableFunction.apply(session, handle);
        }

        @Override
        public Optional<TableScanRedirectApplicationResult> applyTableScanRedirect(ConnectorSession session, ConnectorTableHandle tableHandle)
        {
            return applyTableScanRedirect.apply(session, tableHandle);
        }

        @Override
        public Optional<CatalogSchemaTableName> redirectTable(ConnectorSession session, SchemaTableName schemaTableName)
        {
            return redirectTable.apply(session, schemaTableName);
        }

        @Override
        public List<String> listSchemaNames(ConnectorSession session)
        {
            return listSchemaNames.apply(session);
        }

        @Override
        public void createSchema(ConnectorSession session, String schemaName, Map<String, Object> properties, TrinoPrincipal owner) {}

        @Override
        public void renameSchema(ConnectorSession session, String source, String target) {}

        @Override
        public void setSchemaAuthorization(ConnectorSession session, String schemaName, TrinoPrincipal principal) {}

        @Override
        public void dropSchema(ConnectorSession session, String schemaName, boolean cascade) {}

        @Override
        public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName tableName, Optional<ConnectorTableVersion> startVersion, Optional<ConnectorTableVersion> endVersion, List<ReferencingView> referencingViews)
        {
            sessionObserver.accept(session);
            getTableHandleObserver.accept(tableName, referencingViews);
            return getTableHandle(session, tableName, startVersion, endVersion);
        }

        @Override
        public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName tableName, Optional<ConnectorTableVersion> startVersion, Optional<ConnectorTableVersion> endVersion)
        {
            if (startVersion.isPresent() || (branches.isEmpty() && endVersion.isPresent())) {
                throw new TrinoException(NOT_SUPPORTED, "This connector does not support versioned tables");
            }

            return getTableHandle.apply(session, tableName);
        }

        @Override
        public Optional<ConnectorTableCredentials> getTableCredentials(ConnectorSession session, ConnectorTableHandle tableHandle)
        {
            return getTableCredentials.apply(session, tableHandle);
        }

        @Override
        public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle tableHandle)
        {
            sessionObserver.accept(session);
            MockConnectorTableHandle table = (MockConnectorTableHandle) tableHandle;
            return new ConnectorTableMetadata(
                    table.getTableName(),
                    getColumns.apply(table.getTableName()),
                    ImmutableMap.of(),
                    getComment.apply(table.getTableName()),
                    checkConstraints.apply(table.getTableName()));
        }

        @Override
        public TableStatistics getTableStatistics(ConnectorSession session, ConnectorTableHandle tableHandle)
        {
            sessionObserver.accept(session);
            MockConnectorTableHandle table = (MockConnectorTableHandle) tableHandle;
            return getTableStatistics.apply(table.getTableName());
        }

        @Override
        public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schemaName)
        {
            if (schemaName.isPresent()) {
                String schema = schemaName.get();
                return listTables.apply(session, schema).stream()
                        .map(tableName -> new SchemaTableName(schema, tableName))
                        .collect(toImmutableList());
            }
            ImmutableList.Builder<SchemaTableName> tableNames = ImmutableList.builder();
            for (String schema : listSchemaNames(session)) {
                tableNames.addAll(listTables.apply(session, schema).stream()
                        .map(tableName -> new SchemaTableName(schema, tableName))
                        .collect(toImmutableList()));
            }
            return tableNames.build();
        }

        @Override
        public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session, ConnectorTableHandle tableHandle)
        {
            sessionObserver.accept(session);
            MockConnectorTableHandle table = (MockConnectorTableHandle) tableHandle;
            if (getColumnHandles.isPresent()) {
                return getColumnHandles.get().apply(table.getTableName()).stream()
                        .collect(toImmutableMap(MockConnectorColumnHandle::name, handle -> handle));
            }
            return getColumns.apply(table.getTableName()).stream()
                    .collect(toImmutableMap(ColumnMetadata::getName, column -> new MockConnectorColumnHandle(column.getName(), column.getType())));
        }

        @Override
        public ColumnMetadata getColumnMetadata(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle columnHandle)
        {
            MockConnectorColumnHandle mockColumnHandle = (MockConnectorColumnHandle) columnHandle;
            return new ColumnMetadata(mockColumnHandle.name(), mockColumnHandle.type());
        }

        @Override
        public Map<SchemaTableName, List<ColumnMetadata>> listTableColumns(ConnectorSession session, SchemaTablePrefix prefix)
        {
            throw new UnsupportedOperationException("The deprecated listTableColumns is not supported because streamTableColumns is implemented instead");
        }

        @Override
        public Iterator<TableColumnsMetadata> streamTableColumns(ConnectorSession session, SchemaTablePrefix prefix)
        {
            if (streamTableColumns.isPresent()) {
                return streamTableColumns.get().apply(session, prefix);
            }

            return listTables(session, prefix.getSchema()).stream()
                    .filter(prefix::matches)
                    .map(name -> TableColumnsMetadata.forTable(name, getColumns.apply(name)))
                    .iterator();
        }

        @Override
        public Iterator<RelationColumnsMetadata> streamRelationColumns(ConnectorSession session, Optional<String> schemaName, UnaryOperator<Set<SchemaTableName>> relationFilter)
        {
            if (streamRelationColumns.isPresent()) {
                return streamRelationColumns.get().apply(session, schemaName, relationFilter);
            }
            return ConnectorMetadata.super.streamRelationColumns(session, schemaName, relationFilter);
        }

        @Override
        public void createTable(ConnectorSession session, ConnectorTableMetadata tableMetadata, SaveMode saveMode)
        {
            createTable.apply(session, transaction, tableMetadata, saveMode);
        }

        @Override
        public void dropTable(ConnectorSession session, ConnectorTableHandle tableHandle) {}

        @Override
        public void renameTable(ConnectorSession session, ConnectorTableHandle tableHandle, SchemaTableName newTableName) {}

        @Override
        public void setTableProperties(ConnectorSession session, ConnectorTableHandle tableHandle, Map<String, Optional<Object>> properties) {}

        @Override
        public void setTableComment(ConnectorSession session, ConnectorTableHandle tableHandle, Optional<String> comment) {}

        @Override
        public void setViewComment(ConnectorSession session, SchemaTableName viewName, Optional<String> comment) {}

        @Override
        public void setViewColumnComment(ConnectorSession session, SchemaTableName viewName, String columnName, Optional<String> comment) {}

        @Override
        public void setColumnComment(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle column, Optional<String> comment) {}

        @Override
        public void addColumn(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnMetadata column, ColumnPosition position) {}

        @Override
        public void setDefaultValue(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle column, String defaultValue)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void dropDefaultValue(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle columnHandle)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void setColumnType(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle column, Type type) {}

        @Override
        public void setFieldType(ConnectorSession session, ConnectorTableHandle tableHandle, List<String> fieldPath, Type type)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void dropNotNullConstraint(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle column)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void setTableAuthorization(ConnectorSession session, SchemaTableName tableName, TrinoPrincipal principal) {}

        @Override
        public void renameColumn(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle source, String target) {}

        @Override
        public void renameField(ConnectorSession session, ConnectorTableHandle tableHandle, List<String> fieldPath, String target)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void dropColumn(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle column) {}

        @Override
        public void createView(ConnectorSession session, SchemaTableName viewName, ConnectorViewDefinition definition, Map<String, Object> viewProperties, SaveMode saveMode) {}

        @Override
        public void renameView(ConnectorSession session, SchemaTableName source, SchemaTableName target) {}

        @Override
        public void setViewAuthorization(ConnectorSession session, SchemaTableName viewName, TrinoPrincipal principal) {}

        @Override
        public void setMaterializedViewAuthorization(ConnectorSession session, SchemaTableName viewName, TrinoPrincipal principal) {}

        @Override
        public void dropView(ConnectorSession session, SchemaTableName viewName) {}

        @Override
        public void createMaterializedView(
                ConnectorSession session,
                SchemaTableName viewName,
                ConnectorMaterializedViewDefinition definition,
                Map<String, Object> properties,
                boolean replace,
                boolean ignoreExisting)
        {}

        @Override
        public List<SchemaTableName> listMaterializedViews(ConnectorSession session, Optional<String> schemaName)
        {
            return ImmutableList.copyOf(getMaterializedViews.apply(session, schemaName.map(SchemaTablePrefix::new).orElseGet(SchemaTablePrefix::new))
                    .keySet());
        }

        @Override
        public Optional<ConnectorMaterializedViewDefinition> getMaterializedView(ConnectorSession session, SchemaTableName viewName)
        {
            return Optional.ofNullable(getMaterializedViews.apply(session, viewName.toSchemaTablePrefix()).get(viewName));
        }

        @Override
        public Map<String, Object> getMaterializedViewProperties(ConnectorSession session, SchemaTableName viewName, ConnectorMaterializedViewDefinition materializedViewDefinition)
        {
            return ImmutableMap.of();
        }

        @Override
        public MaterializedViewFreshness getMaterializedViewFreshness(ConnectorSession session, SchemaTableName viewName, boolean considerGracePeriod)
        {
            return getMaterializedViewFreshness.apply(session, viewName);
        }

        @Override
        public void renameMaterializedView(ConnectorSession session, SchemaTableName source, SchemaTableName target) {}

        @Override
        public ConnectorInsertTableHandle beginRefreshMaterializedView(ConnectorSession session, ConnectorTableHandle tableHandle, List<ConnectorTableHandle> sourceTableHandles, boolean hasForeignSourceTables, RetryMode retryMode, RefreshType refreshType)
        {
            return new MockConnectorInsertTableHandle(((MockConnectorTableHandle) tableHandle).getTableName());
        }

        @Override
        public Optional<ConnectorOutputMetadata> finishRefreshMaterializedView(ConnectorSession session, ConnectorTableHandle tableHandle, ConnectorInsertTableHandle insertHandle, Collection<Slice> fragments, Collection<ComputedStatistics> computedStatistics, List<ConnectorTableHandle> sourceTableHandles, boolean hasForeignSourceTables, boolean hasSourceTableFunctions, boolean hasNonDeterministicFunctions)
        {
            return Optional.empty();
        }

        @Override
        public void dropMaterializedView(ConnectorSession session, SchemaTableName viewName) {}

        @Override
        public void setMaterializedViewProperties(ConnectorSession session, SchemaTableName viewName, Map<String, Optional<Object>> properties) {}

        @Override
        public void setMaterializedViewComment(ConnectorSession session, SchemaTableName viewName, Optional<String> comment) {}

        @Override
        public Map<SchemaTableName, ConnectorViewDefinition> getViews(ConnectorSession session, Optional<String> schemaName)
        {
            return getViews.apply(session, schemaName.map(SchemaTablePrefix::new).orElseGet(SchemaTablePrefix::new));
        }

        @Override
        public boolean managesViewSecurity()
        {
            return managesViewSecurity;
        }

        @Override
        public Optional<ConnectorViewDefinition> getView(ConnectorSession session, SchemaTableName viewName, List<ReferencingView> referencingViews)
        {
            sessionObserver.accept(session);
            getViewObserver.accept(viewName, referencingViews);
            return getView(session, viewName);
        }

        @Override
        public Optional<ConnectorViewDefinition> getView(ConnectorSession session, SchemaTableName viewName)
        {
            return Optional.ofNullable(getViews.apply(session, viewName.toSchemaTablePrefix()).get(viewName));
        }

        @Override
        public Map<String, Object> getViewProperties(ConnectorSession session, SchemaTableName viewName)
        {
            return getViewProperties.get().stream()
                    .collect(toImmutableMap(PropertyMetadata::getName, PropertyMetadata::getDefaultValue));
        }

        @Override
        public ConnectorInsertTableHandle beginInsert(ConnectorSession session, ConnectorTableHandle tableHandle, List<ColumnHandle> columns, RetryMode retryMode)
        {
            return new MockConnectorInsertTableHandle(((MockConnectorTableHandle) tableHandle).getTableName());
        }

        @Override
        public boolean supportsMissingColumnsOnInsert()
        {
            return allowMissingColumnsOnInsert;
        }

        @Override
        public Optional<ConnectorOutputMetadata> finishInsert(
                ConnectorSession session,
                ConnectorInsertTableHandle insertHandle,
                List<ConnectorTableHandle> sourceTableHandles,
                Collection<Slice> fragments,
                Collection<ComputedStatistics> computedStatistics)
        {
            return Optional.empty();
        }

        @Override
        public Optional<ConnectorTableLayout> getInsertLayout(ConnectorSession session, ConnectorTableHandle tableHandle)
        {
            MockConnectorTableHandle table = (MockConnectorTableHandle) tableHandle;
            return getInsertLayout.apply(session, table.getTableName());
        }

        @Override
        public Optional<ConnectorTableLayout> getLayoutForTableExecute(ConnectorSession session, ConnectorTableExecuteHandle tableExecuteHandle)
        {
            return getLayoutForTableExecute.apply(session, tableExecuteHandle);
        }

        @Override
        public ConnectorOutputTableHandle beginCreateTable(ConnectorSession session, ConnectorTableMetadata tableMetadata, Optional<ConnectorTableLayout> layout, RetryMode retryMode, boolean replace)
        {
            return new MockConnectorOutputTableHandle(tableMetadata.getTable());
        }

        @Override
        public Optional<ConnectorOutputMetadata> finishCreateTable(ConnectorSession session, ConnectorOutputTableHandle tableHandle, Collection<Slice> fragments, Collection<ComputedStatistics> computedStatistics)
        {
            return Optional.empty();
        }

        @Override
        public Optional<ConnectorTableLayout> getNewTableLayout(ConnectorSession session, ConnectorTableMetadata tableMetadata)
        {
            return getNewTableLayout.apply(session, tableMetadata);
        }

        @Override
        public Optional<Type> getSupportedType(ConnectorSession session, Map<String, Object> tableProperties, Type type)
        {
            return getSupportedType.apply(session, type);
        }

        @Override
        public RowChangeParadigm getRowChangeParadigm(ConnectorSession session, ConnectorTableHandle tableHandle)
        {
            return DELETE_ROW_AND_INSERT_ROW;
        }

        @Override
        public ColumnHandle getMergeRowIdColumnHandle(ConnectorSession session, ConnectorTableHandle tableHandle)
        {
            return new MockConnectorColumnHandle(MERGE_ROW_ID, BIGINT);
        }

        @Override
        public ConnectorMergeTableHandle beginMerge(ConnectorSession session, ConnectorTableHandle tableHandle, Map<Integer, Collection<ColumnHandle>> updateCaseColumns, RetryMode retryMode)
        {
            return new MockConnectorMergeTableHandle((MockConnectorTableHandle) tableHandle);
        }

        @Override
        public Optional<ConnectorOutputMetadata> finishMerge(ConnectorSession session, ConnectorMergeTableHandle mergeTableHandle, List<ConnectorTableHandle> sourceTableHandles, Collection<Slice> fragments, Collection<ComputedStatistics> computedStatistics)
        {
            return Optional.empty();
        }

        @Override
        public ConnectorTableProperties getTableProperties(ConnectorSession session, ConnectorTableHandle table)
        {
            return getTableProperties.apply(session, table);
        }

        @Override
        public Optional<ConnectorTableExecuteHandle> getTableHandleForExecute(ConnectorSession session, ConnectorAccessControl accessControl, ConnectorTableHandle tableHandle, String procedureName, Map<String, Object> executeProperties, RetryMode retryMode)
        {
            MockConnectorTableHandle connectorTableHandle = (MockConnectorTableHandle) tableHandle;
            return Optional.of(new MockConnectorTableExecuteHandle(0, connectorTableHandle.getTableName()));
        }

        @Override
        public Map<String, Long> executeTableExecute(ConnectorSession session, ConnectorTableExecuteHandle tableExecuteHandle)
        {
            return ImmutableMap.of();
        }

        @Override
        public Map<String, Long> finishTableExecute(ConnectorSession session, ConnectorTableExecuteHandle tableExecuteHandle, Collection<Slice> fragments, List<Object> tableExecuteState)
        {
            return ImmutableMap.of();
        }

        @Override
        public Collection<FunctionMetadata> listFunctions(ConnectorSession session, String schemaName)
        {
            return functions;
        }

        @Override
        public Collection<FunctionMetadata> getFunctions(ConnectorSession session, SchemaFunctionName name)
        {
            // assume that functions are in every schema
            return functions.stream()
                    .filter(function -> function.getNames().contains(name.functionName()))
                    .collect(toImmutableList());
        }

        @Override
        public FunctionMetadata getFunctionMetadata(ConnectorSession session, FunctionId functionId)
        {
            return functions.stream()
                    .filter(function -> function.getFunctionId().equals(functionId))
                    .findFirst()
                    .orElseThrow(() -> new IllegalArgumentException("Function not found: " + functionId));
        }

        @Override
        public FunctionDependencyDeclaration getFunctionDependencies(ConnectorSession session, FunctionId functionId, BoundSignature boundSignature)
        {
            return NO_DEPENDENCIES;
        }

        @Override
        public Set<String> listRoles(ConnectorSession session)
        {
            return roleGrants.apply(session, Optional.empty(), Optional.empty(), OptionalLong.empty()).stream().map(RoleGrant::getRoleName).collect(toImmutableSet());
        }

        @Override
        public Collection<String> listBranches(ConnectorSession session, SchemaTableName tableName)
        {
            return branches;
        }

        @Override
        public Set<RoleGrant> listRoleGrants(ConnectorSession session, TrinoPrincipal principal)
        {
            return roleGrants.apply(session, Optional.empty(), Optional.empty(), OptionalLong.empty())
                    .stream()
                    .filter(grant -> grant.getGrantee().equals(principal))
                    .collect(toImmutableSet());
        }

        @Override
        public Set<RoleGrant> listApplicableRoles(ConnectorSession session, TrinoPrincipal principal)
        {
            return listRoleGrants(session, principal);
        }

        @Override
        public Set<String> listEnabledRoles(ConnectorSession session)
        {
            return listEnabledRoles
                    .map(function -> function.apply(session))
                    .orElseGet(() -> listRoles(session));
        }

        @Override
        public List<GrantInfo> listTablePrivileges(ConnectorSession session, SchemaTablePrefix prefix)
        {
            return listTablePrivileges.apply(session, prefix);
        }

        @Override
        public void grantSchemaPrivileges(ConnectorSession session, String schemaName, Set<Privilege> privileges, TrinoPrincipal grantee, boolean grantOption)
        {
            getMockAccessControl().grantSchemaPrivileges(schemaName, privileges, grantee, grantOption);
        }

        @Override
        public void revokeSchemaPrivileges(ConnectorSession session, String schemaName, Set<Privilege> privileges, TrinoPrincipal revokee, boolean grantOption)
        {
            getMockAccessControl().revokeSchemaPrivileges(schemaName, privileges, revokee, grantOption);
        }

        @Override
        public void grantTablePrivileges(ConnectorSession session, SchemaTableName tableName, Set<Privilege> privileges, TrinoPrincipal grantee, boolean grantOption)
        {
            getMockAccessControl().grantTablePrivileges(tableName, privileges, grantee, grantOption);
        }

        @Override
        public void revokeTablePrivileges(ConnectorSession session, SchemaTableName tableName, Set<Privilege> privileges, TrinoPrincipal revokee, boolean grantOption)
        {
            getMockAccessControl().revokeTablePrivileges(tableName, privileges, revokee, grantOption);
        }

        @Override
        public OptionalInt getMaxWriterTasks(ConnectorSession session)
        {
            return maxWriterTasks;
        }

        @Override
        public boolean allowSplittingReadIntoMultipleSubQueries(ConnectorSession session, ConnectorTableHandle tableHandle)
        {
            return allowSplittingReadIntoMultipleSubQueries;
        }

        @Override
        public Optional<ConcurrentConnectorMetadata> getConcurrentMetadata()
        {
            if (!concurrentMetadata) {
                return Optional.empty();
            }
            return Optional.of(new ConcurrentConnectorMetadata()
            {
                @Override
                public Optional<ConnectorMaterializedViewDefinition> getMaterializedView(ConnectorSession session, SchemaTableName viewName)
                {
                    return MockConnectorMetadata.this.getMaterializedView(session, viewName);
                }

                @Override
                public Optional<CatalogSchemaTableName> redirectTable(ConnectorSession session, SchemaTableName tableName)
                {
                    return MockConnectorMetadata.this.redirectTable(session, tableName);
                }

                @Override
                public Optional<ConnectorViewDefinition> getView(ConnectorSession session, SchemaTableName viewName)
                {
                    return MockConnectorMetadata.this.getView(session, viewName);
                }

                @Override
                public Optional<ConnectorViewDefinition> getView(ConnectorSession session, SchemaTableName viewName, List<ReferencingView> referencingViews)
                {
                    return MockConnectorMetadata.this.getView(session, viewName, referencingViews);
                }

                @Override
                public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName tableName, Optional<ConnectorTableVersion> startVersion, Optional<ConnectorTableVersion> endVersion)
                {
                    return MockConnectorMetadata.this.getTableHandle(session, tableName, startVersion, endVersion);
                }

                @Override
                public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName tableName, Optional<ConnectorTableVersion> startVersion, Optional<ConnectorTableVersion> endVersion, List<ReferencingView> referencingViews)
                {
                    return MockConnectorMetadata.this.getTableHandle(session, tableName, startVersion, endVersion, referencingViews);
                }

                @Override
                public ConnectorTableSchema getTableSchema(ConnectorSession session, ConnectorTableHandle table)
                {
                    return MockConnectorMetadata.this.getTableSchema(session, table);
                }

                @Override
                public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session, ConnectorTableHandle tableHandle)
                {
                    return MockConnectorMetadata.this.getColumnHandles(session, tableHandle);
                }

                @Override
                public TableStatistics getTableStatistics(ConnectorSession session, ConnectorTableHandle tableHandle)
                {
                    return MockConnectorMetadata.this.getTableStatistics(session, tableHandle);
                }
            });
        }

        @Override
        public BeginTableExecuteResult<ConnectorTableExecuteHandle, ConnectorTableHandle> beginTableExecute(ConnectorSession session, ConnectorTableExecuteHandle tableExecuteHandle, ConnectorTableHandle updatedSourceTableHandle)
        {
            return new BeginTableExecuteResult<>(tableExecuteHandle, updatedSourceTableHandle);
        }

        @Override
        public WriterScalingOptions getNewTableWriterScalingOptions(ConnectorSession session, SchemaTableName tableName, Map<String, Object> tableProperties)
        {
            return writerScalingOptions;
        }

        @Override
        public WriterScalingOptions getInsertWriterScalingOptions(ConnectorSession session, ConnectorTableHandle tableHandle)
        {
            return writerScalingOptions;
        }

        private MockConnectorAccessControl getMockAccessControl()
        {
            return (MockConnectorAccessControl) getAccessControl();
        }

        @Override
        public void cleanupQuery(ConnectorSession session)
        {
            cleanupQuery.accept(session);
        }
    }

    private static class MockPageSinkProvider
            implements ConnectorPageSinkProvider
    {
        @Override
        public ConnectorPageSink createPageSink(
                ConnectorTransactionHandle transactionHandle,
                ConnectorSession session,
                ConnectorOutputTableHandle outputTableHandle,
                Optional<ConnectorTableCredentials> tableCredentials,
                ConnectorPageSinkId pageSinkId)
        {
            return new MockPageSink();
        }

        @Override
        public ConnectorPageSink createPageSink(
                ConnectorTransactionHandle transactionHandle,
                ConnectorSession session,
                ConnectorInsertTableHandle insertTableHandle,
                Optional<ConnectorTableCredentials> tableCredentials,
                ConnectorPageSinkId pageSinkId)
        {
            return new MockPageSink();
        }

        @Override
        public ConnectorMergeSink createMergeSink(
                ConnectorTransactionHandle transactionHandle,
                ConnectorSession session,
                ConnectorMergeTableHandle mergeHandle,
                Optional<ConnectorTableCredentials> tableCredentials,
                ConnectorPageSinkId pageSinkId,
                MemoryContext memoryContext)
        {
            return new MockPageSink();
        }
    }

    private static class MockPageSink
            implements ConnectorPageSink, ConnectorMergeSink
    {
        @Override
        public CompletableFuture<?> appendPage(Page page)
        {
            return NOT_BLOCKED;
        }

        @Override
        public void storeMergedRows(Page page) {}

        @Override
        public long getCompletedBytes()
        {
            return 0;
        }

        @Override
        public CompletableFuture<Collection<Slice>> finish()
        {
            return completedFuture(ImmutableList.of());
        }

        @Override
        public void abort() {}
    }

    private class MockConnectorPageSourceProvider
            implements ConnectorPageSourceProvider
    {
        @Override
        public ConnectorPageSource createPageSource(
                ConnectorTransactionHandle transaction,
                ConnectorSession session,
                ConnectorSplit split,
                ConnectorTableHandle table,
                Optional<ConnectorTableCredentials> tableCredentials,
                List<ColumnHandle> columns,
                DynamicFilter dynamicFilter,
                MemoryContext memoryContext)
        {
            MockConnectorTableHandle handle = (MockConnectorTableHandle) table;
            SchemaTableName tableName = handle.getTableName();
            List<MockConnectorColumnHandle> projection = columns.stream()
                    .map(MockConnectorColumnHandle.class::cast)
                    .collect(toImmutableList());
            List<Type> types = columns.stream()
                    .map(MockConnectorColumnHandle.class::cast)
                    .map(MockConnectorColumnHandle::type)
                    .collect(toImmutableList());
            Map<String, Integer> columnIndexes = getColumnIndexes(tableName);
            List<List<?>> records = data.apply(tableName, split).stream()
                    .map(record -> {
                        ImmutableList.Builder<Object> projectedRow = ImmutableList.builder();
                        for (MockConnectorColumnHandle column : projection) {
                            String columnName = column.name();
                            if (columnName.equals(DELETE_ROW_ID) || columnName.equals(UPDATE_ROW_ID) || columnName.equals(MERGE_ROW_ID)) {
                                projectedRow.add(0);
                                continue;
                            }
                            Integer index = columnIndexes.get(columnName);
                            requireNonNull(index, "index is null");
                            projectedRow.add(record.get(index));
                        }
                        return projectedRow.build();
                    })
                    .collect(toImmutableList());
            return new MockConnectorPageSource(new RecordPageSource(new InMemoryRecordSet(types, records), memoryContext), metrics.apply(tableName));
        }

        private Map<String, Integer> getColumnIndexes(SchemaTableName tableName)
        {
            ImmutableMap.Builder<String, Integer> columnIndexes = ImmutableMap.builder();
            List<ColumnMetadata> columnMetadata = getColumns.apply(tableName);
            for (int index = 0; index < columnMetadata.size(); index++) {
                columnIndexes.put(columnMetadata.get(index).getName(), index);
            }
            return columnIndexes.buildOrThrow();
        }
    }

    public enum MockConnectorSplit
            implements ConnectorSplit
    {
        MOCK_CONNECTOR_SPLIT;

        @Override
        public long getRetainedSizeInBytes()
        {
            return 0;
        }
    }

    public record MockConnectorTableExecuteHandle(int someFieldForSerializer, SchemaTableName schemaTableName)
            implements ConnectorTableExecuteHandle {}
}
