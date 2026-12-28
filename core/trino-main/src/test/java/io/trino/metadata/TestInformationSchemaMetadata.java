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
package io.trino.metadata;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.slice.Slices;
import io.trino.client.ClientCapabilities;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorPlugin;
import io.trino.connector.informationschema.InformationSchemaColumnHandle;
import io.trino.connector.informationschema.InformationSchemaMetadata;
import io.trino.connector.informationschema.InformationSchemaTableHandle;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorExpressionEvaluator;
import io.trino.spi.connector.ConnectorExpressionEvaluator.EvaluationResult;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorViewDefinition;
import io.trino.spi.connector.ConnectorViewDefinition.ViewColumn;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.expression.Call;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Variable;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.NullableValue;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.sql.planner.OptimizerConfig;
import io.trino.testing.QueryRunner;
import io.trino.testing.StandaloneQueryRunner;
import io.trino.transaction.TransactionId;
import io.trino.transaction.TransactionManager;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.planner.EngineExpressions.ENGINE_EXPRESSION_FUNCTION_NAME;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.util.Arrays.stream;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestInformationSchemaMetadata
{
    private static final int MAX_PREFIXES_COUNT = new OptimizerConfig().getMaxPrefetchedInformationSchemaPrefixes();
    private QueryRunner queryRunner;
    private TransactionManager transactionManager;
    private Metadata metadata;

    @BeforeAll
    public void setUp()
    {
        queryRunner = new StandaloneQueryRunner(TEST_SESSION);
        queryRunner.installPlugin(new MockConnectorPlugin(MockConnectorFactory.builder()
                .withListSchemaNames(_ -> ImmutableList.of("test_schema"))
                .withListTables((_, _) ->
                        ImmutableList.of("test_view", "another_table"))
                .withGetViews((_, _) -> {
                    ConnectorViewDefinition definition = new ConnectorViewDefinition(
                            "select 1",
                            Optional.of("test_catalog"),
                            Optional.of("test_schema"),
                            ImmutableList.of(new ViewColumn("test", BIGINT.getTypeId(), Optional.of("test column comment"))),
                            Optional.of("comment"),
                            Optional.empty(),
                            true,
                            ImmutableList.of());
                    SchemaTableName viewName = new SchemaTableName("test_schema", "test_view");
                    return ImmutableMap.of(viewName, definition);
                })
                .build()));
        queryRunner.createCatalog("test_catalog", "mock", ImmutableMap.of());
        transactionManager = queryRunner.getTransactionManager();
        metadata = queryRunner.getPlannerContext().getMetadata();
    }

    @AfterAll
    public void tearDown()
    {
        try {
            if (queryRunner != null) {
                queryRunner.close();
            }
        }
        finally {
            metadata = null;
            transactionManager = null;
            queryRunner = null;
        }
    }

    /**
     * Tests information schema predicate pushdown when both schema and table name are specified.
     */
    @Test
    public void testInformationSchemaPredicatePushdown()
    {
        TransactionId transactionId = transactionManager.beginTransaction(false);

        ImmutableMap.Builder<ColumnHandle, Domain> domains = ImmutableMap.builder();
        domains.put(new InformationSchemaColumnHandle("table_schema"), Domain.singleValue(VARCHAR, Slices.utf8Slice("test_schema")));
        domains.put(new InformationSchemaColumnHandle("table_name"), Domain.singleValue(VARCHAR, Slices.utf8Slice("test_view")));
        Constraint constraint = new Constraint(TupleDomain.withColumnDomains(domains.buildOrThrow()));

        ConnectorSession session = createNewSession(transactionId);
        ConnectorMetadata metadata = new InformationSchemaMetadata("test_catalog", this.metadata, MAX_PREFIXES_COUNT, ConnectorExpressionEvaluator.NO_OP);
        InformationSchemaTableHandle tableHandle = (InformationSchemaTableHandle)
                metadata.getTableHandle(session, new SchemaTableName("information_schema", "views"), Optional.empty(), Optional.empty());
        tableHandle = metadata.applyFilter(session, tableHandle, constraint)
                .map(ConstraintApplicationResult::getHandle)
                .map(InformationSchemaTableHandle.class::cast)
                .orElseThrow(AssertionError::new);
        assertThat(tableHandle.prefixes()).isEqualTo(ImmutableSet.of(new QualifiedTablePrefix("test_catalog", "test_schema", "test_view")));
    }

    @Test
    public void testInformationSchemaPredicatePushdownWithConstraintPredicate()
    {
        TransactionId transactionId = transactionManager.beginTransaction(false);
        Constraint constraint = new Constraint(TupleDomain.withColumnDomains(ImmutableMap.of(
                new InformationSchemaColumnHandle("table_schema"), Domain.singleValue(VARCHAR, Slices.utf8Slice("test_schema")),
                new InformationSchemaColumnHandle("table_name"), Domain.singleValue(VARCHAR, Slices.utf8Slice("test_view")))));

        ConnectorSession session = createNewSession(transactionId);
        ConnectorMetadata metadata = new InformationSchemaMetadata("test_catalog", this.metadata, MAX_PREFIXES_COUNT, ConnectorExpressionEvaluator.NO_OP);
        InformationSchemaTableHandle tableHandle = (InformationSchemaTableHandle)
                metadata.getTableHandle(session, new SchemaTableName("information_schema", "columns"), Optional.empty(), Optional.empty());
        tableHandle = metadata.applyFilter(session, tableHandle, constraint)
                .map(ConstraintApplicationResult::getHandle)
                .map(InformationSchemaTableHandle.class::cast)
                .orElseThrow(AssertionError::new);

        assertThat(tableHandle.prefixes()).isEqualTo(ImmutableSet.of(new QualifiedTablePrefix("test_catalog", "test_schema", "test_view")));
    }

    @Test
    public void testInformationSchemaPredicatePushdownWithoutSchemaPredicate()
    {
        TransactionId transactionId = transactionManager.beginTransaction(false);

        // predicate without schema predicates should cause schemas to be enumerated when table predicates are present
        ImmutableMap.Builder<ColumnHandle, Domain> domains = ImmutableMap.builder();
        domains.put(new InformationSchemaColumnHandle("table_name"), Domain.singleValue(VARCHAR, Slices.utf8Slice("test_view")));
        Constraint constraint = new Constraint(TupleDomain.withColumnDomains(domains.buildOrThrow()));

        ConnectorSession session = createNewSession(transactionId);
        ConnectorMetadata metadata = new InformationSchemaMetadata("test_catalog", this.metadata, MAX_PREFIXES_COUNT, ConnectorExpressionEvaluator.NO_OP);
        InformationSchemaTableHandle tableHandle = (InformationSchemaTableHandle)
                metadata.getTableHandle(session, new SchemaTableName("information_schema", "views"), Optional.empty(), Optional.empty());
        tableHandle = metadata.applyFilter(session, tableHandle, constraint)
                .map(ConstraintApplicationResult::getHandle)
                .map(InformationSchemaTableHandle.class::cast)
                .orElseThrow(AssertionError::new);
        // filter blindly applies filter to all visible schemas, so information_schema must be included
        assertThat(tableHandle.prefixes()).isEqualTo(ImmutableSet.of(
                new QualifiedTablePrefix("test_catalog", "test_schema", "test_view"),
                new QualifiedTablePrefix("test_catalog", "information_schema", "test_view")));
    }

    @Test
    public void testInformationSchemaPredicatePushdownWithoutTablePredicate()
    {
        TransactionId transactionId = transactionManager.beginTransaction(false);

        // predicate without table name predicates should not cause table level prefixes to be evaluated
        ImmutableMap.Builder<ColumnHandle, Domain> domains = ImmutableMap.builder();
        domains.put(new InformationSchemaColumnHandle("table_schema"), Domain.singleValue(VARCHAR, Slices.utf8Slice("test_schema")));
        Constraint constraint = new Constraint(TupleDomain.withColumnDomains(domains.buildOrThrow()));

        ConnectorSession session = createNewSession(transactionId);
        ConnectorMetadata metadata = new InformationSchemaMetadata("test_catalog", this.metadata, MAX_PREFIXES_COUNT, ConnectorExpressionEvaluator.NO_OP);
        InformationSchemaTableHandle tableHandle = (InformationSchemaTableHandle)
                metadata.getTableHandle(session, new SchemaTableName("information_schema", "views"), Optional.empty(), Optional.empty());
        tableHandle = metadata.applyFilter(session, tableHandle, constraint)
                .map(ConstraintApplicationResult::getHandle)
                .map(InformationSchemaTableHandle.class::cast)
                .orElseThrow(AssertionError::new);
        assertThat(tableHandle.prefixes()).isEqualTo(ImmutableSet.of(new QualifiedTablePrefix("test_catalog", "test_schema")));
    }

    @Test
    public void testInformationSchemaPredicatePushdownWithConstraintPredicateOnViewsTable()
    {
        TransactionId transactionId = transactionManager.beginTransaction(false);

        // schema-only predicate on non columns enumerating table should not cause tables to be enumerated
        Constraint constraint = new Constraint(TupleDomain.withColumnDomains(ImmutableMap.of(
                new InformationSchemaColumnHandle("table_schema"), Domain.singleValue(VARCHAR, Slices.utf8Slice("test_schema")))));
        ConnectorSession session = createNewSession(transactionId);
        ConnectorMetadata metadata = new InformationSchemaMetadata("test_catalog", this.metadata, MAX_PREFIXES_COUNT, ConnectorExpressionEvaluator.NO_OP);
        InformationSchemaTableHandle tableHandle = (InformationSchemaTableHandle)
                metadata.getTableHandle(session, new SchemaTableName("information_schema", "views"), Optional.empty(), Optional.empty());
        tableHandle = metadata.applyFilter(session, tableHandle, constraint)
                .map(ConstraintApplicationResult::getHandle)
                .map(InformationSchemaTableHandle.class::cast)
                .orElseThrow(AssertionError::new);

        assertThat(tableHandle.prefixes()).isEqualTo(ImmutableSet.of(new QualifiedTablePrefix("test_catalog", "test_schema")));
    }

    @Test
    public void testInformationSchemaPredicatePushdownOnCatalogWiseTables()
    {
        TransactionId transactionId = transactionManager.beginTransaction(false);

        // Predicate pushdown shouldn't work for catalog-wise tables because the table prefixes for them are always
        // ImmutableSet.of(new QualifiedTablePrefix(catalogName));
        Constraint constraint = new Constraint(TupleDomain.all());
        ConnectorSession session = createNewSession(transactionId);
        ConnectorMetadata metadata = new InformationSchemaMetadata("test_catalog", this.metadata, MAX_PREFIXES_COUNT, ConnectorExpressionEvaluator.NO_OP);
        InformationSchemaTableHandle tableHandle = (InformationSchemaTableHandle)
                metadata.getTableHandle(session, new SchemaTableName("information_schema", "schemata"), Optional.empty(), Optional.empty());
        Optional<ConstraintApplicationResult<ConnectorTableHandle>> result = metadata.applyFilter(session, tableHandle, constraint);
        assertThat(result).isEmpty();
    }

    @Test
    public void testInformationSchemaPredicatePushdownForEmptyNames()
    {
        TransactionId transactionId = transactionManager.beginTransaction(false);
        ConnectorSession session = createNewSession(transactionId);
        ConnectorMetadata metadata = new InformationSchemaMetadata("test_catalog", this.metadata, MAX_PREFIXES_COUNT, ConnectorExpressionEvaluator.NO_OP);
        InformationSchemaColumnHandle tableSchemaColumn = new InformationSchemaColumnHandle("table_schema");
        InformationSchemaColumnHandle tableNameColumn = new InformationSchemaColumnHandle("table_name");
        ConnectorTableHandle tableHandle = metadata.getTableHandle(session, new SchemaTableName("information_schema", "tables"), Optional.empty(), Optional.empty());

        // Empty schema name
        InformationSchemaTableHandle filtered = metadata.applyFilter(session, tableHandle, new Constraint(TupleDomain.withColumnDomains(
                        ImmutableMap.of(tableSchemaColumn, Domain.singleValue(VARCHAR, Slices.utf8Slice(""))))))
                .map(ConstraintApplicationResult::getHandle)
                .map(InformationSchemaTableHandle.class::cast)
                .orElseThrow(AssertionError::new);

        // "" schema name is valid schema name, but is (currently) valid for QualifiedTablePrefix
        assertThat(filtered.prefixes()).isEqualTo(ImmutableSet.of(new QualifiedTablePrefix("test_catalog", "")));

        // Empty table name
        filtered = metadata.applyFilter(session, tableHandle, new Constraint(TupleDomain.withColumnDomains(
                        ImmutableMap.of(tableNameColumn, Domain.singleValue(VARCHAR, Slices.utf8Slice(""))))))
                .map(ConstraintApplicationResult::getHandle)
                .map(InformationSchemaTableHandle.class::cast)
                .orElseThrow(AssertionError::new);

        // "" table name is valid schema name, but is (currently) valid for QualifiedTablePrefix
        // filter blindly applies filter to all visible schemas, so information_schema must be included
        assertThat(filtered.prefixes()).isEqualTo(ImmutableSet.of(
                new QualifiedTablePrefix("test_catalog", "test_schema", ""),
                new QualifiedTablePrefix("test_catalog", "information_schema", "")));
    }

    @Test
    public void testTablePrefixOverflowPreservesSchemaPrefix()
    {
        TransactionId transactionId = transactionManager.beginTransaction(false);
        ConnectorSession session = createNewSession(transactionId);
        InformationSchemaColumnHandle tableSchemaColumn = new InformationSchemaColumnHandle("table_schema");
        InformationSchemaColumnHandle tableNameColumn = new InformationSchemaColumnHandle("table_name");

        // Overflow via discrete table_name IN (...) exceeding maxPrefetchedInformationSchemaPrefixes
        ConnectorMetadata metadataWithSmallLimit = new InformationSchemaMetadata("test_catalog", this.metadata, 2, ConnectorExpressionEvaluator.NO_OP);
        ConnectorTableHandle tablesHandle = metadataWithSmallLimit.getTableHandle(session, new SchemaTableName("information_schema", "tables"), Optional.empty(), Optional.empty());
        Domain manyTablesDomain = Domain.multipleValues(VARCHAR, ImmutableList.of(utf8Slice("t1"), utf8Slice("t2"), utf8Slice("t3")));
        InformationSchemaTableHandle filtered = metadataWithSmallLimit.applyFilter(session, tablesHandle, new Constraint(TupleDomain.withColumnDomains(ImmutableMap.of(
                        tableSchemaColumn, Domain.singleValue(VARCHAR, utf8Slice("test_schema")),
                        tableNameColumn, manyTablesDomain))))
                .map(ConstraintApplicationResult::getHandle)
                .map(InformationSchemaTableHandle.class::cast)
                .orElseThrow(AssertionError::new);
        assertThat(filtered.prefixes()).isEqualTo(ImmutableSet.of(new QualifiedTablePrefix("test_catalog", "test_schema")));

        // Overflow via table_name engine expression on information_schema.columns exceeding maxPrefetchedInformationSchemaPrefixes
        ConnectorExpression tableNameExpression = engineExpression("table_name");
        ConnectorExpressionEvaluator matchingTableEvaluator = (_, _) -> new ConnectorExpressionEvaluator.Prepared()
        {
            @Override
            public EvaluationResult tryEvaluate(Map<String, NullableValue> bindings)
            {
                return new EvaluationResult.Value(true);
            }

            @Override
            public Set<String> getArguments()
            {
                return ImmutableSet.of("table_name");
            }
        };
        ConnectorMetadata columnsMetadataWithLimitOne = new InformationSchemaMetadata("test_catalog", this.metadata, 1, matchingTableEvaluator);
        ConnectorTableHandle columnsHandle = columnsMetadataWithLimitOne.getTableHandle(session, new SchemaTableName("information_schema", "columns"), Optional.empty(), Optional.empty());
        Constraint columnsConstraint = new Constraint(
                TupleDomain.withColumnDomains(ImmutableMap.of(
                        tableSchemaColumn, Domain.singleValue(VARCHAR, utf8Slice("test_schema")))),
                tableNameExpression,
                ImmutableMap.of("table_name", tableNameColumn));
        InformationSchemaTableHandle filteredColumns = columnsMetadataWithLimitOne.applyFilter(session, columnsHandle, columnsConstraint)
                .map(ConstraintApplicationResult::getHandle)
                .map(InformationSchemaTableHandle.class::cast)
                .orElseThrow(AssertionError::new);
        assertThat(filteredColumns.prefixes()).isEqualTo(ImmutableSet.of(new QualifiedTablePrefix("test_catalog", "test_schema")));
    }

    @Test
    public void testExpressionWithoutTableNameDoesNotExplodeSchemaPrefixes()
    {
        TransactionId transactionId = transactionManager.beginTransaction(false);
        ConnectorSession session = createNewSession(transactionId);
        InformationSchemaColumnHandle tableSchemaColumn = new InformationSchemaColumnHandle("table_schema");
        InformationSchemaColumnHandle columnNameColumn = new InformationSchemaColumnHandle("column_name");

        ConnectorExpression expression = engineExpression("table_schema", "column_name");
        ConnectorExpressionEvaluator evaluator = (_, _) -> new ConnectorExpressionEvaluator.Prepared()
        {
            @Override
            public EvaluationResult tryEvaluate(Map<String, NullableValue> bindings)
            {
                NullableValue schema = bindings.get("table_schema");
                if (schema != null && !utf8Slice("test_schema").equals(schema.getValue())) {
                    return new EvaluationResult.Value(false);
                }
                return new EvaluationResult.NoResult();
            }

            @Override
            public Set<String> getArguments()
            {
                return ImmutableSet.of("table_schema", "column_name");
            }
        };

        ConnectorMetadata metadata = new InformationSchemaMetadata("test_catalog", this.metadata, MAX_PREFIXES_COUNT, evaluator);
        ConnectorTableHandle columnsHandle = metadata.getTableHandle(session, new SchemaTableName("information_schema", "columns"), Optional.empty(), Optional.empty());
        Constraint constraint = new Constraint(
                TupleDomain.all(),
                expression,
                ImmutableMap.of("table_schema", tableSchemaColumn, "column_name", columnNameColumn));

        InformationSchemaTableHandle filtered = metadata.applyFilter(session, columnsHandle, constraint)
                .map(ConstraintApplicationResult::getHandle)
                .map(InformationSchemaTableHandle.class::cast)
                .orElseThrow(AssertionError::new);
        // Should stay a single schema prefix rather than exploding into per-table prefixes
        assertThat(filtered.prefixes()).isEqualTo(ImmutableSet.of(new QualifiedTablePrefix("test_catalog", "test_schema")));
    }

    @Test
    public void testExpressionWithoutSchemaNameDoesNotSplitCatalogPrefix()
    {
        TransactionId transactionId = transactionManager.beginTransaction(false);
        ConnectorSession session = createNewSession(transactionId);
        InformationSchemaColumnHandle tableNameColumn = new InformationSchemaColumnHandle("table_name");

        ConnectorExpression expression = engineExpression("table_name");
        ConnectorExpressionEvaluator evaluator = (_, _) -> new ConnectorExpressionEvaluator.Prepared()
        {
            @Override
            public EvaluationResult tryEvaluate(Map<String, NullableValue> bindings)
            {
                return new EvaluationResult.NoResult();
            }

            @Override
            public Set<String> getArguments()
            {
                return ImmutableSet.of("table_name");
            }
        };

        ConnectorMetadata metadata = new InformationSchemaMetadata("test_catalog", this.metadata, MAX_PREFIXES_COUNT, evaluator);
        ConnectorTableHandle tablesHandle = metadata.getTableHandle(session, new SchemaTableName("information_schema", "tables"), Optional.empty(), Optional.empty());
        Constraint constraint = new Constraint(
                TupleDomain.all(),
                expression,
                ImmutableMap.of("table_name", tableNameColumn));

        assertThat(metadata.applyFilter(session, tablesHandle, constraint)).isEmpty();
    }

    @Test
    public void testUnassignedExpressionArgumentDoesNotThrow()
    {
        TransactionId transactionId = transactionManager.beginTransaction(false);
        ConnectorSession session = createNewSession(transactionId);
        InformationSchemaColumnHandle tableSchemaColumn = new InformationSchemaColumnHandle("table_schema");

        // Opaque engine expression payload can reference correlation variables absent from assignments
        ConnectorExpression expression = engineExpression("table_schema");
        ConnectorExpressionEvaluator evaluator = (_, _) -> new ConnectorExpressionEvaluator.Prepared()
        {
            @Override
            public EvaluationResult tryEvaluate(Map<String, NullableValue> bindings)
            {
                return new EvaluationResult.NoResult();
            }

            @Override
            public Set<String> getArguments()
            {
                return ImmutableSet.of("table_schema", "correlated_var");
            }
        };

        ConnectorMetadata metadata = new InformationSchemaMetadata("test_catalog", this.metadata, MAX_PREFIXES_COUNT, evaluator);
        ConnectorTableHandle tablesHandle = metadata.getTableHandle(session, new SchemaTableName("information_schema", "tables"), Optional.empty(), Optional.empty());
        Constraint constraint = new Constraint(
                TupleDomain.withColumnDomains(ImmutableMap.of(
                        tableSchemaColumn, Domain.singleValue(VARCHAR, utf8Slice("test_schema")))),
                expression,
                ImmutableMap.of("table_schema", tableSchemaColumn));

        InformationSchemaTableHandle filtered = metadata.applyFilter(session, tablesHandle, constraint)
                .map(ConstraintApplicationResult::getHandle)
                .map(InformationSchemaTableHandle.class::cast)
                .orElseThrow(AssertionError::new);
        assertThat(filtered.prefixes()).isEqualTo(ImmutableSet.of(new QualifiedTablePrefix("test_catalog", "test_schema")));
    }

    @Test
    public void testCatalogPruning()
    {
        TransactionId transactionId = transactionManager.beginTransaction(false);
        ConnectorSession session = createNewSession(transactionId);
        InformationSchemaColumnHandle catalogColumn = new InformationSchemaColumnHandle("table_catalog");
        InformationSchemaColumnHandle schemaColumn = new InformationSchemaColumnHandle("table_schema");

        ConnectorMetadata noOpMetadata = new InformationSchemaMetadata("test_catalog", this.metadata, MAX_PREFIXES_COUNT, ConnectorExpressionEvaluator.NO_OP);
        ConnectorTableHandle columnsHandle = noOpMetadata.getTableHandle(session, new SchemaTableName("information_schema", "columns"), Optional.empty(), Optional.empty());

        // Non-equality domain: table_catalog != 'test_catalog'
        Domain notEqualCatalog = Domain.create(
                ValueSet.all(VARCHAR).subtract(ValueSet.of(VARCHAR, utf8Slice("test_catalog"))),
                false);
        InformationSchemaTableHandle prunedNotEqual = noOpMetadata.applyFilter(session, columnsHandle, new Constraint(TupleDomain.withColumnDomains(ImmutableMap.of(
                        catalogColumn, notEqualCatalog))))
                .map(ConstraintApplicationResult::getHandle)
                .map(InformationSchemaTableHandle.class::cast)
                .orElseThrow(AssertionError::new);
        assertThat(prunedNotEqual.prefixes()).isEmpty();

        // Range domain: table_catalog LIKE 'other%' -> ['other', 'othes')
        Domain rangeCatalog = Domain.create(
                ValueSet.ofRanges(Range.range(VARCHAR, utf8Slice("other"), true, utf8Slice("othes"), false)),
                false);
        InformationSchemaTableHandle prunedRange = noOpMetadata.applyFilter(session, columnsHandle, new Constraint(TupleDomain.withColumnDomains(ImmutableMap.of(
                        catalogColumn, rangeCatalog))))
                .map(ConstraintApplicationResult::getHandle)
                .map(InformationSchemaTableHandle.class::cast)
                .orElseThrow(AssertionError::new);
        assertThat(prunedRange.prefixes()).isEmpty();

        // Expression-based catalog pruning returning false
        ConnectorExpression catalogExpression = engineExpression("table_catalog");
        ConnectorExpressionEvaluator falseCatalogEvaluator = (_, _) -> new ConnectorExpressionEvaluator.Prepared()
        {
            @Override
            public EvaluationResult tryEvaluate(Map<String, NullableValue> bindings)
            {
                NullableValue catalog = bindings.get("table_catalog");
                return new EvaluationResult.Value(utf8Slice("other").equals(catalog.getValue()));
            }

            @Override
            public Set<String> getArguments()
            {
                return ImmutableSet.of("table_catalog");
            }
        };
        ConnectorMetadata falseCatalogMetadata = new InformationSchemaMetadata("test_catalog", this.metadata, MAX_PREFIXES_COUNT, falseCatalogEvaluator);
        InformationSchemaTableHandle prunedByExpression = falseCatalogMetadata.applyFilter(
                        session,
                        columnsHandle,
                        new Constraint(TupleDomain.all(), catalogExpression, ImmutableMap.of("table_catalog", catalogColumn)))
                .map(ConstraintApplicationResult::getHandle)
                .map(InformationSchemaTableHandle.class::cast)
                .orElseThrow(AssertionError::new);
        assertThat(prunedByExpression.prefixes()).isEmpty();

        // Expression evaluating to TRUE for catalog must NOT short-circuit away schema/table pruning
        ConnectorExpressionEvaluator trueCatalogEvaluator = (_, _) -> new ConnectorExpressionEvaluator.Prepared()
        {
            @Override
            public EvaluationResult tryEvaluate(Map<String, NullableValue> bindings)
            {
                return new EvaluationResult.Value(true);
            }

            @Override
            public Set<String> getArguments()
            {
                return ImmutableSet.of("table_catalog");
            }
        };
        ConnectorMetadata trueCatalogMetadata = new InformationSchemaMetadata("test_catalog", this.metadata, MAX_PREFIXES_COUNT, trueCatalogEvaluator);
        InformationSchemaTableHandle notShortCircuited = trueCatalogMetadata.applyFilter(
                        session,
                        columnsHandle,
                        new Constraint(
                                TupleDomain.withColumnDomains(ImmutableMap.of(
                                        schemaColumn, Domain.singleValue(VARCHAR, utf8Slice("test_schema")))),
                                catalogExpression,
                                ImmutableMap.of("table_catalog", catalogColumn)))
                .map(ConstraintApplicationResult::getHandle)
                .map(InformationSchemaTableHandle.class::cast)
                .orElseThrow(AssertionError::new);
        assertThat(notShortCircuited.prefixes()).isEqualTo(ImmutableSet.of(new QualifiedTablePrefix("test_catalog", "test_schema")));

        // schemaAsFixedValues binds both table_catalog and table_schema for OR predicates
        ConnectorExpression catalogOrSchemaExpression = engineExpression("table_catalog", "table_schema");
        ConnectorExpressionEvaluator catalogOrSchemaEvaluator = (_, _) -> new ConnectorExpressionEvaluator.Prepared()
        {
            @Override
            public EvaluationResult tryEvaluate(Map<String, NullableValue> bindings)
            {
                NullableValue catalog = bindings.get("table_catalog");
                NullableValue schema = bindings.get("table_schema");
                if (catalog != null && utf8Slice("other").equals(catalog.getValue())) {
                    return new EvaluationResult.Value(true);
                }
                if (catalog != null && schema != null) {
                    return new EvaluationResult.Value(utf8Slice("test_schema").equals(schema.getValue()));
                }
                return new EvaluationResult.NoResult();
            }

            @Override
            public Set<String> getArguments()
            {
                return ImmutableSet.of("table_catalog", "table_schema");
            }
        };
        ConnectorMetadata orMetadata = new InformationSchemaMetadata("test_catalog", this.metadata, MAX_PREFIXES_COUNT, catalogOrSchemaEvaluator);
        InformationSchemaTableHandle prunedOr = orMetadata.applyFilter(
                        session,
                        columnsHandle,
                        new Constraint(
                                TupleDomain.all(),
                                catalogOrSchemaExpression,
                                ImmutableMap.of("table_catalog", catalogColumn, "table_schema", schemaColumn)))
                .map(ConstraintApplicationResult::getHandle)
                .map(InformationSchemaTableHandle.class::cast)
                .orElseThrow(AssertionError::new);
        assertThat(prunedOr.prefixes()).isEqualTo(ImmutableSet.of(new QualifiedTablePrefix("test_catalog", "test_schema")));
    }

    private static ConnectorExpression engineExpression(String... variableNames)
    {
        return new Call(
                BOOLEAN,
                ENGINE_EXPRESSION_FUNCTION_NAME,
                stream(variableNames)
                        .map(name -> new Variable(name, VARCHAR))
                        .collect(toImmutableList()));
    }

    private static ConnectorSession createNewSession(TransactionId transactionId)
    {
        return testSessionBuilder()
                .setCatalog("test_catalog")
                .setSchema("information_schema")
                .setClientCapabilities(stream(ClientCapabilities.values())
                        .map(ClientCapabilities::toString)
                        .collect(toImmutableSet()))
                .setTransactionId(transactionId)
                .build()
                .toConnectorSession();
    }
}
