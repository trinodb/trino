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
package io.trino.plugin.elasticsearch;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.airlift.slice.Slices;
import io.trino.plugin.base.expression.ConnectorExpressions;
import io.trino.plugin.elasticsearch.aggregation.MetricAggregation;
import io.trino.plugin.elasticsearch.aggregation.TermAggregation;
import io.trino.plugin.elasticsearch.client.ElasticsearchClient;
import io.trino.plugin.elasticsearch.client.IndexMetadata;
import io.trino.plugin.elasticsearch.decoders.BigintDecoder;
import io.trino.plugin.elasticsearch.decoders.DoubleDecoder;
import io.trino.plugin.elasticsearch.decoders.IntegerDecoder;
import io.trino.plugin.elasticsearch.decoders.SmallintDecoder;
import io.trino.plugin.elasticsearch.decoders.TinyintDecoder;
import io.trino.plugin.elasticsearch.decoders.VarcharDecoder;
import io.trino.plugin.elasticsearch.expression.TopN;
import io.trino.plugin.elasticsearch.ptf.RawQuery;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.AggregateFunction;
import io.trino.spi.connector.AggregationApplicationResult;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.Connector;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.spi.connector.LimitApplicationResult;
import io.trino.spi.connector.RelationColumnsMetadata;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.SortItem;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.connector.TableFunctionApplicationResult;
import io.trino.spi.connector.TopNApplicationResult;
import io.trino.spi.expression.Call;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Constant;
import io.trino.spi.expression.Variable;
import io.trino.spi.function.table.ConnectorTableFunction;
import io.trino.spi.function.table.Descriptor;
import io.trino.spi.function.table.ScalarArgument;
import io.trino.spi.function.table.TableFunctionAnalysis;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.transaction.IsolationLevel;
import io.trino.spi.type.Type;
import io.trino.testing.TestingConnectorContext;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.plugin.elasticsearch.ElasticsearchErrorCode.ELASTICSEARCH_CONNECTION_ERROR;
import static io.trino.plugin.elasticsearch.ElasticsearchTableHandle.Type.AGGREGATION;
import static io.trino.plugin.elasticsearch.ElasticsearchTableHandle.Type.QUERY;
import static io.trino.plugin.elasticsearch.ElasticsearchTableHandle.Type.SCAN;
import static io.trino.plugin.elasticsearch.expression.TopN.TopNSortItem.DEFAULT_SORT_BY_DOC;
import static io.trino.spi.expression.StandardFunctions.LIKE_FUNCTION_NAME;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestElasticsearchMetadata
{
    @Test
    public void testLikeToRegexp()
    {
        assertThat(likeToRegexp("a_b_c", Optional.empty())).isEqualTo("a.b.c");
        assertThat(likeToRegexp("a%b%c", Optional.empty())).isEqualTo("a.*b.*c");
        assertThat(likeToRegexp("a%b_c", Optional.empty())).isEqualTo("a.*b.c");
        assertThat(likeToRegexp("a[b", Optional.empty())).isEqualTo("a\\[b");
        assertThat(likeToRegexp("a_\\_b", Optional.of("\\"))).isEqualTo("a._b");
        assertThat(likeToRegexp("a$_b", Optional.of("$"))).isEqualTo("a_b");
        assertThat(likeToRegexp("s_.m%ex\\t", Optional.of("$"))).isEqualTo("s.\\.m.*ex\\\\t");
        assertThat(likeToRegexp("\000%", Optional.empty())).isEqualTo("\000.*");
        assertThat(likeToRegexp("\000%", Optional.of("\000"))).isEqualTo("%");
        assertThat(likeToRegexp("中文%", Optional.empty())).isEqualTo("中文.*");
        assertThat(likeToRegexp("こんにちは%", Optional.empty())).isEqualTo("こんにちは.*");
        assertThat(likeToRegexp("안녕하세요%", Optional.empty())).isEqualTo("안녕하세요.*");
        assertThat(likeToRegexp("Привет%", Optional.empty())).isEqualTo("Привет.*");
    }

    @Test
    public void testApplyFilterWithFloatingPointZeroBounds()
            throws IOException
    {
        ElasticsearchClient client = createClient();
        try {
            ElasticsearchMetadata metadata = new ElasticsearchMetadata(TESTING_TYPE_MANAGER, client, config());
            ElasticsearchColumnHandle column = doubleColumn("value");
            for (Range range : List.of(Range.equal(DOUBLE, 0.0), Range.lessThan(DOUBLE, -0.0), Range.greaterThanOrEqual(DOUBLE, 0.0))) {
                Domain domain = Domain.create(ValueSet.ofRanges(range), false);
                assertThat(metadata.applyFilter(SESSION, scanHandle(), new Constraint(TupleDomain.withColumnDomains(Map.of(column, domain)))))
                        .isEmpty();
            }
            for (Domain domain : List.of(Domain.create(ValueSet.ofRanges(Range.lessThan(DOUBLE, 1.0)), false), Domain.onlyNull(DOUBLE), Domain.notNull(DOUBLE))) {
                var result = metadata.applyFilter(SESSION, scanHandle(), new Constraint(TupleDomain.withColumnDomains(Map.of(column, domain)))).orElseThrow();
                assertThat(((ElasticsearchTableHandle) result.getHandle()).constraint())
                        .isEqualTo(TupleDomain.withColumnDomains(Map.of(column, domain)));
                assertThat(result.getRemainingFilter().isAll()).isTrue();
            }
        }
        finally {
            client.close();
        }
    }

    @Test
    public void testApplyLimitDoesNotAddDefaultDocSortForScan()
            throws IOException
    {
        ElasticsearchClient client = createClient();
        try {
            ElasticsearchMetadata metadata = new ElasticsearchMetadata(TESTING_TYPE_MANAGER, client, config());
            ElasticsearchTableHandle table = new ElasticsearchTableHandle(SCAN, "default", "nation", Optional.empty());

            LimitApplicationResult<ConnectorTableHandle> result = metadata.applyLimit(SESSION, table, 5).orElseThrow();
            ElasticsearchTableHandle newHandle = (ElasticsearchTableHandle) result.getHandle();

            assertThat(newHandle.topN()).hasValueSatisfying(topN -> {
                assertThat(topN.limit()).isEqualTo(5);
                assertThat(topN.topNSortItems()).isEmpty();
            });
        }
        finally {
            client.close();
        }
    }

    @Test
    public void testApplyLimitDoesNotAddDefaultDocSortForQueryBackedScan()
            throws IOException
    {
        ElasticsearchClient client = createClient();
        try {
            ElasticsearchMetadata metadata = new ElasticsearchMetadata(TESTING_TYPE_MANAGER, client, config());
            ElasticsearchTableHandle table = new ElasticsearchTableHandle(SCAN, "default", "nation", Optional.of("{\"query\":{\"match_all\":{}}}"));

            LimitApplicationResult<ConnectorTableHandle> result = metadata.applyLimit(SESSION, table, 5).orElseThrow();
            ElasticsearchTableHandle newHandle = (ElasticsearchTableHandle) result.getHandle();

            assertThat(newHandle.topN()).hasValueSatisfying(topN -> {
                assertThat(topN.limit()).isEqualTo(5);
                assertThat(topN.topNSortItems()).isEmpty();
            });
        }
        finally {
            client.close();
        }
    }

    @Test
    public void testApplyLimitRejectsAggregationHandle()
            throws IOException
    {
        ElasticsearchClient client = createClient();
        try {
            ElasticsearchMetadata metadata = new ElasticsearchMetadata(TESTING_TYPE_MANAGER, client, config());

            assertThat(metadata.applyLimit(SESSION, aggregationHandle(), 5)).isEmpty();
        }
        finally {
            client.close();
        }
    }

    @Test
    public void testApplyLimitDoesNotWidenExistingTopN()
            throws IOException
    {
        ElasticsearchClient client = createClient();
        try {
            ElasticsearchMetadata metadata = new ElasticsearchMetadata(TESTING_TYPE_MANAGER, client, config());

            assertThat(metadata.applyLimit(SESSION, tableHandleWithTopN(new TopN(5, List.of(DEFAULT_SORT_BY_DOC))), 10))
                    .isEmpty();
        }
        finally {
            client.close();
        }
    }

    @Test
    public void testApplyLimitPreservesExistingTopNSortItems()
            throws IOException
    {
        ElasticsearchClient client = createClient();
        try {
            ElasticsearchMetadata metadata = new ElasticsearchMetadata(TESTING_TYPE_MANAGER, client, config());
            TopN existingTopN = new TopN(5, List.of(TopN.TopNSortItem.sortBy("regionkey", SortOrder.DESC_NULLS_FIRST)));

            LimitApplicationResult<ConnectorTableHandle> result = metadata.applyLimit(SESSION, tableHandleWithTopN(existingTopN), 3).orElseThrow();
            ElasticsearchTableHandle newHandle = (ElasticsearchTableHandle) result.getHandle();

            assertThat(newHandle.topN()).hasValue(new TopN(3, existingTopN.topNSortItems()));
        }
        finally {
            client.close();
        }
    }

    @Test
    public void testApplyTopNCreatesSortItems()
            throws IOException
    {
        ElasticsearchClient client = createClient();
        try {
            ElasticsearchMetadata metadata = new ElasticsearchMetadata(TESTING_TYPE_MANAGER, client, config());
            ElasticsearchColumnHandle regionkey = bigintColumn("regionkey");

            TopNApplicationResult<ConnectorTableHandle> result = metadata.applyTopN(
                            SESSION,
                            scanHandle(),
                            5,
                            List.of(new SortItem("regionkey", SortOrder.DESC_NULLS_FIRST)),
                            Map.of("regionkey", regionkey))
                    .orElseThrow();
            ElasticsearchTableHandle newHandle = (ElasticsearchTableHandle) result.getHandle();

            assertThat(newHandle.topN()).hasValue(new TopN(
                    5,
                    List.of(TopN.TopNSortItem.sortBy("regionkey", SortOrder.DESC_NULLS_FIRST))));
        }
        finally {
            client.close();
        }
    }

    @Test
    public void testApplyTopNRejectsAggregationHandle()
            throws IOException
    {
        ElasticsearchClient client = createClient();
        try {
            ElasticsearchMetadata metadata = new ElasticsearchMetadata(TESTING_TYPE_MANAGER, client, config());

            assertThat(metadata.applyTopN(
                    SESSION,
                    aggregationHandle(),
                    5,
                    List.of(new SortItem("regionkey", SortOrder.ASC_NULLS_LAST)),
                    Map.of("regionkey", bigintColumn("regionkey"))))
                    .isEmpty();
        }
        finally {
            client.close();
        }
    }

    @Test
    public void testApplyTopNRejectsUnsupportedSortColumn()
            throws IOException
    {
        ElasticsearchClient client = createClient();
        try {
            ElasticsearchMetadata metadata = new ElasticsearchMetadata(TESTING_TYPE_MANAGER, client, config());

            assertThat(metadata.applyTopN(
                    SESSION,
                    scanHandle(),
                    5,
                    List.of(new SortItem("description", SortOrder.ASC_NULLS_LAST)),
                    Map.of("description", textColumn("description"))))
                    .isEmpty();
        }
        finally {
            client.close();
        }
    }

    @Test
    public void testApplyAggregationCreatesMetricAndTermAggregations()
            throws IOException
    {
        ElasticsearchClient client = createClient();
        try {
            ElasticsearchMetadata metadata = new ElasticsearchMetadata(TESTING_TYPE_MANAGER, client, config());
            ElasticsearchColumnHandle regionkey = bigintColumn("regionkey");
            ElasticsearchColumnHandle nationkey = doubleColumn("nationkey");

            AggregationApplicationResult<ConnectorTableHandle> result = metadata.applyAggregation(
                            SESSION,
                            scanHandle(),
                            List.of(sumAggregation("nationkey", DOUBLE, DOUBLE)),
                            Map.of("nationkey", nationkey),
                            List.of(List.of(regionkey)))
                    .orElseThrow();
            ElasticsearchTableHandle newHandle = (ElasticsearchTableHandle) result.getHandle();

            assertThat(newHandle.type()).isEqualTo(AGGREGATION);
            assertThat(newHandle.termAggregations())
                    .containsExactly(new TermAggregation("regionkey", BIGINT));
            assertThat(newHandle.metricAggregations())
                    .containsExactly(new MetricAggregation(
                            "sum",
                            DOUBLE,
                            Optional.of(nationkey),
                            result.getAssignments().getFirst().getVariable()));
            assertThat(result.getAssignments()).singleElement().satisfies(assignment -> {
                ElasticsearchColumnHandle assignmentColumn = (ElasticsearchColumnHandle) assignment.getColumn();

                assertThat(assignment.getType()).isEqualTo(DOUBLE);
                assertThat(assignmentColumn.name()).isEqualTo(assignment.getVariable());
            });
            assertThat(newHandle.topN()).isEmpty();
        }
        finally {
            client.close();
        }
    }

    @Test
    public void testApplyAggregationRejectsIntegralSum()
            throws IOException
    {
        ElasticsearchClient client = createClient();
        try {
            ElasticsearchMetadata metadata = new ElasticsearchMetadata(TESTING_TYPE_MANAGER, client, config());

            assertThat(List.of(TINYINT, SMALLINT, INTEGER, BIGINT).stream()
                    .filter(type -> {
                        ElasticsearchColumnHandle value = integralColumn("value", type);
                        return metadata.applyAggregation(
                                        SESSION,
                                        scanHandle(),
                                        List.of(sumAggregation("value", type, BIGINT)),
                                        Map.of("value", value),
                                        List.of(List.of()))
                                .isPresent();
                    })
                    .toList())
                    .isEmpty();
        }
        finally {
            client.close();
        }
    }

    @Test
    public void testApplyAggregationRejectsMultipleGroupingSets()
            throws IOException
    {
        ElasticsearchClient client = createClient();
        try {
            ElasticsearchMetadata metadata = new ElasticsearchMetadata(TESTING_TYPE_MANAGER, client, config());
            ElasticsearchColumnHandle regionkey = bigintColumn("regionkey");

            assertThat(metadata.applyAggregation(
                    SESSION,
                    scanHandle(),
                    List.of(countStarAggregation()),
                    Map.of(),
                    List.of(List.of(regionkey), List.of())))
                    .isEmpty();
        }
        finally {
            client.close();
        }
    }

    @Test
    public void testApplyAggregationRejectsNestedAggregation()
            throws IOException
    {
        ElasticsearchClient client = createClient();
        try {
            ElasticsearchMetadata metadata = new ElasticsearchMetadata(TESTING_TYPE_MANAGER, client, config());

            assertThat(metadata.applyAggregation(
                    SESSION,
                    aggregationHandle(List.of(new TermAggregation("regionkey", BIGINT))),
                    List.of(countStarAggregation()),
                    Map.of(),
                    List.of(List.of())))
                    .isEmpty();

            assertThat(metadata.applyAggregation(
                    SESSION,
                    aggregationHandle(),
                    List.of(countStarAggregation()),
                    Map.of(),
                    List.of(List.of())))
                    .isEmpty();
        }
        finally {
            client.close();
        }
    }

    @Test
    public void testApplyAggregationRejectsExistingTopN()
            throws IOException
    {
        ElasticsearchClient client = createClient();
        try {
            ElasticsearchMetadata metadata = new ElasticsearchMetadata(TESTING_TYPE_MANAGER, client, config());

            for (TopN topN : List.of(
                    new TopN(5, List.of()),
                    new TopN(5, List.of(DEFAULT_SORT_BY_DOC)))) {
                assertThat(metadata.applyAggregation(
                        SESSION,
                        tableHandleWithTopN(topN),
                        List.of(countStarAggregation()),
                        Map.of(),
                        List.of(List.of())))
                        .isEmpty();
            }
        }
        finally {
            client.close();
        }
    }

    @Test
    public void testApplyAggregationRejectsUnsupportedGroupingColumn()
            throws IOException
    {
        ElasticsearchClient client = createClient();
        try {
            ElasticsearchMetadata metadata = new ElasticsearchMetadata(TESTING_TYPE_MANAGER, client, config());

            assertThat(metadata.applyAggregation(
                    SESSION,
                    scanHandle(),
                    List.of(countStarAggregation()),
                    Map.of(),
                    List.of(List.of(textColumn("description")))))
                    .isEmpty();
        }
        finally {
            client.close();
        }
    }

    @Test
    public void testApplyAggregationRejectsUnsupportedMetricColumn()
            throws IOException
    {
        ElasticsearchClient client = createClient();
        try {
            ElasticsearchMetadata metadata = new ElasticsearchMetadata(TESTING_TYPE_MANAGER, client, config());
            ElasticsearchColumnHandle name = keywordColumn("name");

            assertThat(metadata.applyAggregation(
                    SESSION,
                    scanHandle(),
                    List.of(sumAggregation("name", VARCHAR)),
                    Map.of("name", name),
                    List.of(List.of())))
                    .isEmpty();
        }
        finally {
            client.close();
        }
    }

    @Test
    public void testApplyAggregationRejectsDistinctAggregate()
            throws IOException
    {
        ElasticsearchClient client = createClient();
        try {
            ElasticsearchMetadata metadata = new ElasticsearchMetadata(TESTING_TYPE_MANAGER, client, config());
            ElasticsearchColumnHandle nationkey = bigintColumn("nationkey");

            assertThat(metadata.applyAggregation(
                    SESSION,
                    scanHandle(),
                    List.of(countDistinctAggregation("nationkey")),
                    Map.of("nationkey", nationkey),
                    List.of(List.of())))
                    .isEmpty();
        }
        finally {
            client.close();
        }
    }

    @Test
    public void testApplyAggregationRejectsFilteredAggregate()
            throws IOException
    {
        ElasticsearchClient client = createClient();
        try {
            ElasticsearchMetadata metadata = new ElasticsearchMetadata(TESTING_TYPE_MANAGER, client, config());
            ElasticsearchColumnHandle nationkey = bigintColumn("nationkey");

            assertThat(metadata.applyAggregation(
                    SESSION,
                    scanHandle(),
                    List.of(filteredSumAggregation("nationkey")),
                    Map.of("nationkey", nationkey),
                    List.of(List.of())))
                    .isEmpty();
        }
        finally {
            client.close();
        }
    }

    @Test
    public void testApplyAggregationRejectsOrderedAggregate()
            throws IOException
    {
        ElasticsearchClient client = createClient();
        try {
            ElasticsearchMetadata metadata = new ElasticsearchMetadata(TESTING_TYPE_MANAGER, client, config());
            ElasticsearchColumnHandle nationkey = bigintColumn("nationkey");

            assertThat(metadata.applyAggregation(
                    SESSION,
                    scanHandle(),
                    List.of(orderedSumAggregation("nationkey")),
                    Map.of("nationkey", nationkey),
                    List.of(List.of())))
                    .isEmpty();
        }
        finally {
            client.close();
        }
    }

    @Test
    public void testSingleHttpRequestForTablePlanningAndLikePushdown()
            throws IOException
    {
        List<String> requests = new CopyOnWriteArrayList<>();
        try (StubElasticsearchHttpServer server = new StubElasticsearchHttpServer(exchange -> {
            requests.add(exchange.getRequestURI().toString());
            return HttpResponse.json(200,
                    """
                    {
                      "nation": {
                        "settings": {
                          "index.number_of_shards": "1"
                        },
                        "mappings": {
                          "properties": {
                            "name": { "type": "keyword" },
                            "comment": { "type": "keyword" },
                            "description": { "type": "text" },
                            "nested": {
                              "properties": {
                                "kw": { "type": "keyword" }
                              }
                            }
                          }
                        }
                      }
                    }
                    """);
        })) {
            ElasticsearchConfig config = config(server.port());
            ElasticsearchClient client = new ElasticsearchClient(config, Optional.empty(), Optional.empty());
            try {
                ElasticsearchMetadata metadata = new ElasticsearchMetadata(TESTING_TYPE_MANAGER, client, config);

                ElasticsearchTableHandle handle = metadata.getTableHandle(
                        SESSION,
                        new SchemaTableName("default", "nation"),
                        Optional.empty(),
                        Optional.empty());
                assertThat(handle).isNotNull();

                Map<String, ColumnHandle> columnHandles = metadata.getColumnHandles(SESSION, handle);
                ConnectorTableMetadata tableMetadata = metadata.getTableMetadata(SESSION, handle);
                assertThat(tableMetadata.getColumns())
                        .extracting(ColumnMetadata::getName)
                        .contains("name", "comment", "description", "nested");

                ConnectorExpression likeConjuncts = ConnectorExpressions.and(List.of(
                        likeCall("name", "AL%"),
                        likeCall("comment", "%fast%")));
                Constraint constraint = new Constraint(
                        TupleDomain.all(),
                        likeConjuncts,
                        Map.of(
                                "name", columnHandles.get("name"),
                                "comment", columnHandles.get("comment")));

                ConstraintApplicationResult<ConnectorTableHandle> filterResult = metadata.applyFilter(SESSION, handle, constraint).orElseThrow();
                ElasticsearchTableHandle filteredHandle = (ElasticsearchTableHandle) filterResult.getHandle();
                assertThat(filteredHandle.regexes()).containsExactlyInAnyOrderEntriesOf(Map.of(
                        "name", "AL.*",
                        "comment", ".*fast.*"));
                assertThat(filterResult.getRemainingExpression()).contains(Constant.TRUE);

                // Before: 1 indexExists + 1 getTableHandle + 1 getColumnHandles + 1 getTableMetadata + 2 applyFilter LIKEs = 6 HTTP calls (5 with 1 LIKE)
                // After: 1 single cached metadata HTTP call
                assertThat(requests).containsExactly("/nation?flat_settings=true&filter_path=*.mappings,*.settings");
            }
            finally {
                client.close();
            }
        }
    }

    @Test
    public void testGetTableHandleHandles404WithEmptyFilterPathBodyAndRethrowsErrors()
            throws IOException
    {
        List<String> requests = new CopyOnWriteArrayList<>();
        try (StubElasticsearchHttpServer server = new StubElasticsearchHttpServer(exchange -> {
            String path = exchange.getRequestURI().getPath();
            requests.add(exchange.getRequestURI().toString());
            return switch (path) {
                case "/missing_empty_json" -> HttpResponse.json(404, "{}");
                case "/missing_empty_body" -> HttpResponse.json(404, "");
                case "/forbidden" -> HttpResponse.json(403, "{\"error\":{\"type\":\"security_exception\"}}");
                case "/server_error" -> HttpResponse.json(500, "{\"error\":{\"type\":\"internal_error\"}}");
                default -> HttpResponse.json(404, "{}");
            };
        })) {
            ElasticsearchConfig config = config(server.port());
            ElasticsearchClient client = new ElasticsearchClient(config, Optional.empty(), Optional.empty());
            try {
                ElasticsearchMetadata metadata = new ElasticsearchMetadata(TESTING_TYPE_MANAGER, client, config);

                assertThat(metadata.getTableHandle(SESSION, new SchemaTableName("default", "missing_empty_json"), Optional.empty(), Optional.empty()))
                        .isNull();
                assertThat(metadata.getTableHandle(SESSION, new SchemaTableName("default", "missing_empty_body"), Optional.empty(), Optional.empty()))
                        .isNull();
                assertThat(requests).containsExactly(
                        "/missing_empty_json?flat_settings=true&filter_path=*.mappings,*.settings",
                        "/missing_empty_body?flat_settings=true&filter_path=*.mappings,*.settings");

                assertThatThrownBy(() -> metadata.getTableHandle(SESSION, new SchemaTableName("default", "forbidden"), Optional.empty(), Optional.empty()))
                        .isInstanceOf(TrinoException.class)
                        .extracting(throwable -> ((TrinoException) throwable).getErrorCode())
                        .isEqualTo(ELASTICSEARCH_CONNECTION_ERROR.toErrorCode());

                assertThatThrownBy(() -> metadata.getTableHandle(SESSION, new SchemaTableName("default", "server_error"), Optional.empty(), Optional.empty()))
                        .isInstanceOf(TrinoException.class)
                        .extracting(throwable -> ((TrinoException) throwable).getErrorCode())
                        .isEqualTo(ELASTICSEARCH_CONNECTION_ERROR.toErrorCode());
            }
            finally {
                client.close();
            }
        }
    }

    @Test
    public void testApplyFilterDoesNotPushDownLikeOnNestedKeywordSubfield()
            throws IOException
    {
        List<String> requests = new CopyOnWriteArrayList<>();
        try (StubElasticsearchHttpServer server = new StubElasticsearchHttpServer(exchange -> {
            requests.add(exchange.getRequestURI().toString());
            return HttpResponse.json(500, "{}");
        })) {
            ElasticsearchConfig config = config(server.port());
            ElasticsearchClient client = new ElasticsearchClient(config, Optional.empty(), Optional.empty());
            try {
                ElasticsearchMetadata metadata = new ElasticsearchMetadata(TESTING_TYPE_MANAGER, client, config);

                ElasticsearchColumnHandle nestedKeyword = new ElasticsearchColumnHandle(
                        List.of("nested", "kw"),
                        VARCHAR,
                        new IndexMetadata.PrimitiveType("keyword"),
                        new VarcharDecoder.Descriptor("nested.kw"),
                        true,
                        true);
                ElasticsearchColumnHandle unsupportedKeyword = new ElasticsearchColumnHandle(
                        List.of("kw_disabled"),
                        VARCHAR,
                        new IndexMetadata.PrimitiveType("keyword"),
                        new VarcharDecoder.Descriptor("kw_disabled"),
                        false,
                        false);
                ElasticsearchColumnHandle textCol = textColumn("description");
                ElasticsearchColumnHandle idCol = (ElasticsearchColumnHandle) BuiltinColumns.ID.getColumnHandle();

                Constraint constraint = new Constraint(
                        TupleDomain.all(),
                        ConnectorExpressions.and(List.of(
                                likeCall("nested_kw", "foo%"),
                                likeCall("kw_disabled", "bar%"),
                                likeCall("description", "baz%"),
                                likeCall("_id", "123%"))),
                        Map.of(
                                "nested_kw", nestedKeyword,
                                "kw_disabled", unsupportedKeyword,
                                "description", textCol,
                                "_id", idCol));

                assertThat(metadata.applyFilter(SESSION, scanHandle(), constraint)).isEmpty();
                assertThat(requests).isEmpty();
            }
            finally {
                client.close();
            }
        }
    }

    @Test
    public void testStreamRelationColumnsFiltersBeforeFetchingMetadata()
            throws IOException
    {
        List<String> metadataRequests = new CopyOnWriteArrayList<>();
        String catIndicesJson = "["
                + IntStream.range(0, 10)
                .mapToObj(i -> "{\"index\":\"index_%d\",\"docs.count\":\"5\",\"docs.deleted\":\"0\"}".formatted(i))
                .collect(joining(","))
                + "]";

        try (StubElasticsearchHttpServer server = new StubElasticsearchHttpServer(exchange -> {
            String path = exchange.getRequestURI().getPath();
            if ("/_cat/indices".equals(path)) {
                return HttpResponse.json(200, catIndicesJson);
            }
            if ("/_aliases".equals(path)) {
                return HttpResponse.json(200, "{}");
            }
            metadataRequests.add(path);
            if ("/index_9".equals(path)) {
                // Simulate concurrent deletion with filter_path empty body
                return HttpResponse.json(404, "{}");
            }
            String indexName = path.substring(1);
            return HttpResponse.json(200,
                    """
                    {
                      "%s": {
                        "settings": {
                          "index.number_of_shards": "1"
                        },
                        "mappings": {
                          "properties": {
                            "name": { "type": "keyword" }
                          }
                        }
                      }
                    }
                    """.formatted(indexName));
        })) {
            ElasticsearchConfig config = config(server.port());
            ElasticsearchClient client = new ElasticsearchClient(config, Optional.empty(), Optional.empty());
            try {
                ElasticsearchMetadata metadata = new ElasticsearchMetadata(TESTING_TYPE_MANAGER, client, config);

                List<RelationColumnsMetadata> results = ImmutableList.copyOf(metadata.streamRelationColumns(
                        SESSION,
                        Optional.of("default"),
                        tables -> tables.stream()
                                .filter(table -> table.getTableName().equals("index_3"))
                                .collect(toImmutableSet())));

                assertThat(results).singleElement().satisfies(relation -> {
                    assertThat(relation.name()).isEqualTo(new SchemaTableName("default", "index_3"));
                    assertThat(relation.tableColumns().orElseThrow())
                            .extracting(ColumnMetadata::getName)
                            .contains("name");
                });
                // Before: 10 mapping HTTP calls; After: 1 mapping HTTP call (-90%)
                assertThat(metadataRequests).containsExactly("/index_3");

                // Concurrently deleted index (404 with empty body) is skipped cleanly
                List<RelationColumnsMetadata> deletedResults = ImmutableList.copyOf(metadata.streamRelationColumns(
                        SESSION,
                        Optional.of("default"),
                        tables -> tables.stream()
                                .filter(table -> table.getTableName().equals("index_9"))
                                .collect(toImmutableSet())));
                assertThat(deletedResults).isEmpty();
                assertThat(metadataRequests).containsExactly("/index_3", "/index_9");
            }
            finally {
                client.close();
            }
        }
    }

    @Test
    public void testConnectorTransactionScopedMetadataAndRawQueryPtf()
            throws IOException
    {
        List<String> metadataRequests = new CopyOnWriteArrayList<>();
        try (StubElasticsearchHttpServer server = new StubElasticsearchHttpServer(exchange -> {
            String path = exchange.getRequestURI().getPath();
            if ("/_nodes/http".equals(path)) {
                return HttpResponse.json(200, "{\"nodes\":{}}");
            }
            metadataRequests.add(path);
            return HttpResponse.json(200,
                    """
                    {
                      "nation": {
                        "settings": {
                          "index.number_of_shards": "1"
                        },
                        "mappings": {
                          "properties": {
                            "name": { "type": "keyword" }
                          }
                        }
                      }
                    }
                    """);
        })) {
            Connector connector = new ElasticsearchConnectorFactory().create(
                    "elasticsearch",
                    ImmutableMap.of(
                            "elasticsearch.host", InetAddress.getLoopbackAddress().getHostAddress(),
                            "elasticsearch.port", String.valueOf(server.port()),
                            "elasticsearch.default-schema-name", "default",
                            "elasticsearch.ignore-publish-address", "true"),
                    new TestingConnectorContext());
            try {
                ConnectorTransactionHandle tx1 = connector.beginTransaction(IsolationLevel.READ_COMMITTED, true, true);
                ConnectorMetadata metadata1 = connector.getMetadata(SESSION, tx1);
                ConnectorTransactionHandle tx2 = connector.beginTransaction(IsolationLevel.READ_COMMITTED, true, true);
                ConnectorMetadata metadata2 = connector.getMetadata(SESSION, tx2);

                assertThat(metadata1).isNotSameAs(metadata2);

                // Within transaction 1: 1 HTTP call shared across getTableHandle + getColumnHandles + getTableMetadata
                ConnectorTableHandle handle1 = metadata1.getTableHandle(SESSION, new SchemaTableName("default", "nation"), Optional.empty(), Optional.empty());
                assertThat(handle1).isNotNull();
                metadata1.getColumnHandles(SESSION, handle1);
                metadata1.getTableMetadata(SESSION, handle1);
                assertThat(metadataRequests).containsExactly("/nation");

                // Transaction 2 gets a fresh cache and sees fresh metadata from Elasticsearch
                ConnectorTableHandle handle2 = metadata2.getTableHandle(SESSION, new SchemaTableName("default", "nation"), Optional.empty(), Optional.empty());
                assertThat(handle2).isNotNull();
                assertThat(metadataRequests).containsExactly("/nation", "/nation");

                // RawQuery PTF works without singleton ElasticsearchMetadata and makes no HTTP calls
                ConnectorTableFunction rawQuery = connector.getTableFunctions().stream()
                        .filter(function -> function.getName().equals(RawQuery.NAME))
                        .findFirst()
                        .orElseThrow();
                TableFunctionAnalysis analysis = rawQuery.analyze(
                        SESSION,
                        tx1,
                        Map.of(
                                "SCHEMA", new ScalarArgument(VARCHAR, Slices.utf8Slice("default")),
                                "INDEX", new ScalarArgument(VARCHAR, Slices.utf8Slice("nation")),
                                "QUERY", new ScalarArgument(VARCHAR, Slices.utf8Slice("{\"query\":{\"match_all\":{}}}"))),
                        null);
                assertThat(analysis.getReturnedType())
                        .contains(new Descriptor(List.of(new Descriptor.Field("result", Optional.of(VARCHAR)))));

                TableFunctionApplicationResult<ConnectorTableHandle> applied = metadata1.applyTableFunction(SESSION, analysis.getHandle()).orElseThrow();
                ElasticsearchTableHandle appliedHandle = (ElasticsearchTableHandle) applied.getTableHandle();
                assertThat(appliedHandle.type()).isEqualTo(QUERY);
                assertThat(appliedHandle.index()).isEqualTo("nation");
                assertThat(applied.getColumnHandles()).hasSize(1);
                assertThat(metadataRequests).containsExactly("/nation", "/nation");
            }
            finally {
                connector.shutdown();
            }
        }
    }

    private static Call likeCall(String columnName, String pattern)
    {
        return new Call(
                BOOLEAN,
                LIKE_FUNCTION_NAME,
                List.of(
                        new Variable(columnName, VARCHAR),
                        new Constant(Slices.utf8Slice(pattern), VARCHAR)));
    }

    private static ElasticsearchConfig config(int port)
    {
        return new ElasticsearchConfig()
                .setHosts(List.of(InetAddress.getLoopbackAddress().getHostAddress()))
                .setPort(port)
                .setDefaultSchema("default")
                .setIgnorePublishAddress(true);
    }

    private record HttpResponse(int statusCode, String body)
    {
        static HttpResponse json(int statusCode, String body)
        {
            return new HttpResponse(statusCode, body);
        }
    }

    private static final class StubElasticsearchHttpServer
            implements AutoCloseable
    {
        private final HttpServer server;

        StubElasticsearchHttpServer(Function<HttpExchange, HttpResponse> handler)
                throws IOException
        {
            server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
            server.createContext("/", exchange -> {
                HttpResponse response = handler.apply(exchange);
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                byte[] bodyBytes = response.body().getBytes(UTF_8);
                if (bodyBytes.length == 0) {
                    exchange.sendResponseHeaders(response.statusCode(), -1);
                }
                else {
                    exchange.sendResponseHeaders(response.statusCode(), bodyBytes.length);
                    try (OutputStream outputStream = exchange.getResponseBody()) {
                        outputStream.write(bodyBytes);
                    }
                }
                exchange.close();
            });
            server.start();
        }

        int port()
        {
            return server.getAddress().getPort();
        }

        @Override
        public void close()
        {
            server.stop(0);
        }
    }

    private static String likeToRegexp(String pattern, Optional<String> escapeChar)
    {
        return ElasticsearchMetadata.likeToRegexp(Slices.utf8Slice(pattern), escapeChar.map(Slices::utf8Slice));
    }

    private static ElasticsearchTableHandle scanHandle()
    {
        return new ElasticsearchTableHandle(SCAN, "default", "nation", Optional.empty());
    }

    private static ElasticsearchTableHandle aggregationHandle()
    {
        return aggregationHandle(List.of());
    }

    private static ElasticsearchTableHandle tableHandleWithTopN(TopN topN)
    {
        return new ElasticsearchTableHandle(
                SCAN,
                "default",
                "nation",
                TupleDomain.all(),
                Map.of(),
                Optional.empty(),
                Set.of(),
                List.of(),
                List.of(),
                Optional.of(topN));
    }

    private static ElasticsearchTableHandle aggregationHandle(List<TermAggregation> termAggregations)
    {
        return new ElasticsearchTableHandle(
                AGGREGATION,
                "default",
                "nation",
                TupleDomain.all(),
                Map.of(),
                Optional.empty(),
                Set.of(),
                termAggregations,
                List.of(),
                Optional.empty());
    }

    private static ElasticsearchColumnHandle bigintColumn(String name)
    {
        return new ElasticsearchColumnHandle(
                List.of(name),
                BIGINT,
                new IndexMetadata.PrimitiveType("long"),
                new BigintDecoder.Descriptor(name),
                true,
                true);
    }

    private static ElasticsearchColumnHandle doubleColumn(String name)
    {
        return new ElasticsearchColumnHandle(
                List.of(name),
                DOUBLE,
                new IndexMetadata.PrimitiveType("double"),
                new DoubleDecoder.Descriptor(name),
                true,
                true);
    }

    private static ElasticsearchColumnHandle integralColumn(String name, Type type)
    {
        if (TINYINT.equals(type)) {
            return new ElasticsearchColumnHandle(
                    List.of(name),
                    type,
                    new IndexMetadata.PrimitiveType("byte"),
                    new TinyintDecoder.Descriptor(name),
                    true,
                    true);
        }
        if (SMALLINT.equals(type)) {
            return new ElasticsearchColumnHandle(
                    List.of(name),
                    type,
                    new IndexMetadata.PrimitiveType("short"),
                    new SmallintDecoder.Descriptor(name),
                    true,
                    true);
        }
        if (INTEGER.equals(type)) {
            return new ElasticsearchColumnHandle(
                    List.of(name),
                    type,
                    new IndexMetadata.PrimitiveType("integer"),
                    new IntegerDecoder.Descriptor(name),
                    true,
                    true);
        }
        if (BIGINT.equals(type)) {
            return new ElasticsearchColumnHandle(
                    List.of(name),
                    type,
                    new IndexMetadata.PrimitiveType("long"),
                    new BigintDecoder.Descriptor(name),
                    true,
                    true);
        }
        throw new IllegalArgumentException("Unsupported integral type: " + type);
    }

    private static ElasticsearchColumnHandle keywordColumn(String name)
    {
        return new ElasticsearchColumnHandle(
                List.of(name),
                VARCHAR,
                new IndexMetadata.PrimitiveType("keyword"),
                new VarcharDecoder.Descriptor(name),
                true,
                true);
    }

    private static ElasticsearchColumnHandle textColumn(String name)
    {
        return new ElasticsearchColumnHandle(
                List.of(name),
                VARCHAR,
                new IndexMetadata.PrimitiveType("text"),
                new VarcharDecoder.Descriptor(name),
                false,
                false);
    }

    private static AggregateFunction countStarAggregation()
    {
        return new AggregateFunction("count", BIGINT, List.of(), List.of(), false, Optional.empty());
    }

    private static AggregateFunction countDistinctAggregation(String variableName)
    {
        return new AggregateFunction(
                "count",
                BIGINT,
                List.of(new Variable(variableName, BIGINT)),
                List.of(),
                true,
                Optional.empty());
    }

    private static AggregateFunction sumAggregation(String variableName, Type inputType)
    {
        return new AggregateFunction(
                "sum",
                BIGINT,
                List.of(new Variable(variableName, inputType)),
                List.of(),
                false,
                Optional.empty());
    }

    private static AggregateFunction sumAggregation(String variableName, Type inputType, Type outputType)
    {
        return new AggregateFunction(
                "sum",
                outputType,
                List.of(new Variable(variableName, inputType)),
                List.of(),
                false,
                Optional.empty());
    }

    private static AggregateFunction filteredSumAggregation(String variableName)
    {
        return new AggregateFunction(
                "sum",
                BIGINT,
                List.of(new Variable(variableName, BIGINT)),
                List.of(),
                false,
                Optional.of(new Variable("filter_expr", BOOLEAN)));
    }

    private static AggregateFunction orderedSumAggregation(String variableName)
    {
        return new AggregateFunction(
                "sum",
                BIGINT,
                List.of(new Variable(variableName, BIGINT)),
                List.of(new SortItem(variableName, SortOrder.ASC_NULLS_LAST)),
                false,
                Optional.empty());
    }

    private static ElasticsearchClient createClient()
    {
        return new ElasticsearchClient(config(), Optional.empty(), Optional.empty());
    }

    private static ElasticsearchConfig config()
    {
        return new ElasticsearchConfig()
                .setHosts(List.of("localhost"))
                .setDefaultSchema("default");
    }
}
