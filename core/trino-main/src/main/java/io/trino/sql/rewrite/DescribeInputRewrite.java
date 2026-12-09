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
package io.trino.sql.rewrite;

import com.google.common.collect.ImmutableList;
import com.google.inject.Inject;
import io.trino.Session;
import io.trino.client.ClientCapabilities;
import io.trino.execution.StoredPreparedStatement;
import io.trino.execution.querystats.PlanOptimizersStatsCollector;
import io.trino.execution.warnings.WarningCollector;
import io.trino.spi.type.Type;
import io.trino.sql.SessionPropertyResolver;
import io.trino.sql.analyzer.Analysis;
import io.trino.sql.analyzer.Analyzer;
import io.trino.sql.analyzer.AnalyzerFactory;
import io.trino.sql.parser.SqlParser;
import io.trino.sql.tree.Cast;
import io.trino.sql.tree.DescribeInput;
import io.trino.sql.tree.Expression;
import io.trino.sql.tree.Limit;
import io.trino.sql.tree.LongLiteral;
import io.trino.sql.tree.Node;
import io.trino.sql.tree.NodeRef;
import io.trino.sql.tree.NullLiteral;
import io.trino.sql.tree.Parameter;
import io.trino.sql.tree.Query;
import io.trino.sql.tree.Row;
import io.trino.sql.tree.Statement;
import io.trino.sql.tree.StringLiteral;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.trino.execution.ParameterExtractor.extractParameters;
import static io.trino.server.protocol.ProtocolUtil.formatType;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.QueryUtil.aliased;
import static io.trino.sql.QueryUtil.ascending;
import static io.trino.sql.QueryUtil.identifier;
import static io.trino.sql.QueryUtil.ordering;
import static io.trino.sql.QueryUtil.row;
import static io.trino.sql.QueryUtil.selectList;
import static io.trino.sql.QueryUtil.simpleQuery;
import static io.trino.sql.QueryUtil.values;
import static io.trino.sql.analyzer.QueryType.DESCRIBE;
import static io.trino.sql.analyzer.TypeDescriptorTranslator.toSqlType;
import static io.trino.type.UnknownType.UNKNOWN;
import static java.util.Objects.requireNonNull;

public final class DescribeInputRewrite
        implements StatementRewrite.Rewrite
{
    private final SqlParser parser;
    private final SessionPropertyResolver sessionPropertyResolver;

    @Inject
    public DescribeInputRewrite(SqlParser parser, SessionPropertyResolver sessionPropertyResolver)
    {
        this.parser = requireNonNull(parser, "parser is null");
        this.sessionPropertyResolver = requireNonNull(sessionPropertyResolver, "sessionPropertyResolver is null");
    }

    @Override
    public Statement rewrite(
            AnalyzerFactory analyzerFactory,
            Session session,
            Statement node,
            List<Expression> parameters,
            Map<NodeRef<Parameter>, Expression> parameterLookup,
            WarningCollector warningCollector,
            PlanOptimizersStatsCollector planOptimizersStatsCollector)
    {
        return new Rewriter(session, parser, sessionPropertyResolver, analyzerFactory, parameters, parameterLookup, warningCollector, planOptimizersStatsCollector).process(node);
    }

    private static final class Rewriter
    {
        private static final Query EMPTY_INPUT = createDescribeInputQuery(
                new Row[] {
                        row(new Cast(new NullLiteral(), toSqlType(BIGINT)),
                                new Cast(new NullLiteral(), toSqlType(VARCHAR))),
                },
                Optional.of(new Limit(new LongLiteral("0"))));

        private final Session session;
        private final SqlParser parser;
        private final SessionPropertyResolver sessionPropertyResolver;
        private final AnalyzerFactory analyzerFactory;
        private final List<Expression> parameters;
        private final Map<NodeRef<Parameter>, Expression> parameterLookup;
        private final WarningCollector warningCollector;
        private final PlanOptimizersStatsCollector planOptimizersStatsCollector;

        public Rewriter(
                Session session,
                SqlParser parser,
                SessionPropertyResolver sessionPropertyResolver,
                AnalyzerFactory analyzerFactory,
                List<Expression> parameters,
                Map<NodeRef<Parameter>, Expression> parameterLookup,
                WarningCollector warningCollector,
                PlanOptimizersStatsCollector planOptimizersStatsCollector)
        {
            this.session = requireNonNull(session, "session is null");
            this.parser = requireNonNull(parser, "parser is null");
            this.sessionPropertyResolver = requireNonNull(sessionPropertyResolver, "sessionPropertyResolver is null");
            this.analyzerFactory = requireNonNull(analyzerFactory, "analyzerFactory is null");
            this.parameters = parameters;
            this.parameterLookup = parameterLookup;
            this.warningCollector = requireNonNull(warningCollector, "warningCollector is null");
            this.planOptimizersStatsCollector = requireNonNull(planOptimizersStatsCollector, "planOptimizersStatsCollector is null");
        }

        public Statement process(Statement node)
        {
            return switch (node) {
                case DescribeInput describe -> rewriteDescribeInput(describe);
                default -> node;
            };
        }

        private Query rewriteDescribeInput(DescribeInput node)
        {
            StoredPreparedStatement preparedStatement = session.getStoredPreparedStatement(node.getName().getValue());
            Statement statement = parser.createStatement(preparedStatement.sql());

            // create  analysis for the query we are describing, in the SQL-session collation it
            // is executed in
            Analyzer analyzer = analyzerFactory.createAnalyzer(sessionPropertyResolver.getDescribedSessionPropertiesApplier(preparedStatement).apply(session), parameters, parameterLookup, warningCollector, planOptimizersStatsCollector);
            Analysis analysis = analyzer.analyze(statement, DESCRIBE);

            // get all parameters in query
            List<Parameter> parameters = extractParameters(statement);

            ImmutableList.Builder<Row> builder = ImmutableList.builder();
            for (int i = 0; i < parameters.size(); i++) {
                builder.add(createDescribeInputRow(i, parameters.get(i), analysis));
            }

            // return the positions and types of all parameters
            Row[] rows = builder.build().toArray(Row[]::new);
            Optional<Node> limit = Optional.empty();
            if (rows.length == 0) {
                return EMPTY_INPUT;
            }

            return createDescribeInputQuery(rows, limit);
        }

        private static Query createDescribeInputQuery(Row[] rows, Optional<Node> limit)
        {
            return simpleQuery(
                    selectList(identifier("Position"), identifier("Type")),
                    aliased(
                            values(rows),
                            "Parameter Input",
                            ImmutableList.of("Position", "Type")),
                    Optional.empty(),
                    Optional.empty(),
                    Optional.empty(),
                    Optional.of(ordering(ascending("Position"))),
                    Optional.empty(),
                    limit);
        }

        private Row createDescribeInputRow(int position, Parameter parameter, Analysis queryAnalysis)
        {
            Type type = queryAnalysis.getCoercion(parameter);
            if (type == null) {
                type = UNKNOWN;
            }

            return row(
                    new LongLiteral(Integer.toString(position)),
                    new StringLiteral(formatType(type, session.getClientCapabilities().contains(ClientCapabilities.PARAMETRIC_INTERVAL.toString()))));
        }
    }
}
