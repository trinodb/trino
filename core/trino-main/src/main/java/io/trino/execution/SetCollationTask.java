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
package io.trino.execution;

import com.google.common.base.CharMatcher;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.inject.Inject;
import io.airlift.slice.Slice;
import io.trino.Session;
import io.trino.client.ClientCapabilities;
import io.trino.execution.warnings.WarningCollector;
import io.trino.security.AccessControl;
import io.trino.spi.TrinoException;
import io.trino.spi.type.CharType;
import io.trino.spi.type.Collation;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;
import io.trino.sql.PlannerContext;
import io.trino.sql.analyzer.Scope;
import io.trino.sql.tree.Expression;
import io.trino.sql.tree.Identifier;
import io.trino.sql.tree.NodeRef;
import io.trino.sql.tree.Parameter;
import io.trino.sql.tree.SetCollation;

import java.util.List;
import java.util.Map;

import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static io.trino.execution.ParameterExtractor.bindParameters;
import static io.trino.spi.StandardErrorCode.COLLATION_NOT_FOUND;
import static io.trino.spi.StandardErrorCode.INVALID_ARGUMENTS;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.StandardErrorCode.TYPE_MISMATCH;
import static io.trino.sql.analyzer.ConstantEvaluator.evaluateConstant;
import static io.trino.sql.analyzer.ExpressionAnalyzer.createConstantAnalyzer;
import static io.trino.sql.analyzer.SemanticExceptions.semanticException;
import static io.trino.sql.analyzer.TypeDescriptorTranslator.canonicalize;
import static io.trino.type.collation.CollationRegistry.collationRegistry;
import static java.util.Objects.requireNonNull;

/// Sets or removes the SQL-session collation (ISO/IEC 9075-2 19.10), a SQL-session attribute
/// the client carries, as it carries the path.
public class SetCollationTask
        implements DataDefinitionTask<SetCollation>
{
    private final PlannerContext plannerContext;
    private final AccessControl accessControl;

    @Inject
    public SetCollationTask(PlannerContext plannerContext, AccessControl accessControl)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
        this.accessControl = requireNonNull(accessControl, "accessControl is null");
    }

    @Override
    public String getName()
    {
        return "SET COLLATION";
    }

    @Override
    public ListenableFuture<Void> execute(
            SetCollation statement,
            QueryStateMachine stateMachine,
            List<Expression> parameters,
            WarningCollector warningCollector)
    {
        Session session = stateMachine.getSession();
        if (!session.getClientCapabilities().contains(ClientCapabilities.COLLATION.toString())) {
            throw new TrinoException(NOT_SUPPORTED, "SET COLLATION not supported by client");
        }

        if (statement.getCollation().isEmpty()) {
            stateMachine.resetCollation();
            return immediateVoidFuture();
        }

        Expression collationExpression = statement.getCollation().get();
        String name = collationExpression instanceof Identifier identifier
                ? canonicalize(identifier)
                : collationName(collationExpression, statement, stateMachine, parameters, warningCollector);
        Collation collation = collationRegistry().findCollation(name)
                .orElseThrow(() -> semanticException(COLLATION_NOT_FOUND, collationExpression, "Collation not found: %s", name));
        stateMachine.setSetCollation(collation.name());
        return immediateVoidFuture();
    }

    // The value of a character string is the collation name itself, without the spaces around it
    // (19.10 GR 1): it is not an identifier, so it is neither delimited nor case-folded
    private String collationName(
            Expression expression,
            SetCollation statement,
            QueryStateMachine stateMachine,
            List<Expression> parameters,
            WarningCollector warningCollector)
    {
        Map<NodeRef<Parameter>, Expression> parameterLookup = bindParameters(statement, parameters);
        Type type = createConstantAnalyzer(plannerContext, accessControl, stateMachine.getSession(), parameterLookup, warningCollector)
                .analyze(expression, Scope.create());
        if (!(type instanceof VarcharType || type instanceof CharType)) {
            throw semanticException(TYPE_MISMATCH, expression, "Expected a character string collation name, but '%s' has %s type", expression, type.getDisplayName());
        }
        Object value = evaluateConstant(expression, type, parameterLookup, plannerContext, stateMachine.getSession(), accessControl);
        if (value == null) {
            throw semanticException(INVALID_ARGUMENTS, expression, "Collation name is null");
        }
        return CharMatcher.is(' ').trimFrom(((Slice) value).toStringUtf8());
    }
}
