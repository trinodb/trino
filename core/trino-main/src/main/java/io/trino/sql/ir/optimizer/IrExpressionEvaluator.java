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
package io.trino.sql.ir.optimizer;

import com.google.common.collect.ImmutableList;
import io.trino.Session;
import io.trino.metadata.Metadata;
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.SqlRow;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.type.RowType;
import io.trino.sql.InterpretedFunctionInvoker;
import io.trino.sql.InterpretedFunctionInvoker.PreparedInvocation;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Array;
import io.trino.sql.ir.Bind;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.ExpressionRewriter;
import io.trino.sql.ir.ExpressionTreeRewriter;
import io.trino.sql.ir.FieldReference;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Let;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Match;
import io.trino.sql.ir.MatchClause;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.Row;
import io.trino.sql.ir.WhenClause;
import io.trino.sql.planner.Symbol;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.util.Arrays;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;

import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.spi.block.RowValueBuilder.buildRowValue;
import static io.trino.spi.function.OperatorType.EQUAL;
import static io.trino.spi.type.TypeUtils.readNativeValue;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static java.lang.invoke.MethodType.methodType;
import static java.util.Collections.singletonList;

public class IrExpressionEvaluator
{
    private static final MethodHandle LAMBDA_EVALUATOR;

    static {
        try {
            LAMBDA_EVALUATOR = MethodHandles.lookup()
                    .findVirtual(Evaluation.class, "evaluate", methodType(Object.class, Expression.class, Map.class, Object[].class));
        }
        catch (ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }

    private final InterpretedFunctionInvoker functionInvoker;
    private final Metadata metadata;

    public IrExpressionEvaluator(PlannerContext context)
    {
        metadata = context.getMetadata();
        functionInvoker = new InterpretedFunctionInvoker(context.getFunctionManager());
    }

    public Object evaluate(Expression expression, Session session, Map<String, Object> bindings)
    {
        return new Evaluation(session).evaluate(expression, bindings);
    }

    private final class Evaluation
    {
        private final Session session;
        private final Map<ResolvedFunction, PreparedInvocation> sharedInvocations = new HashMap<>();
        private final Map<Call, PreparedInvocation> perInstanceInvocations = new IdentityHashMap<>();

        private Evaluation(Session session)
        {
            this.session = session;
        }

        private Object evaluate(Expression expression, Map<String, Object> bindings)
        {
            return switch (expression) {
                case Array e -> evaluateInternal(e, bindings);
                case Bind e -> evaluateInternal(e, bindings);
                case Call e -> evaluateInternal(e, bindings);
                case Case e -> evaluateInternal(e, bindings);
                case Cast e -> evaluateInternal(e, bindings);
                case Coalesce e -> evaluateInternal(e, bindings);
                case Constant e -> e.value();
                case FieldReference e -> evaluateInternal(e, bindings);
                case In e -> evaluateInternal(e, bindings);
                case IsNull e -> evaluateInternal(e, bindings);
                case Lambda e -> makeLambdaInvoker(e);
                case Let e -> evaluateInternal(e, bindings);
                case Logical e -> evaluateInternal(e, bindings);
                case Reference reference -> bindings.get(reference.name());
                case Row e -> evaluateInternal(e, bindings);
                case Match e -> evaluateInternal(e, bindings);
            };
        }

        private Object evaluateInternal(Let let, Map<String, Object> assignments)
        {
            Object boundValue = evaluate(let.value(), assignments);
            Map<String, Object> extended = new HashMap<>(assignments);
            extended.put(let.name().name(), boundValue);
            return evaluate(let.body(), extended);
        }

        private Object evaluateInternal(Bind bind, Map<String, Object> assignments)
        {
            Map<String, Constant> bindings = new HashMap<>();

            for (int i = 0; i < bind.values().size(); i++) {
                Symbol argument = bind.function().arguments().get(i);
                Object value = evaluate(bind.values().get(i), assignments);
                bindings.put(argument.name(), new Constant(argument.type(), value));
            }

            return makeLambdaInvoker(
                    new Lambda(
                            bind.function().arguments().subList(bind.values().size(), bind.function().arguments().size()),
                            substituteBindings(bind.function().body(), bindings)));
        }

        private Object evaluateInternal(Match expression, Map<String, Object> bindings)
        {
            Expression operand = expression.operand();
            Object value = evaluate(operand, bindings);

            for (MatchClause clause : expression.clauses()) {
                Lambda lambda = clause.lambda();
                Bind bind = clause.bind();
                List<Symbol> arguments = lambda.arguments();
                // After LambdaCaptureDesugaringRewriter, the leading args are captured symbols and the
                // final arg is the operand-bound parameter — bind both into clauseBindings so the body
                // can reference everything by name.
                Map<String, Object> clauseBindings = new HashMap<>(bindings);
                int captureCount = bind == null ? 0 : bind.values().size();
                for (int i = 0; i < captureCount; i++) {
                    clauseBindings.put(arguments.get(i).name(), evaluate(bind.values().get(i), bindings));
                }
                clauseBindings.put(arguments.getLast().name(), value);

                if (Boolean.TRUE.equals(evaluate(lambda.body(), clauseBindings))) {
                    return evaluate(clause.result(), bindings);
                }
            }

            return evaluate(expression.defaultValue(), bindings);
        }

        private Object evaluateInternal(Row expression, Map<String, Object> bindings)
        {
            return buildRowValue((RowType) expression.type(), builders -> {
                for (int i = 0; i < expression.items().size(); ++i) {
                    writeNativeValue(
                            expression.items().get(i).type(),
                            builders.get(i),
                            evaluate(expression.items().get(i), bindings));
                }
            });
        }

        private Object evaluateInternal(Logical expression, Map<String, Object> bindings)
        {
            Boolean shortCircuit = switch (expression.operator()) {
                case AND -> Boolean.FALSE;
                case OR -> Boolean.TRUE;
            };

            boolean hasNull = false;
            for (Expression term : expression.terms()) {
                Object value = evaluate(term, bindings);

                if (shortCircuit.equals(value)) {
                    return shortCircuit;
                }

                if (value == null) {
                    hasNull = true;
                }
            }

            if (hasNull) {
                return null;
            }

            return !shortCircuit;
        }

        private Object evaluateInternal(IsNull expression, Map<String, Object> bindings)
        {
            return evaluate(expression.value(), bindings) == null;
        }

        private Object evaluateInternal(In expression, Map<String, Object> bindings)
        {
            Object value = evaluate(expression.value(), bindings);

            if (expression.valueList().isEmpty()) {
                // an empty IN list is an empty disjunction, i.e. false, regardless of the value
                return false;
            }

            if (value == null) {
                return null;
            }

            ConnectorSession connectorSession = session.toConnectorSession();
            ResolvedFunction equals = metadata.resolveOperator(getCharVarcharCoercion(session), EQUAL, ImmutableList.of(expression.value().type(), expression.value().type()));

            boolean hasNull = false;

            List<Object> candidates = expression.valueList().stream()
                    .map(item -> evaluate(item, bindings))
                    .toList();

            for (Object candidate : candidates) {
                Object result = functionInvoker.invoke(equals, connectorSession, Arrays.asList(value, candidate));
                if (Boolean.TRUE.equals(result)) {
                    return true;
                }

                if (result == null) {
                    hasNull = true;
                }
            }

            return hasNull ? null : false;
        }

        private Object evaluateInternal(FieldReference expression, Map<String, Object> bindings)
        {
            SqlRow row = (SqlRow) evaluate(expression.base(), bindings);
            if (row == null) {
                return null;
            }
            return readNativeValue(expression.type(), row.getRawFieldBlock(expression.field()), row.getRawIndex());
        }

        private Object evaluateInternal(Coalesce expression, Map<String, Object> bindings)
        {
            for (Expression operand : expression.operands()) {
                Object value = evaluate(operand, bindings);
                if (value != null) {
                    return value;
                }
            }

            return null;
        }

        private Object evaluateInternal(Cast cast, Map<String, Object> bindings)
        {
            return functionInvoker.invoke(
                    metadata.getCoercion(getCharVarcharCoercion(session), cast.expression().type(), cast.type()),
                    session.toConnectorSession(),
                    singletonList(evaluate(cast.expression(), bindings)));
        }

        private Object evaluateInternal(Case expression, Map<String, Object> bindings)
        {
            for (WhenClause whenClause : expression.whenClauses()) {
                Object operand = evaluate(whenClause.operand(), bindings);

                if (Boolean.TRUE.equals(operand)) {
                    return evaluate(whenClause.result(), bindings);
                }
            }

            return evaluate(expression.defaultValue(), bindings);
        }

        private Object evaluateInternal(Call call, Map<String, Object> bindings)
        {
            List<Object> evaluatedArguments = call.arguments().stream()
                    .map(argument -> evaluate(argument, bindings))
                    .toList();
            if (call.function().partialApplication().isPresent()) {
                return functionInvoker.invoke(
                        call.function(),
                        session.toConnectorSession(),
                        evaluatedArguments,
                        () -> preparePartialInvocation(call));
            }
            return functionInvoker.invoke(call.function(), session.toConnectorSession(), evaluatedArguments);
        }

        private PreparedInvocation preparePartialInvocation(Call call)
        {
            PreparedInvocation cached = perInstanceInvocations.get(call);
            if (cached != null) {
                return cached;
            }
            cached = sharedInvocations.get(call.function());
            if (cached != null) {
                return cached;
            }
            PreparedInvocation prepared = functionInvoker.prepare(call.function());
            if (prepared.implementation().getInstanceFactory().isPresent()) {
                perInstanceInvocations.put(call, prepared);
            }
            else {
                sharedInvocations.put(call.function(), prepared);
            }
            return prepared;
        }

        private MethodHandle makeLambdaInvoker(Lambda lambda)
        {
            Map<String, Integer> mappings = new HashMap<>();
            for (int i = 0; i < lambda.arguments().size(); i++) {
                mappings.put(lambda.arguments().get(i).name(), i);
            }

            return LAMBDA_EVALUATOR.bindTo(this)
                    .bindTo(lambda.body())
                    .bindTo(mappings)
                    .asVarargsCollector(Object[].class);
        }

        private Object evaluate(Expression body, Map<String, Integer> mappings, Object... arguments)
        {
            Map<String, Object> bindings = new HashMap<>();
            for (Entry<String, Integer> entry : mappings.entrySet()) {
                bindings.put(entry.getKey(), arguments[entry.getValue()]);
            }

            return evaluate(body, bindings);
        }

        private Object evaluateInternal(Array expression, Map<String, Object> bindings)
        {
            List<Object> values = expression.elements().stream()
                    .map(e -> evaluate(e, bindings))
                    .toList();

            BlockBuilder builder = expression.elementType().createBlockBuilder(null, values.size());
            for (Object element : values) {
                writeNativeValue(expression.elementType(), builder, element);
            }

            return builder.build();
        }
    }

    private static Expression substituteBindings(Expression expression, Map<String, Constant> bindings)
    {
        ExpressionTreeRewriter<Void> rewriter = new ExpressionTreeRewriter<>(
                new ExpressionRewriter<>()
                {
                    @Override
                    public Expression rewriteReference(Reference reference, Void context, ExpressionTreeRewriter<Void> treeRewriter)
                    {
                        Constant constant = bindings.get(reference.name());
                        return constant == null ? reference : constant;
                    }
                });

        return rewriter.rewrite(expression, null);
    }
}
