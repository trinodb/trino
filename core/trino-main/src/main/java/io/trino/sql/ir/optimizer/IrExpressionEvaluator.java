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
                    .findVirtual(IrExpressionEvaluator.class, "evaluate", methodType(Object.class, Session.class, Expression.class, Map.class, Map.class, Object[].class));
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
        return evaluate(expression, session, bindings, new HashMap<>());
    }

    private Object evaluate(Expression expression, Session session, Map<String, Object> bindings, Map<ResolvedFunction, PreparedInvocation> preparedInvocations)
    {
        return switch (expression) {
            case Array e -> evaluateInternal(e, session, bindings, preparedInvocations);
            case Bind e -> evaluateInternal(e, session, bindings, preparedInvocations);
            case Call e -> evaluateInternal(e, session, bindings, preparedInvocations);
            case Case e -> evaluateInternal(e, session, bindings, preparedInvocations);
            case Cast e -> evaluateInternal(e, session, bindings, preparedInvocations);
            case Coalesce e -> evaluateInternal(e, session, bindings, preparedInvocations);
            case Constant e -> e.value();
            case FieldReference e -> evaluateInternal(e, session, bindings, preparedInvocations);
            case In e -> evaluateInternal(e, session, bindings, preparedInvocations);
            case IsNull e -> evaluateInternal(e, session, bindings, preparedInvocations);
            case Lambda e -> makeLambdaInvoker(session, e, preparedInvocations);
            case Let e -> evaluateInternal(e, session, bindings, preparedInvocations);
            case Logical e -> evaluateInternal(e, session, bindings, preparedInvocations);
            case Reference reference -> bindings.get(reference.name());
            case Row e -> evaluateInternal(e, session, bindings, preparedInvocations);
            case Match e -> evaluateInternal(e, session, bindings, preparedInvocations);
        };
    }

    private Object evaluateInternal(Let let, Session session, Map<String, Object> assignments, Map<ResolvedFunction, PreparedInvocation> preparedInvocations)
    {
        Object boundValue = evaluate(let.value(), session, assignments, preparedInvocations);
        Map<String, Object> extended = new HashMap<>(assignments);
        extended.put(let.name().name(), boundValue);
        return evaluate(let.body(), session, extended, preparedInvocations);
    }

    private Object evaluateInternal(Bind bind, Session session, Map<String, Object> assignments, Map<ResolvedFunction, PreparedInvocation> preparedInvocations)
    {
        Map<String, Constant> bindings = new HashMap<>();

        for (int i = 0; i < bind.values().size(); i++) {
            Symbol argument = bind.function().arguments().get(i);
            Object value = evaluate(bind.values().get(i), session, assignments, preparedInvocations);
            bindings.put(argument.name(), new Constant(argument.type(), value));
        }

        return makeLambdaInvoker(
                session,
                new Lambda(
                        bind.function().arguments().subList(bind.values().size(), bind.function().arguments().size()),
                        substituteBindings(bind.function().body(), bindings)),
                preparedInvocations);
    }

    private Expression substituteBindings(Expression expression, Map<String, Constant> bindings)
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

    private Object evaluateInternal(Match expression, Session session, Map<String, Object> bindings, Map<ResolvedFunction, PreparedInvocation> preparedInvocations)
    {
        Expression operand = expression.operand();
        Object value = evaluate(operand, session, bindings, preparedInvocations);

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
                clauseBindings.put(arguments.get(i).name(), evaluate(bind.values().get(i), session, bindings, preparedInvocations));
            }
            clauseBindings.put(arguments.getLast().name(), value);

            if (Boolean.TRUE.equals(evaluate(lambda.body(), session, clauseBindings, preparedInvocations))) {
                return evaluate(clause.result(), session, bindings, preparedInvocations);
            }
        }

        return evaluate(expression.defaultValue(), session, bindings, preparedInvocations);
    }

    private Object evaluateInternal(Row expression, Session session, Map<String, Object> bindings, Map<ResolvedFunction, PreparedInvocation> preparedInvocations)
    {
        return buildRowValue((RowType) expression.type(), builders -> {
            for (int i = 0; i < expression.items().size(); ++i) {
                writeNativeValue(
                        expression.items().get(i).type(),
                        builders.get(i),
                        evaluate(expression.items().get(i), session, bindings, preparedInvocations));
            }
        });
    }

    private Object evaluateInternal(Logical expression, Session session, Map<String, Object> bindings, Map<ResolvedFunction, PreparedInvocation> preparedInvocations)
    {
        Boolean shortCircuit = switch (expression.operator()) {
            case AND -> Boolean.FALSE;
            case OR -> Boolean.TRUE;
        };

        boolean hasNull = false;
        for (Expression term : expression.terms()) {
            Object value = evaluate(term, session, bindings, preparedInvocations);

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

    private Object evaluateInternal(IsNull expression, Session session, Map<String, Object> bindings, Map<ResolvedFunction, PreparedInvocation> preparedInvocations)
    {
        return evaluate(expression.value(), session, bindings, preparedInvocations) == null;
    }

    private Object evaluateInternal(In expression, Session session, Map<String, Object> bindings, Map<ResolvedFunction, PreparedInvocation> preparedInvocations)
    {
        Object value = evaluate(expression.value(), session, bindings, preparedInvocations);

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
                .map(item -> evaluate(item, session, bindings, preparedInvocations))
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

    private Object evaluateInternal(FieldReference expression, Session session, Map<String, Object> bindings, Map<ResolvedFunction, PreparedInvocation> preparedInvocations)
    {
        SqlRow row = (SqlRow) evaluate(expression.base(), session, bindings, preparedInvocations);
        if (row == null) {
            return null;
        }
        return readNativeValue(expression.type(), row.getRawFieldBlock(expression.field()), row.getRawIndex());
    }

    private Object evaluateInternal(Coalesce expression, Session session, Map<String, Object> bindings, Map<ResolvedFunction, PreparedInvocation> preparedInvocations)
    {
        for (Expression operand : expression.operands()) {
            Object value = evaluate(operand, session, bindings, preparedInvocations);
            if (value != null) {
                return value;
            }
        }

        return null;
    }

    private Object evaluateInternal(Cast cast, Session session, Map<String, Object> bindings, Map<ResolvedFunction, PreparedInvocation> preparedInvocations)
    {
        return functionInvoker.invoke(
                metadata.getCoercion(getCharVarcharCoercion(session), cast.expression().type(), cast.type()),
                session.toConnectorSession(),
                singletonList(evaluate(cast.expression(), session, bindings, preparedInvocations)));
    }

    private Object evaluateInternal(Case expression, Session session, Map<String, Object> bindings, Map<ResolvedFunction, PreparedInvocation> preparedInvocations)
    {
        for (WhenClause whenClause : expression.whenClauses()) {
            Object operand = evaluate(whenClause.operand(), session, bindings, preparedInvocations);

            if (Boolean.TRUE.equals(operand)) {
                return evaluate(whenClause.result(), session, bindings, preparedInvocations);
            }
        }

        return evaluate(expression.defaultValue(), session, bindings, preparedInvocations);
    }

    private Object evaluateInternal(Call call, Session session, Map<String, Object> bindings, Map<ResolvedFunction, PreparedInvocation> preparedInvocations)
    {
        List<Object> evaluatedArguments = call.arguments().stream()
                .map(argument -> evaluate(argument, session, bindings, preparedInvocations))
                .toList();
        if (call.function().partialApplication().isPresent()) {
            PreparedInvocation prepared = preparedInvocations.computeIfAbsent(call.function(), functionInvoker::prepare);
            return functionInvoker.invoke(call.function(), session.toConnectorSession(), evaluatedArguments, prepared);
        }
        return functionInvoker.invoke(call.function(), session.toConnectorSession(), evaluatedArguments);
    }

    private MethodHandle makeLambdaInvoker(Session session, Lambda lambda, Map<ResolvedFunction, PreparedInvocation> preparedInvocations)
    {
        Map<String, Integer> mappings = new HashMap<>();
        for (int i = 0; i < lambda.arguments().size(); i++) {
            mappings.put(lambda.arguments().get(i).name(), i);
        }

        return LAMBDA_EVALUATOR.bindTo(this)
                .bindTo(session)
                .bindTo(lambda.body())
                .bindTo(mappings)
                .bindTo(preparedInvocations)
                .asVarargsCollector(Object[].class);
    }

    private Object evaluate(Session session, Expression body, Map<String, Integer> mappings, Map<ResolvedFunction, PreparedInvocation> preparedInvocations, Object... arguments)
    {
        Map<String, Object> bindings = new HashMap<>();
        for (Entry<String, Integer> entry : mappings.entrySet()) {
            bindings.put(entry.getKey(), arguments[entry.getValue()]);
        }

        return evaluate(body, session, bindings, preparedInvocations);
    }

    private Object evaluateInternal(Array expression, Session session, Map<String, Object> bindings, Map<ResolvedFunction, PreparedInvocation> preparedInvocations)
    {
        List<Object> values = expression.elements().stream()
                .map(e -> evaluate(e, session, bindings, preparedInvocations))
                .toList();

        BlockBuilder builder = expression.elementType().createBlockBuilder(null, values.size());
        for (Object element : values) {
            writeNativeValue(expression.elementType(), builder, element);
        }

        return builder.build();
    }
}
