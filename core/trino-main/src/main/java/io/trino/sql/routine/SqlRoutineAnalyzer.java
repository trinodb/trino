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
package io.trino.sql.routine;

import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.execution.warnings.WarningCollector;
import io.trino.metadata.ResolvedFunction;
import io.trino.security.AccessControl;
import io.trino.spi.function.FunctionId;
import io.trino.spi.function.FunctionMetadata;
import io.trino.spi.function.Signature;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeDescriptor;
import io.trino.spi.type.TypeNotFoundException;
import io.trino.sql.PlannerContext;
import io.trino.sql.analyzer.Analysis;
import io.trino.sql.analyzer.CorrelationSupport;
import io.trino.sql.analyzer.ExpressionAnalyzer;
import io.trino.sql.analyzer.Field;
import io.trino.sql.analyzer.QueryType;
import io.trino.sql.analyzer.RelationId;
import io.trino.sql.analyzer.RelationType;
import io.trino.sql.analyzer.Scope;
import io.trino.sql.tree.AssignmentStatement;
import io.trino.sql.tree.BinaryLiteral;
import io.trino.sql.tree.BooleanLiteral;
import io.trino.sql.tree.CaseStatement;
import io.trino.sql.tree.CaseStatementWhenClause;
import io.trino.sql.tree.CollatedDataType;
import io.trino.sql.tree.CommentCharacteristic;
import io.trino.sql.tree.CompoundStatement;
import io.trino.sql.tree.ControlStatement;
import io.trino.sql.tree.CurrentCatalog;
import io.trino.sql.tree.CurrentDate;
import io.trino.sql.tree.CurrentPath;
import io.trino.sql.tree.CurrentSchema;
import io.trino.sql.tree.CurrentTime;
import io.trino.sql.tree.CurrentTimestamp;
import io.trino.sql.tree.CurrentUser;
import io.trino.sql.tree.DataType;
import io.trino.sql.tree.DecimalLiteral;
import io.trino.sql.tree.DeterministicCharacteristic;
import io.trino.sql.tree.DoubleLiteral;
import io.trino.sql.tree.ElseClause;
import io.trino.sql.tree.ElseIfClause;
import io.trino.sql.tree.Expression;
import io.trino.sql.tree.ExpressionRewriter;
import io.trino.sql.tree.ExpressionTreeRewriter;
import io.trino.sql.tree.FunctionCall;
import io.trino.sql.tree.FunctionSpecification;
import io.trino.sql.tree.GenericLiteral;
import io.trino.sql.tree.Identifier;
import io.trino.sql.tree.IfStatement;
import io.trino.sql.tree.IntervalLiteral;
import io.trino.sql.tree.IterateStatement;
import io.trino.sql.tree.LanguageCharacteristic;
import io.trino.sql.tree.LeaveStatement;
import io.trino.sql.tree.Literal;
import io.trino.sql.tree.LocalTime;
import io.trino.sql.tree.LocalTimestamp;
import io.trino.sql.tree.LongLiteral;
import io.trino.sql.tree.LoopStatement;
import io.trino.sql.tree.Node;
import io.trino.sql.tree.NodeLocation;
import io.trino.sql.tree.NodeRef;
import io.trino.sql.tree.NullInputCharacteristic;
import io.trino.sql.tree.NullLiteral;
import io.trino.sql.tree.ParameterDeclaration;
import io.trino.sql.tree.PropertiesCharacteristic;
import io.trino.sql.tree.Property;
import io.trino.sql.tree.RepeatStatement;
import io.trino.sql.tree.ReturnStatement;
import io.trino.sql.tree.ReturnsClause;
import io.trino.sql.tree.SecurityCharacteristic;
import io.trino.sql.tree.SecurityCharacteristic.Security;
import io.trino.sql.tree.SimpleCaseExpression;
import io.trino.sql.tree.StringLiteral;
import io.trino.sql.tree.VariableDeclaration;
import io.trino.sql.tree.WhenClause;
import io.trino.sql.tree.WhileStatement;
import io.trino.type.TypeCoercion;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.spi.StandardErrorCode.ALREADY_EXISTS;
import static io.trino.spi.StandardErrorCode.INVALID_ARGUMENTS;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_PROPERTY;
import static io.trino.spi.StandardErrorCode.MISSING_RETURN;
import static io.trino.spi.StandardErrorCode.NOT_FOUND;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.StandardErrorCode.SYNTAX_ERROR;
import static io.trino.spi.StandardErrorCode.TYPE_MISMATCH;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.sql.analyzer.SemanticExceptions.semanticException;
import static io.trino.sql.analyzer.TypeDescriptorTranslator.toTypeDescriptor;
import static io.trino.type.collation.Collations.withoutCollations;
import static java.lang.String.format;
import static java.util.Collections.nCopies;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;

public class SqlRoutineAnalyzer
{
    private final PlannerContext plannerContext;
    private final WarningCollector warningCollector;

    public SqlRoutineAnalyzer(PlannerContext plannerContext, WarningCollector warningCollector)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
        this.warningCollector = requireNonNull(warningCollector, "warningCollector is null");
    }

    public static FunctionMetadata extractFunctionMetadata(FunctionId functionId, FunctionSpecification function)
    {
        validateLanguage(function);

        String functionName = getFunctionName(function);
        Signature.Builder signatureBuilder = Signature.builder()
                .returnType(toTypeDescriptor(function.getReturnsClause().getReturnType()));

        validateArguments(function);
        rejectCollatedType(function.getReturnsClause().getReturnType());
        for (ParameterDeclaration parameter : function.getParameters()) {
            rejectCollatedType(parameter.getType());
            signatureBuilder.argumentType(toTypeDescriptor(parameter.getType()), parameter.getName().orElseThrow().getValue());
        }
        Signature signature = signatureBuilder.build();

        FunctionMetadata.Builder builder = FunctionMetadata.scalarBuilder(functionName)
                .functionId(functionId)
                .signature(signature)
                .nullable()
                .argumentNullability(nCopies(signature.getArgumentTypes().size(), isCalledOnNull(function)))
                .description(getComment(function).orElse(""));

        if (!isDeterministic(function)) {
            builder.nondeterministic();
        }

        validateSecurity(function);

        return builder.build();
    }

    public SqlRoutineAnalysis analyze(Session session, AccessControl accessControl, FunctionSpecification function)
    {
        checkArgument(getLanguageName(function).equalsIgnoreCase("SQL"), "function language must be SQL");
        ControlStatement statement = function.getStatement().orElseThrow();

        String functionName = getFunctionName(function);

        boolean calledOnNull = isCalledOnNull(function);
        Optional<String> comment = getComment(function);

        ReturnsClause returnsClause = function.getReturnsClause();
        Type returnType = getType(returnsClause, returnsClause.getReturnType());

        Map<String, Type> arguments = getArguments(function);

        validateReturn(statement);

        StatementVisitor visitor = new StatementVisitor(session, accessControl, returnType);
        visitor.process(statement, new Context(arguments, Set.of()));

        Analysis analysis = visitor.getAnalysis();

        boolean actuallyDeterministic = analysis.getResolvedFunctions().stream().allMatch(ResolvedFunction::deterministic);

        boolean declaredDeterministic = isDeterministic(function);
        if (!declaredDeterministic && actuallyDeterministic) {
            throw semanticException(INVALID_ARGUMENTS, function, "Deterministic function declared NOT DETERMINISTIC");
        }
        if (declaredDeterministic && !actuallyDeterministic) {
            throw semanticException(INVALID_ARGUMENTS, function, "Non-deterministic function declared DETERMINISTIC");
        }

        return new SqlRoutineAnalysis(
                functionName,
                arguments,
                returnType,
                calledOnNull,
                actuallyDeterministic,
                comment,
                statement,
                visitor.getAnalysis(),
                visitor.getCaseSelectors());
    }

    private static String getFunctionName(FunctionSpecification function)
    {
        String name = function.getName().getSuffix();
        if (name.contains("@") || name.contains("$")) {
            throw semanticException(NOT_SUPPORTED, function, "Function name cannot contain '@' or '$'");
        }
        return name;
    }

    private Type getType(Node node, DataType type)
    {
        try {
            return plannerContext.getTypeManager().getType(toTypeDescriptor(type));
        }
        catch (TypeNotFoundException e) {
            throw semanticException(TYPE_MISMATCH, node, "Unknown type: %s", type);
        }
    }

    private Map<String, Type> getArguments(FunctionSpecification function)
    {
        validateArguments(function);

        Map<String, Type> arguments = new LinkedHashMap<>();
        for (ParameterDeclaration parameter : function.getParameters()) {
            arguments.put(
                    identifierValue(parameter.getName().orElseThrow()),
                    getType(parameter, parameter.getType()));
        }
        return arguments;
    }

    /// Fails for a collated character string type in a routine signature. Passing a value to a
    /// collated parameter would assign it the parameter's collation (ISO/IEC 9075-2 9.18), which
    /// function resolution does not implement.
    private static void rejectCollatedType(DataType type)
    {
        if (containsCollatedType(type)) {
            throw semanticException(NOT_SUPPORTED, type, "Collated types are not supported in function signatures: %s", type);
        }
    }

    private static boolean containsCollatedType(Node node)
    {
        return node instanceof CollatedDataType || node.getChildren().stream().anyMatch(SqlRoutineAnalyzer::containsCollatedType);
    }

    private static void validateArguments(FunctionSpecification function)
    {
        Set<String> argumentNames = new LinkedHashSet<>();
        for (ParameterDeclaration parameter : function.getParameters()) {
            if (parameter.getName().isEmpty()) {
                throw semanticException(INVALID_ARGUMENTS, parameter, "Function parameters must have a name");
            }
            String name = identifierValue(parameter.getName().get());
            if (!argumentNames.add(name)) {
                throw semanticException(INVALID_ARGUMENTS, parameter, "Duplicate function parameter name: %s", name);
            }
        }
    }

    public static Optional<Identifier> getLanguage(FunctionSpecification function)
    {
        List<LanguageCharacteristic> language = function.getRoutineCharacteristics().stream()
                .filter(LanguageCharacteristic.class::isInstance)
                .map(LanguageCharacteristic.class::cast)
                .collect(toImmutableList());

        if (language.size() > 1) {
            throw semanticException(SYNTAX_ERROR, language.get(1), "Multiple language clauses specified");
        }

        return language.stream()
                .map(LanguageCharacteristic::getLanguage)
                .findAny();
    }

    public static String getLanguageName(FunctionSpecification function)
    {
        return getLanguage(function).map(Identifier::getCanonicalValue).orElse("SQL");
    }

    private static void validateLanguage(FunctionSpecification function)
    {
        if (getLanguageName(function).equalsIgnoreCase("SQL")) {
            function.getDefinition().ifPresent(definition -> {
                throw semanticException(SYNTAX_ERROR, definition, "Functions using language 'SQL' must be defined using SQL");
            });
            List<Property> properties = getProperties(function);
            if (!properties.isEmpty()) {
                throw semanticException(INVALID_FUNCTION_PROPERTY, properties.getFirst(), "Function language 'SQL' does not support properties");
            }
        }
        else {
            function.getStatement().ifPresent(statement -> {
                throw semanticException(SYNTAX_ERROR, statement, "Only functions using language 'SQL' may be defined using SQL");
            });
            function.getRoutineCharacteristics().stream()
                    .filter(SecurityCharacteristic.class::isInstance)
                    .findFirst()
                    .ifPresent(security -> {
                        throw semanticException(NOT_SUPPORTED, security, "Only functions using language 'SQL' may declare security");
                    });
        }
    }

    private static boolean isDeterministic(FunctionSpecification function)
    {
        List<DeterministicCharacteristic> deterministic = function.getRoutineCharacteristics().stream()
                .filter(DeterministicCharacteristic.class::isInstance)
                .map(DeterministicCharacteristic.class::cast)
                .collect(toImmutableList());

        if (deterministic.size() > 1) {
            throw semanticException(SYNTAX_ERROR, deterministic.get(1), "Multiple deterministic clauses specified");
        }

        return deterministic.stream()
                .map(DeterministicCharacteristic::isDeterministic)
                .findAny()
                .orElse(true);
    }

    private static boolean isCalledOnNull(FunctionSpecification function)
    {
        List<NullInputCharacteristic> nullInput = function.getRoutineCharacteristics().stream()
                .filter(NullInputCharacteristic.class::isInstance)
                .map(NullInputCharacteristic.class::cast)
                .collect(toImmutableList());

        if (nullInput.size() > 1) {
            throw semanticException(SYNTAX_ERROR, nullInput.get(1), "Multiple null-call clauses specified");
        }

        return nullInput.stream()
                .map(NullInputCharacteristic::isCalledOnNull)
                .findAny()
                .orElse(true);
    }

    public static boolean isRunAsInvoker(FunctionSpecification function)
    {
        List<SecurityCharacteristic> security = function.getRoutineCharacteristics().stream()
                .filter(SecurityCharacteristic.class::isInstance)
                .map(SecurityCharacteristic.class::cast)
                .collect(toImmutableList());

        if (security.size() > 1) {
            throw semanticException(SYNTAX_ERROR, security.get(1), "Multiple security clauses specified");
        }

        return security.stream()
                .map(SecurityCharacteristic::getSecurity)
                .map(Security.INVOKER::equals)
                .findAny()
                .orElse(false);
    }

    private static void validateSecurity(FunctionSpecification function)
    {
        isRunAsInvoker(function);
    }

    private static Optional<String> getComment(FunctionSpecification function)
    {
        List<CommentCharacteristic> comment = function.getRoutineCharacteristics().stream()
                .filter(CommentCharacteristic.class::isInstance)
                .map(CommentCharacteristic.class::cast)
                .collect(toImmutableList());

        if (comment.size() > 1) {
            throw semanticException(SYNTAX_ERROR, comment.get(1), "Multiple comment clauses specified");
        }

        return comment.stream()
                .map(CommentCharacteristic::getComment)
                .findAny();
    }

    public static List<Property> getProperties(FunctionSpecification function)
    {
        List<PropertiesCharacteristic> properties = function.getRoutineCharacteristics().stream()
                .filter(PropertiesCharacteristic.class::isInstance)
                .map(PropertiesCharacteristic.class::cast)
                .toList();

        if (properties.size() > 1) {
            throw semanticException(SYNTAX_ERROR, properties.get(1), "Multiple properties clauses specified");
        }

        return properties.stream()
                .map(PropertiesCharacteristic::getProperties)
                .flatMap(List::stream)
                .collect(toImmutableList());
    }

    private static void validateReturn(ControlStatement statement)
    {
        switch (statement) {
            case ReturnStatement _ -> {}
            case CompoundStatement body -> {
                if (!alwaysReturns(body)) {
                    throw semanticException(MISSING_RETURN, body, "Function must end in a RETURN statement");
                }
            }
            default -> throw new IllegalArgumentException("Invalid function statement: " + statement);
        }
    }

    // Determines whether a statement is guaranteed to execute a RETURN on every path through it.
    // Loops are never considered exhaustive, since a LEAVE can exit one before its body reaches a RETURN.
    private static boolean alwaysReturns(ControlStatement statement)
    {
        return switch (statement) {
            case ReturnStatement _ -> true;
            case CompoundStatement body -> alwaysReturns(body.getStatements());
            case IfStatement ifStatement -> ifStatement.getElseClause().isPresent() &&
                    alwaysReturns(ifStatement.getStatements()) &&
                    ifStatement.getElseIfClauses().stream().allMatch(clause -> alwaysReturns(clause.getStatements())) &&
                    alwaysReturns(ifStatement.getElseClause().orElseThrow().getStatements());
            case CaseStatement caseStatement -> caseStatement.getElseClause().isPresent() &&
                    caseStatement.getWhenClauses().stream().allMatch(clause -> alwaysReturns(clause.getStatements())) &&
                    alwaysReturns(caseStatement.getElseClause().orElseThrow().getStatements());
            default -> false;
        };
    }

    private static boolean alwaysReturns(List<ControlStatement> statements)
    {
        return !statements.isEmpty() && alwaysReturns(statements.getLast());
    }

    private class StatementVisitor
    {
        public void process(Node root, Context context)
        {
            switch (root) {
                case AssignmentStatement node -> visitAssignmentStatement(node, context);
                case CaseStatement node -> visitCaseStatement(node, context);
                case CompoundStatement node -> visitCompoundStatement(node, context);
                case ElseClause node -> analyzeNodes(context, node.getStatements());
                case ElseIfClause node -> visitElseIfClause(node, context);
                case IfStatement node -> visitIfStatement(node, context);
                case IterateStatement node -> verifyLabelExists(context, node.getLabel());
                case LeaveStatement node -> verifyLabelExists(context, node.getLabel());
                case LoopStatement node -> visitLoopStatement(node, context);
                case RepeatStatement node -> visitRepeatStatement(node, context);
                case ReturnStatement node -> analyzeStoreAssignment(context, node.getValue(), returnType, "Value of RETURN");
                case WhileStatement node -> visitWhileStatement(node, context);
                default -> throw new UnsupportedOperationException("Analysis not yet implemented: " + root);
            }
        }

        private final Session session;
        private final AccessControl accessControl;
        private final Type returnType;

        private final Analysis analysis = new Analysis(null, ImmutableMap.of(), QueryType.OTHERS);
        private final TypeCoercion typeCoercion;
        // for each CASE statement with a value, the CASE expression that selects its branch
        private final Map<NodeRef<CaseStatement>, SimpleCaseExpression> caseSelectors = new HashMap<>();

        public StatementVisitor(Session session, AccessControl accessControl, Type returnType)
        {
            this.session = requireNonNull(session, "session is null");
            this.accessControl = requireNonNull(accessControl, "accessControl is null");
            this.returnType = requireNonNull(returnType, "returnType is null");
            this.typeCoercion = new TypeCoercion(plannerContext.getTypeManager()::getType, getCharVarcharCoercion(session));
        }

        public Analysis getAnalysis()
        {
            return analysis;
        }

        public Map<NodeRef<CaseStatement>, SimpleCaseExpression> getCaseSelectors()
        {
            return caseSelectors;
        }

        private void visitCompoundStatement(CompoundStatement node, Context context)
        {
            Context newContext = context.newScope();

            for (VariableDeclaration declaration : node.getVariableDeclarations()) {
                Type type = getType(declaration, declaration.getType());
                analysis.addType(declaration.getType(), type);
                declaration.getDefaultValue().ifPresent(value ->
                        analyzeStoreAssignment(newContext, value, type, "Value of DEFAULT"));

                for (Identifier name : declaration.getNames()) {
                    if (newContext.variables().put(identifierValue(name), type) != null) {
                        throw semanticException(ALREADY_EXISTS, name, "Variable already declared in this scope: %s", name);
                    }
                }
            }

            analyzeNodes(newContext, node.getStatements());
        }

        private void visitIfStatement(IfStatement node, Context context)
        {
            analyzeExpression(context, node.getExpression(), BOOLEAN, "Condition of IF statement");
            analyzeNodes(context, node.getStatements());
            analyzeNodes(context, node.getElseIfClauses());
            node.getElseClause().ifPresent(statement -> process(statement, context));
        }

        private void visitElseIfClause(ElseIfClause node, Context context)
        {
            analyzeExpression(context, node.getExpression(), BOOLEAN, "Condition of ELSEIF clause");
            analyzeNodes(context, node.getStatements());
        }

        private void visitCaseStatement(CaseStatement node, Context context)
        {
            // when clause condition
            if (node.getExpression().isPresent()) {
                // the statement selects its branch as the CASE expression CASE value WHEN w1 THEN 1
                // WHEN w2 THEN 2 ... ELSE 0 END does (ISO/IEC 9075-4 13.5), so it has the same types,
                // coercions, collations, and char checks, and evaluates the value once
                Expression value = node.getExpression().get();
                // the types of copies of the value and the WHEN values, to report a WHEN value the
                // value cannot be compared with
                Type valueType = analyzeExpression(context, copyExpression(value));
                for (CaseStatementWhenClause whenClause : node.getWhenClauses()) {
                    Type whenType = analyzeExpression(context, copyExpression(whenClause.getExpression()));
                    Function<TypeDescriptor, Type> lookupType = plannerContext.getTypeManager()::getType;
                    if (typeCoercion.getCommonSuperType(withoutCollations(valueType, lookupType), withoutCollations(whenType, lookupType)).isEmpty()) {
                        throw semanticException(TYPE_MISMATCH, whenClause.getExpression(), "WHEN clause value must evaluate to CASE value type %s (actual: %s)", valueType, whenType);
                    }
                }
                List<WhenClause> branches = new ArrayList<>();
                for (int i = 0; i < node.getWhenClauses().size(); i++) {
                    Expression whenValue = node.getWhenClauses().get(i).getExpression();
                    NodeLocation location = location(whenValue);
                    branches.add(new WhenClause(location, whenValue, new LongLiteral(location, String.valueOf(i + 1))));
                }
                SimpleCaseExpression selector = new SimpleCaseExpression(location(node), value, branches, Optional.of(new LongLiteral(location(node), "0")));
                analyzeExpression(context, selector);
                caseSelectors.put(NodeRef.of(node), selector);
            }
            else {
                for (CaseStatementWhenClause whenClause : node.getWhenClauses()) {
                    analyzeExpression(context, whenClause.getExpression(), BOOLEAN, "Condition of WHEN clause");
                }
            }

            // when clause body
            for (CaseStatementWhenClause whenClause : node.getWhenClauses()) {
                analyzeNodes(context, whenClause.getStatements());
            }

            // else clause body
            if (node.getElseClause().isPresent()) {
                process(node.getElseClause().get(), context);
            }
        }

        private void visitWhileStatement(WhileStatement node, Context context)
        {
            Context newContext = context.newScope();
            node.getLabel().ifPresent(name -> defineLabel(newContext, name));
            analyzeExpression(newContext, node.getExpression(), BOOLEAN, "Condition of WHILE statement");
            analyzeNodes(newContext, node.getStatements());
        }

        private void visitRepeatStatement(RepeatStatement node, Context context)
        {
            Context newContext = context.newScope();
            node.getLabel().ifPresent(name -> defineLabel(newContext, name));
            analyzeExpression(newContext, node.getCondition(), BOOLEAN, "Condition of REPEAT statement");
            analyzeNodes(newContext, node.getStatements());
        }

        private void visitLoopStatement(LoopStatement node, Context context)
        {
            Context newContext = context.newScope();
            node.getLabel().ifPresent(name -> defineLabel(newContext, name));
            analyzeNodes(newContext, node.getStatements());
        }

        private void visitAssignmentStatement(AssignmentStatement node, Context context)
        {
            Identifier name = node.getTarget();
            Type targetType = context.variables().get(identifierValue(name));
            if (targetType == null) {
                throw semanticException(NOT_FOUND, name, "Variable cannot be resolved: %s", name);
            }
            analyzeStoreAssignment(context, node.getValue(), targetType, format("Value of SET '%s'", name));
        }

        // RETURN, SET, and a variable's DEFAULT store their value into the declared type (ISO/IEC
        // 9075-2 16.2, ISO/IEC 9075-4 15.5), so a string takes that type's collation: the value's own
        // collation does not decide whether it is assignable, as for a column of a table
        private void analyzeStoreAssignment(Context context, Expression expression, Type targetType, String message)
        {
            Type actualType = analyzeExpression(context, expression);
            if (actualType.equals(targetType)) {
                return;
            }
            if (!typeCoercion.canCoerce(withoutCollations(actualType, plannerContext.getTypeManager()::getType), withoutCollations(targetType, plannerContext.getTypeManager()::getType))) {
                throw semanticException(TYPE_MISMATCH, expression, "%s must evaluate to %s (actual: %s)", message, targetType, actualType);
            }
            addCoercion(expression, targetType);
        }

        private void analyzeExpression(Context context, Expression expression, Type expectedType, String message)
        {
            Type actualType = analyzeExpression(context, expression);
            if (actualType.equals(expectedType)) {
                return;
            }
            if (!typeCoercion.canCoerce(actualType, expectedType)) {
                throw semanticException(TYPE_MISMATCH, expression, "%s must evaluate to %s (actual: %s)", message, expectedType, actualType);
            }

            addCoercion(expression, expectedType);
        }

        private Type analyzeExpression(Context context, Expression expression)
        {
            List<Field> fields = context.variables().entrySet().stream()
                    .map(entry -> Field.newUnqualified(entry.getKey(), entry.getValue()))
                    .collect(toImmutableList());

            Scope scope = Scope.builder()
                    .withRelationType(RelationId.of(expression), new RelationType(fields))
                    .build();

            ExpressionAnalyzer.analyzeExpressionWithoutSubqueries(
                    session,
                    plannerContext,
                    accessControl,
                    scope,
                    analysis,
                    expression,
                    NOT_SUPPORTED,
                    "Queries are not allowed in functions",
                    warningCollector,
                    CorrelationSupport.DISALLOWED);

            return analysis.getType(expression);
        }

        private void addCoercion(Expression expression, Type expectedType)
        {
            analysis.addCoercion(expression, expectedType);
        }

        private void analyzeNodes(Context context, List<? extends Node> statements)
        {
            for (Node statement : statements) {
                process(statement, context);
            }
        }

        private static void defineLabel(Context context, Identifier name)
        {
            if (!context.labels().add(identifierValue(name))) {
                throw semanticException(ALREADY_EXISTS, name, "Label already declared in this scope: %s", name);
            }
        }

        private static void verifyLabelExists(Context context, Identifier name)
        {
            if (!context.labels().contains(identifierValue(name))) {
                throw semanticException(NOT_FOUND, name, "Label not defined: %s", name);
            }
        }
    }

    private record Context(Map<String, Type> variables, Set<String> labels)
    {
        private Context
        {
            variables = new LinkedHashMap<>(variables);
            labels = new LinkedHashSet<>(labels);
        }

        public Context newScope()
        {
            return new Context(variables, labels);
        }
    }

    // a copy of the expression with nodes of its own, so analyzing the copy in another scope leaves
    // the analysis of the original in place: every leaf is copied, so every node above it is rebuilt
    private static Expression copyExpression(Expression expression)
    {
        return ExpressionTreeRewriter.rewriteWith(new ExpressionRewriter<>()
        {
            @Override
            public Expression rewriteIdentifier(Identifier node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
            {
                return new Identifier(location(node), node.getValue(), node.isDelimited());
            }

            @Override
            public Expression rewriteLiteral(Literal node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
            {
                NodeLocation location = location(node);
                return switch (node) {
                    case BinaryLiteral literal -> new BinaryLiteral(location, literal.toHexString());
                    case BooleanLiteral literal -> new BooleanLiteral(location, String.valueOf(literal.getValue()));
                    case DecimalLiteral literal -> new DecimalLiteral(location, literal.getValue());
                    case DoubleLiteral literal -> new DoubleLiteral(location, Double.toString(literal.getValue()));
                    case GenericLiteral literal -> new GenericLiteral(location, literal.getType(), literal.getValue());
                    case IntervalLiteral literal -> new IntervalLiteral(location, literal.getValue(), literal.getSign(), literal.qualifier());
                    case LongLiteral literal -> new LongLiteral(location, literal.getValue());
                    case NullLiteral _ -> new NullLiteral(location);
                    case StringLiteral literal -> new StringLiteral(location, literal.getValue());
                    default -> throw new IllegalArgumentException("Unsupported literal: " + node);
                };
            }

            @Override
            public Expression rewriteFunctionCall(FunctionCall node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
            {
                FunctionCall rewritten = treeRewriter.defaultRewrite(node, context);
                if (rewritten != node) {
                    return rewritten;
                }
                // a call without arguments has no leaf to copy
                return new FunctionCall(
                        location(node),
                        node.getName(),
                        node.getWindow(),
                        node.getFilter(),
                        node.getOrderBy(),
                        node.isDistinct(),
                        node.getNullTreatment(),
                        node.getProcessingMode(),
                        node.getArguments());
            }

            @Override
            public Expression rewriteCurrentDate(CurrentDate node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
            {
                return new CurrentDate(location(node));
            }

            @Override
            public Expression rewriteCurrentTime(CurrentTime node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
            {
                return new CurrentTime(location(node), node.getPrecision());
            }

            @Override
            public Expression rewriteCurrentTimestamp(CurrentTimestamp node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
            {
                return new CurrentTimestamp(location(node), node.getPrecision());
            }

            @Override
            public Expression rewriteLocalTime(LocalTime node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
            {
                return node.getPrecision()
                        .map(precision -> new LocalTime(location(node), precision))
                        .orElseGet(() -> new LocalTime(location(node)));
            }

            @Override
            public Expression rewriteLocalTimestamp(LocalTimestamp node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
            {
                return node.getPrecision()
                        .map(precision -> new LocalTimestamp(location(node), precision))
                        .orElseGet(() -> new LocalTimestamp(location(node)));
            }

            @Override
            public Expression rewriteCurrentCatalog(CurrentCatalog node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
            {
                return new CurrentCatalog(location(node));
            }

            @Override
            public Expression rewriteCurrentSchema(CurrentSchema node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
            {
                return new CurrentSchema(location(node));
            }

            @Override
            public Expression rewriteCurrentUser(CurrentUser node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
            {
                return new CurrentUser(location(node));
            }

            @Override
            public Expression rewriteCurrentPath(CurrentPath node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
            {
                return new CurrentPath(location(node));
            }
        }, expression);
    }

    private static NodeLocation location(Node node)
    {
        return node.getLocation().orElseThrow(() -> new IllegalArgumentException("Node has no location: " + node));
    }

    private static String identifierValue(Identifier name)
    {
        // TODO: this should use getCanonicalValue()
        // stop-gap: lowercasing for now to match what is happening during analysis;
        // otherwise we do not support non-lowercase variables in functions.
        // Rework as part of https://github.com/trinodb/trino/pull/24829
        return name.getValue().toLowerCase(ENGLISH);
    }
}
