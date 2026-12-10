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

package io.trino.sql.parser;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.trino.grammar.sql.SqlBaseBaseVisitor;
import io.trino.grammar.sql.SqlBaseLexer;
import io.trino.grammar.sql.SqlBaseParser;
import io.trino.grammar.sql.SqlBaseParser.CorrespondingContext;
import io.trino.grammar.sql.SqlBaseParser.CreateCatalogContext;
import io.trino.grammar.sql.SqlBaseParser.DropCatalogContext;
import io.trino.grammar.sql.SqlBaseParser.OwnedEntityKindContext;
import io.trino.sql.tree.AddColumn;
import io.trino.sql.tree.AliasedRelation;
import io.trino.sql.tree.AllColumns;
import io.trino.sql.tree.AllRows;
import io.trino.sql.tree.Analyze;
import io.trino.sql.tree.AnchorPattern;
import io.trino.sql.tree.ArithmeticBinaryExpression;
import io.trino.sql.tree.ArithmeticUnaryExpression;
import io.trino.sql.tree.Array;
import io.trino.sql.tree.ArrayWildcardSubscript;
import io.trino.sql.tree.AssignmentStatement;
import io.trino.sql.tree.AtLocal;
import io.trino.sql.tree.AtTimeZone;
import io.trino.sql.tree.AutoGroupBy;
import io.trino.sql.tree.BetweenPredicate;
import io.trino.sql.tree.BetweenPredicate.Symmetry;
import io.trino.sql.tree.BinaryLiteral;
import io.trino.sql.tree.BooleanLiteral;
import io.trino.sql.tree.BooleanTestPredicate;
import io.trino.sql.tree.BooleanTestPredicate.TruthValue;
import io.trino.sql.tree.Call;
import io.trino.sql.tree.CallArgument;
import io.trino.sql.tree.CaseStatement;
import io.trino.sql.tree.CaseStatementWhenClause;
import io.trino.sql.tree.Cast;
import io.trino.sql.tree.CoalesceExpression;
import io.trino.sql.tree.CollateExpression;
import io.trino.sql.tree.CollatedDataType;
import io.trino.sql.tree.CollationFor;
import io.trino.sql.tree.ColumnDefinition;
import io.trino.sql.tree.ColumnPosition;
import io.trino.sql.tree.Comment;
import io.trino.sql.tree.CommentCharacteristic;
import io.trino.sql.tree.Commit;
import io.trino.sql.tree.ComparisonPredicate;
import io.trino.sql.tree.CompositeIntervalQualifier;
import io.trino.sql.tree.CompoundStatement;
import io.trino.sql.tree.ControlStatement;
import io.trino.sql.tree.Corresponding;
import io.trino.sql.tree.CreateBranch;
import io.trino.sql.tree.CreateCatalog;
import io.trino.sql.tree.CreateFunction;
import io.trino.sql.tree.CreateMaterializedView;
import io.trino.sql.tree.CreateMaterializedView.WhenStaleBehavior;
import io.trino.sql.tree.CreateRole;
import io.trino.sql.tree.CreateSchema;
import io.trino.sql.tree.CreateTable;
import io.trino.sql.tree.CreateTableAsSelect;
import io.trino.sql.tree.CreateView;
import io.trino.sql.tree.CurrentCatalog;
import io.trino.sql.tree.CurrentDate;
import io.trino.sql.tree.CurrentPath;
import io.trino.sql.tree.CurrentSchema;
import io.trino.sql.tree.CurrentTime;
import io.trino.sql.tree.CurrentTimestamp;
import io.trino.sql.tree.CurrentUser;
import io.trino.sql.tree.DataType;
import io.trino.sql.tree.DataTypeParameter;
import io.trino.sql.tree.DateTimeDataType;
import io.trino.sql.tree.Deallocate;
import io.trino.sql.tree.DecimalLiteral;
import io.trino.sql.tree.Delete;
import io.trino.sql.tree.Deny;
import io.trino.sql.tree.DereferenceExpression;
import io.trino.sql.tree.DescribeInput;
import io.trino.sql.tree.DescribeOutput;
import io.trino.sql.tree.Descriptor;
import io.trino.sql.tree.DescriptorField;
import io.trino.sql.tree.DeterministicCharacteristic;
import io.trino.sql.tree.DistinctFromPredicate;
import io.trino.sql.tree.DoubleLiteral;
import io.trino.sql.tree.DropBranch;
import io.trino.sql.tree.DropCatalog;
import io.trino.sql.tree.DropColumn;
import io.trino.sql.tree.DropDefaultValue;
import io.trino.sql.tree.DropFunction;
import io.trino.sql.tree.DropMaterializedView;
import io.trino.sql.tree.DropNotNullConstraint;
import io.trino.sql.tree.DropRole;
import io.trino.sql.tree.DropSchema;
import io.trino.sql.tree.DropTable;
import io.trino.sql.tree.DropView;
import io.trino.sql.tree.ElseClause;
import io.trino.sql.tree.ElseIfClause;
import io.trino.sql.tree.EmptyPattern;
import io.trino.sql.tree.EmptyTableTreatment;
import io.trino.sql.tree.EmptyTableTreatment.Treatment;
import io.trino.sql.tree.Except;
import io.trino.sql.tree.ExcludedPattern;
import io.trino.sql.tree.Execute;
import io.trino.sql.tree.ExecuteImmediate;
import io.trino.sql.tree.ExistsPredicate;
import io.trino.sql.tree.Explain;
import io.trino.sql.tree.ExplainAnalyze;
import io.trino.sql.tree.ExplainFormat;
import io.trino.sql.tree.ExplainOption;
import io.trino.sql.tree.ExplainType;
import io.trino.sql.tree.Expression;
import io.trino.sql.tree.Extract;
import io.trino.sql.tree.FastForwardBranch;
import io.trino.sql.tree.FetchFirst;
import io.trino.sql.tree.Format;
import io.trino.sql.tree.FrameBound;
import io.trino.sql.tree.FunctionCall;
import io.trino.sql.tree.FunctionCall.NullTreatment;
import io.trino.sql.tree.FunctionSpecification;
import io.trino.sql.tree.GenericDataType;
import io.trino.sql.tree.GenericLiteral;
import io.trino.sql.tree.Grant;
import io.trino.sql.tree.GrantObject;
import io.trino.sql.tree.GrantRoles;
import io.trino.sql.tree.GrantorSpecification;
import io.trino.sql.tree.GroupBy;
import io.trino.sql.tree.GroupingElement;
import io.trino.sql.tree.GroupingOperation;
import io.trino.sql.tree.GroupingSets;
import io.trino.sql.tree.Identifier;
import io.trino.sql.tree.IfExpression;
import io.trino.sql.tree.IfStatement;
import io.trino.sql.tree.InListExpression;
import io.trino.sql.tree.InPredicate;
import io.trino.sql.tree.Insert;
import io.trino.sql.tree.Intersect;
import io.trino.sql.tree.IntervalDataType;
import io.trino.sql.tree.IntervalField;
import io.trino.sql.tree.IntervalLiteral;
import io.trino.sql.tree.IntervalQualifier;
import io.trino.sql.tree.IntervalValueExpression;
import io.trino.sql.tree.IsNullPredicate;
import io.trino.sql.tree.Isolation;
import io.trino.sql.tree.IterateStatement;
import io.trino.sql.tree.Join;
import io.trino.sql.tree.JoinCriteria;
import io.trino.sql.tree.JoinOn;
import io.trino.sql.tree.JoinUsing;
import io.trino.sql.tree.JsonArray;
import io.trino.sql.tree.JsonArrayElement;
import io.trino.sql.tree.JsonConstructor;
import io.trino.sql.tree.JsonExists;
import io.trino.sql.tree.JsonObject;
import io.trino.sql.tree.JsonObjectMember;
import io.trino.sql.tree.JsonPathInvocation;
import io.trino.sql.tree.JsonPathParameter;
import io.trino.sql.tree.JsonPathParameter.JsonFormat;
import io.trino.sql.tree.JsonQuery;
import io.trino.sql.tree.JsonSerialize;
import io.trino.sql.tree.JsonTable;
import io.trino.sql.tree.JsonTableColumnDefinition;
import io.trino.sql.tree.JsonTableDefaultPlan;
import io.trino.sql.tree.JsonTablePlan;
import io.trino.sql.tree.JsonTablePlan.ParentChildPlanType;
import io.trino.sql.tree.JsonTablePlan.SiblingsPlanType;
import io.trino.sql.tree.JsonTableSpecificPlan;
import io.trino.sql.tree.JsonValue;
import io.trino.sql.tree.LambdaArgumentDeclaration;
import io.trino.sql.tree.LambdaExpression;
import io.trino.sql.tree.LanguageCharacteristic;
import io.trino.sql.tree.Lateral;
import io.trino.sql.tree.LeaveStatement;
import io.trino.sql.tree.LikeClause;
import io.trino.sql.tree.LikePredicate;
import io.trino.sql.tree.Limit;
import io.trino.sql.tree.LocalTime;
import io.trino.sql.tree.LocalTimestamp;
import io.trino.sql.tree.LogicalExpression;
import io.trino.sql.tree.LongLiteral;
import io.trino.sql.tree.LoopStatement;
import io.trino.sql.tree.MatchPredicate;
import io.trino.sql.tree.MaterializedViewExecute;
import io.trino.sql.tree.MeasureDefinition;
import io.trino.sql.tree.Merge;
import io.trino.sql.tree.MergeCase;
import io.trino.sql.tree.MergeDelete;
import io.trino.sql.tree.MergeInsert;
import io.trino.sql.tree.MergeUpdate;
import io.trino.sql.tree.MethodCall;
import io.trino.sql.tree.NaturalJoin;
import io.trino.sql.tree.Nearest;
import io.trino.sql.tree.NestedColumns;
import io.trino.sql.tree.Node;
import io.trino.sql.tree.NodeLocation;
import io.trino.sql.tree.NotExpression;
import io.trino.sql.tree.NullIfExpression;
import io.trino.sql.tree.NullInputCharacteristic;
import io.trino.sql.tree.NullLiteral;
import io.trino.sql.tree.NumericParameter;
import io.trino.sql.tree.Offset;
import io.trino.sql.tree.OneOrMoreQuantifier;
import io.trino.sql.tree.OrderBy;
import io.trino.sql.tree.OrdinalityColumn;
import io.trino.sql.tree.OverlapsPredicate;
import io.trino.sql.tree.Overlay;
import io.trino.sql.tree.PadAttribute;
import io.trino.sql.tree.Parameter;
import io.trino.sql.tree.ParameterDeclaration;
import io.trino.sql.tree.PathElement;
import io.trino.sql.tree.PathSpecification;
import io.trino.sql.tree.PatternAlternation;
import io.trino.sql.tree.PatternConcatenation;
import io.trino.sql.tree.PatternPermutation;
import io.trino.sql.tree.PatternQuantifier;
import io.trino.sql.tree.PatternRecognitionRelation;
import io.trino.sql.tree.PatternRecognitionRelation.RowsPerMatch;
import io.trino.sql.tree.PatternSearchMode;
import io.trino.sql.tree.PatternVariable;
import io.trino.sql.tree.Pivot;
import io.trino.sql.tree.PivotAggregation;
import io.trino.sql.tree.PivotValueGroup;
import io.trino.sql.tree.PlanLeaf;
import io.trino.sql.tree.PlanParentChild;
import io.trino.sql.tree.PlanSiblings;
import io.trino.sql.tree.Predicate;
import io.trino.sql.tree.Predicated;
import io.trino.sql.tree.Prepare;
import io.trino.sql.tree.PrincipalSpecification;
import io.trino.sql.tree.ProcessingMode;
import io.trino.sql.tree.PropertiesCharacteristic;
import io.trino.sql.tree.Property;
import io.trino.sql.tree.QualifiedName;
import io.trino.sql.tree.QuantifiedComparisonPredicate;
import io.trino.sql.tree.QuantifiedPattern;
import io.trino.sql.tree.Query;
import io.trino.sql.tree.QueryBody;
import io.trino.sql.tree.QueryColumn;
import io.trino.sql.tree.QueryPeriod;
import io.trino.sql.tree.QuerySpecification;
import io.trino.sql.tree.RangeQuantifier;
import io.trino.sql.tree.RefreshMaterializedView;
import io.trino.sql.tree.RefreshView;
import io.trino.sql.tree.Relation;
import io.trino.sql.tree.RenameColumn;
import io.trino.sql.tree.RenameMaterializedView;
import io.trino.sql.tree.RenameSchema;
import io.trino.sql.tree.RenameTable;
import io.trino.sql.tree.RenameView;
import io.trino.sql.tree.RepeatStatement;
import io.trino.sql.tree.ResetSession;
import io.trino.sql.tree.ResetSessionAuthorization;
import io.trino.sql.tree.ReturnStatement;
import io.trino.sql.tree.ReturnsClause;
import io.trino.sql.tree.Revoke;
import io.trino.sql.tree.RevokeRoles;
import io.trino.sql.tree.Rollback;
import io.trino.sql.tree.RoutineCharacteristic;
import io.trino.sql.tree.Row;
import io.trino.sql.tree.RowDataType;
import io.trino.sql.tree.RowPattern;
import io.trino.sql.tree.SampledRelation;
import io.trino.sql.tree.SaveMode;
import io.trino.sql.tree.SearchedCaseExpression;
import io.trino.sql.tree.SecurityCharacteristic;
import io.trino.sql.tree.Select;
import io.trino.sql.tree.SelectItem;
import io.trino.sql.tree.SessionProperty;
import io.trino.sql.tree.SetAuthorizationStatement;
import io.trino.sql.tree.SetCollation;
import io.trino.sql.tree.SetColumnType;
import io.trino.sql.tree.SetDefaultValue;
import io.trino.sql.tree.SetPath;
import io.trino.sql.tree.SetProperties;
import io.trino.sql.tree.SetRole;
import io.trino.sql.tree.SetSession;
import io.trino.sql.tree.SetSessionAuthorization;
import io.trino.sql.tree.SetTimeZone;
import io.trino.sql.tree.ShowBranches;
import io.trino.sql.tree.ShowCatalogs;
import io.trino.sql.tree.ShowCollations;
import io.trino.sql.tree.ShowColumns;
import io.trino.sql.tree.ShowCreate;
import io.trino.sql.tree.ShowFunctions;
import io.trino.sql.tree.ShowGrants;
import io.trino.sql.tree.ShowRoleGrants;
import io.trino.sql.tree.ShowRoles;
import io.trino.sql.tree.ShowSchemas;
import io.trino.sql.tree.ShowSession;
import io.trino.sql.tree.ShowStats;
import io.trino.sql.tree.ShowTables;
import io.trino.sql.tree.SimpleCaseExpression;
import io.trino.sql.tree.SimpleGroupBy;
import io.trino.sql.tree.SimpleIntervalQualifier;
import io.trino.sql.tree.SingleColumn;
import io.trino.sql.tree.SkipTo;
import io.trino.sql.tree.SortItem;
import io.trino.sql.tree.StartTransaction;
import io.trino.sql.tree.Statement;
import io.trino.sql.tree.StaticMethodCall;
import io.trino.sql.tree.StringLiteral;
import io.trino.sql.tree.SubqueryExpression;
import io.trino.sql.tree.SubscriptExpression;
import io.trino.sql.tree.SubsetDefinition;
import io.trino.sql.tree.Table;
import io.trino.sql.tree.TableElement;
import io.trino.sql.tree.TableExecute;
import io.trino.sql.tree.TableFunctionArgument;
import io.trino.sql.tree.TableFunctionInvocation;
import io.trino.sql.tree.TableFunctionTableArgument;
import io.trino.sql.tree.TableSubquery;
import io.trino.sql.tree.TransactionAccessMode;
import io.trino.sql.tree.TransactionMode;
import io.trino.sql.tree.Trim;
import io.trino.sql.tree.TruncateTable;
import io.trino.sql.tree.TryExpression;
import io.trino.sql.tree.TypeParameter;
import io.trino.sql.tree.Union;
import io.trino.sql.tree.UniquePredicate;
import io.trino.sql.tree.Unnest;
import io.trino.sql.tree.Update;
import io.trino.sql.tree.UpdateAssignment;
import io.trino.sql.tree.Use;
import io.trino.sql.tree.ValueColumn;
import io.trino.sql.tree.Values;
import io.trino.sql.tree.VariableDeclaration;
import io.trino.sql.tree.VariableDefinition;
import io.trino.sql.tree.WhenClause;
import io.trino.sql.tree.WhileStatement;
import io.trino.sql.tree.Window;
import io.trino.sql.tree.WindowDefinition;
import io.trino.sql.tree.WindowFrame;
import io.trino.sql.tree.WindowOperation;
import io.trino.sql.tree.WindowReference;
import io.trino.sql.tree.WindowSpecification;
import io.trino.sql.tree.With;
import io.trino.sql.tree.WithQuery;
import io.trino.sql.tree.ZeroOrMoreQuantifier;
import io.trino.sql.tree.ZeroOrOneQuantifier;
import org.antlr.v4.runtime.ParserRuleContext;
import org.antlr.v4.runtime.RuleContext;
import org.antlr.v4.runtime.Token;
import org.antlr.v4.runtime.tree.TerminalNode;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.grammar.sql.SqlBaseLexer.DAY;
import static io.trino.grammar.sql.SqlBaseLexer.HOUR;
import static io.trino.grammar.sql.SqlBaseLexer.MINUTE;
import static io.trino.grammar.sql.SqlBaseLexer.MONTH;
import static io.trino.grammar.sql.SqlBaseLexer.SECOND;
import static io.trino.grammar.sql.SqlBaseLexer.YEAR;
import static io.trino.grammar.sql.SqlBaseParser.TIME;
import static io.trino.grammar.sql.SqlBaseParser.TIMESTAMP;
import static io.trino.sql.tree.AnchorPattern.Type.PARTITION_END;
import static io.trino.sql.tree.AnchorPattern.Type.PARTITION_START;
import static io.trino.sql.tree.GroupingSets.Type.CUBE;
import static io.trino.sql.tree.GroupingSets.Type.EXPLICIT;
import static io.trino.sql.tree.GroupingSets.Type.ROLLUP;
import static io.trino.sql.tree.JsonExists.ErrorBehavior.ERROR;
import static io.trino.sql.tree.JsonExists.ErrorBehavior.FALSE;
import static io.trino.sql.tree.JsonExists.ErrorBehavior.TRUE;
import static io.trino.sql.tree.JsonExists.ErrorBehavior.UNKNOWN;
import static io.trino.sql.tree.JsonPathParameter.JsonFormat.JSON;
import static io.trino.sql.tree.JsonPathParameter.JsonFormat.UTF16;
import static io.trino.sql.tree.JsonPathParameter.JsonFormat.UTF32;
import static io.trino.sql.tree.JsonPathParameter.JsonFormat.UTF8;
import static io.trino.sql.tree.JsonQuery.ArrayWrapperBehavior.CONDITIONAL;
import static io.trino.sql.tree.JsonQuery.ArrayWrapperBehavior.UNCONDITIONAL;
import static io.trino.sql.tree.JsonQuery.ArrayWrapperBehavior.WITHOUT;
import static io.trino.sql.tree.JsonQuery.EmptyOrErrorBehavior.EMPTY_ARRAY;
import static io.trino.sql.tree.JsonQuery.EmptyOrErrorBehavior.EMPTY_OBJECT;
import static io.trino.sql.tree.JsonQuery.QuotesBehavior.KEEP;
import static io.trino.sql.tree.JsonQuery.QuotesBehavior.OMIT;
import static io.trino.sql.tree.JsonValue.EmptyOrErrorBehavior.DEFAULT;
import static io.trino.sql.tree.PatternRecognitionRelation.RowsPerMatch.ALL_OMIT_EMPTY;
import static io.trino.sql.tree.PatternRecognitionRelation.RowsPerMatch.ALL_SHOW_EMPTY;
import static io.trino.sql.tree.PatternRecognitionRelation.RowsPerMatch.ALL_WITH_UNMATCHED;
import static io.trino.sql.tree.PatternRecognitionRelation.RowsPerMatch.ONE;
import static io.trino.sql.tree.PatternSearchMode.Mode.INITIAL;
import static io.trino.sql.tree.PatternSearchMode.Mode.SEEK;
import static io.trino.sql.tree.ProcessingMode.Mode.FINAL;
import static io.trino.sql.tree.ProcessingMode.Mode.RUNNING;
import static io.trino.sql.tree.SaveMode.FAIL;
import static io.trino.sql.tree.SaveMode.IGNORE;
import static io.trino.sql.tree.SaveMode.REPLACE;
import static io.trino.sql.tree.SkipTo.skipPastLastRow;
import static io.trino.sql.tree.SkipTo.skipToFirst;
import static io.trino.sql.tree.SkipTo.skipToLast;
import static io.trino.sql.tree.SkipTo.skipToNextRow;
import static io.trino.sql.tree.TableFunctionDescriptorArgument.descriptorArgument;
import static io.trino.sql.tree.TableFunctionDescriptorArgument.nullDescriptorArgument;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.joining;
import static java.util.stream.Collectors.toList;

class AstBuilder
        extends SqlBaseBaseVisitor<Node>
{
    private int parameterPosition;
    private final Optional<NodeLocation> baseLocation;
    private final UnaryOperator<IntervalDataType> intervalTypeRewriter;

    AstBuilder(Optional<NodeLocation> baseLocation, UnaryOperator<IntervalDataType> intervalTypeRewriter)
    {
        this.baseLocation = requireNonNull(baseLocation, "location is null");
        this.intervalTypeRewriter = requireNonNull(intervalTypeRewriter, "intervalTypeRewriter is null");
    }

    @Override
    public Node visitSingleStatement(SqlBaseParser.SingleStatementContext context)
    {
        return visit(context.statement());
    }

    @Override
    public Node visitStandaloneExpression(SqlBaseParser.StandaloneExpressionContext context)
    {
        return visit(context.expression());
    }

    @Override
    public Node visitStandaloneType(SqlBaseParser.StandaloneTypeContext context)
    {
        return visit(context.type());
    }

    @Override
    public Node visitStandalonePathSpecification(SqlBaseParser.StandalonePathSpecificationContext context)
    {
        return visit(context.pathSpecification());
    }

    @Override
    public Node visitStandaloneRowPattern(SqlBaseParser.StandaloneRowPatternContext context)
    {
        return visit(context.rowPattern());
    }

    @Override
    public Node visitStandaloneFunctionSpecification(SqlBaseParser.StandaloneFunctionSpecificationContext context)
    {
        return visit(context.functionSpecification());
    }

    // ******************* statements **********************

    @Override
    public Node visitUse(SqlBaseParser.UseContext context)
    {
        return new Use(
                getLocation(context),
                visitIfPresent(context.catalog, Identifier.class),
                (Identifier) visit(context.schema));
    }

    @Override
    public Node visitCreateCatalog(CreateCatalogContext context)
    {
        Optional<PrincipalSpecification> principal = Optional.empty();
        if (context.AUTHORIZATION() != null) {
            principal = Optional.of(getPrincipalSpecification(context.principal()));
        }

        List<Property> properties = ImmutableList.of();
        if (context.properties() != null) {
            properties = visit(context.properties().propertyAssignments().property(), Property.class);
        }

        Optional<String> comment = Optional.empty();
        if (context.COMMENT() != null) {
            comment = Optional.of(visitString(context.string()).getValue());
        }

        return new CreateCatalog(
                getLocation(context),
                (Identifier) visit(context.catalog),
                context.EXISTS() != null,
                (Identifier) visit(context.connectorName),
                properties,
                principal,
                comment);
    }

    @Override
    public Node visitDropCatalog(DropCatalogContext context)
    {
        return new DropCatalog(
                getLocation(context),
                (Identifier) visit(context.catalog),
                context.EXISTS() != null,
                context.CASCADE() != null);
    }

    @Override
    public Node visitCreateSchema(SqlBaseParser.CreateSchemaContext context)
    {
        Optional<PrincipalSpecification> principal = Optional.empty();
        if (context.AUTHORIZATION() != null) {
            principal = Optional.of(getPrincipalSpecification(context.principal()));
        }

        List<Property> properties = ImmutableList.of();
        if (context.properties() != null) {
            properties = visit(context.properties().propertyAssignments().property(), Property.class);
        }

        return new CreateSchema(
                getLocation(context),
                getQualifiedName(context.qualifiedName()),
                context.EXISTS() != null,
                properties,
                principal);
    }

    @Override
    public Node visitDropSchema(SqlBaseParser.DropSchemaContext context)
    {
        return new DropSchema(
                getLocation(context),
                getQualifiedName(context.qualifiedName()),
                context.EXISTS() != null,
                context.CASCADE() != null);
    }

    @Override
    public Node visitRenameSchema(SqlBaseParser.RenameSchemaContext context)
    {
        return new RenameSchema(
                getLocation(context),
                getQualifiedName(context.qualifiedName()),
                (Identifier) visit(context.identifier()));
    }

    @Override
    public Node visitSetAuthorization(SqlBaseParser.SetAuthorizationContext context)
    {
        OwnedEntityKindContext ownedEntityKindContext = context.ownedEntityKind();
        String ownedEntityKind = IntStream.range(0, ownedEntityKindContext.getChildCount())
                .mapToObj(i -> ownedEntityKindContext.getChild(i).getText())
                .reduce("", (a, b) -> String.format("%s %s", a, b).trim());
        return new SetAuthorizationStatement(
                getLocation(context),
                ownedEntityKind.toUpperCase(ENGLISH),
                getQualifiedName(context.qualifiedName()),
                getPrincipalSpecification(context.principal()));
    }

    private static SaveMode toSaveMode(TerminalNode replace, TerminalNode exists)
    {
        boolean isReplace = replace != null;
        boolean isNotExists = exists != null;
        checkArgument(!(isReplace && isNotExists), "'OR REPLACE' and 'IF NOT EXISTS' clauses can not be used together");

        if (isReplace) {
            return REPLACE;
        }

        if (isNotExists) {
            return IGNORE;
        }

        return FAIL;
    }

    @Override
    public Node visitCreateTableAsSelect(SqlBaseParser.CreateTableAsSelectContext context)
    {
        Optional<String> comment = Optional.empty();
        if (context.COMMENT() != null) {
            comment = Optional.of(visitString(context.string()).getValue());
        }

        Optional<List<Identifier>> columnAliases = Optional.empty();
        if (context.columnAliases() != null) {
            columnAliases = Optional.of(visit(context.columnAliases().identifier(), Identifier.class));
        }

        List<Property> properties = ImmutableList.of();
        if (context.properties() != null) {
            properties = visit(context.properties().propertyAssignments().property(), Property.class);
        }

        if (context.REPLACE() != null && context.EXISTS() != null) {
            throw parseError("'OR REPLACE' and 'IF NOT EXISTS' clauses can not be used together", context);
        }

        return new CreateTableAsSelect(
                getLocation(context),
                getQualifiedName(context.qualifiedName()),
                (Query) visit(context.rootQuery()),
                toSaveMode(context.REPLACE(), context.EXISTS()),
                properties,
                context.NO() == null,
                columnAliases,
                comment);
    }

    @Override
    public Node visitCreateTable(SqlBaseParser.CreateTableContext context)
    {
        Optional<String> comment = Optional.empty();
        if (context.COMMENT() != null) {
            comment = Optional.of(visitString(context.string()).getValue());
        }
        List<Property> properties = ImmutableList.of();
        if (context.properties() != null) {
            properties = visit(context.properties().propertyAssignments().property(), Property.class);
        }
        if (context.REPLACE() != null && context.EXISTS() != null) {
            throw parseError("'OR REPLACE' and 'IF NOT EXISTS' clauses can not be used together", context);
        }
        return new CreateTable(
                getLocation(context),
                getQualifiedName(context.qualifiedName()),
                visit(context.tableElement(), TableElement.class),
                toSaveMode(context.REPLACE(), context.EXISTS()),
                properties,
                comment);
    }

    @Override
    public Node visitCreateMaterializedView(SqlBaseParser.CreateMaterializedViewContext context)
    {
        Optional<IntervalLiteral> gracePeriod = Optional.empty();
        if (context.GRACE() != null) {
            gracePeriod = Optional.of((IntervalLiteral) visit(context.interval()));
        }

        Optional<WhenStaleBehavior> whenStale = Optional.empty();
        if (context.INLINE() != null) {
            whenStale = Optional.of(WhenStaleBehavior.INLINE);
        }
        else if (context.FAIL() != null) {
            whenStale = Optional.of(WhenStaleBehavior.FAIL);
        }

        Optional<String> comment = Optional.empty();
        if (context.COMMENT() != null) {
            comment = Optional.of(visitString(context.string()).getValue());
        }

        List<Property> properties = ImmutableList.of();
        if (context.properties() != null) {
            properties = visit(context.properties().propertyAssignments().property(), Property.class);
        }

        return new CreateMaterializedView(
                getLocation(context),
                getQualifiedName(context.qualifiedName()),
                (Query) visit(context.rootQuery()),
                context.REPLACE() != null,
                context.EXISTS() != null,
                gracePeriod,
                whenStale,
                properties,
                comment);
    }

    @Override
    public Node visitRefreshMaterializedView(SqlBaseParser.RefreshMaterializedViewContext context)
    {
        return new RefreshMaterializedView(
                getLocation(context),
                new Table(getQualifiedName(context.qualifiedName())));
    }

    @Override
    public Node visitRefreshView(SqlBaseParser.RefreshViewContext context)
    {
        return new RefreshView(
                getLocation(context),
                getQualifiedName(context.qualifiedName()));
    }

    @Override
    public Node visitDropMaterializedView(SqlBaseParser.DropMaterializedViewContext context)
    {
        return new DropMaterializedView(
                getLocation(context), getQualifiedName(context.qualifiedName()), context.EXISTS() != null);
    }

    @Override
    public Node visitShowCreateTable(SqlBaseParser.ShowCreateTableContext context)
    {
        return new ShowCreate(getLocation(context), ShowCreate.Type.TABLE, getQualifiedName(context.qualifiedName()));
    }

    @Override
    public Node visitDropTable(SqlBaseParser.DropTableContext context)
    {
        return new DropTable(getLocation(context), getQualifiedName(context.qualifiedName()), context.EXISTS() != null);
    }

    @Override
    public Node visitDropView(SqlBaseParser.DropViewContext context)
    {
        return new DropView(getLocation(context), getQualifiedName(context.qualifiedName()), context.EXISTS() != null);
    }

    @Override
    public Node visitInsertInto(SqlBaseParser.InsertIntoContext context)
    {
        Optional<List<Identifier>> columnAliases = Optional.empty();
        if (context.columnAliases() != null) {
            columnAliases = Optional.of(visit(context.columnAliases().identifier(), Identifier.class));
        }

        return new Insert(
                getLocation(context),
                new Table(getLocation(context), getQualifiedName(context.qualifiedName()), visitIfPresent(context.branch, Identifier.class)),
                columnAliases,
                (Query) visit(context.rootQuery()));
    }

    @Override
    public Node visitDelete(SqlBaseParser.DeleteContext context)
    {
        return new Delete(
                getLocation(context),
                new Table(getLocation(context), getQualifiedName(context.qualifiedName()), visitIfPresent(context.branch, Identifier.class)),
                visitIfPresent(context.booleanExpression(), Expression.class));
    }

    @Override
    public Node visitUpdate(SqlBaseParser.UpdateContext context)
    {
        return new Update(
                getLocation(context),
                new Table(getLocation(context), getQualifiedName(context.qualifiedName()), visitIfPresent(context.branch, Identifier.class)),
                visit(context.updateAssignment(), UpdateAssignment.class),
                visitIfPresent(context.booleanExpression(), Expression.class));
    }

    @Override
    public Node visitUpdateAssignment(SqlBaseParser.UpdateAssignmentContext context)
    {
        return new UpdateAssignment((Identifier) visit(context.identifier()), (Expression) visit(context.expression()));
    }

    @Override
    public Node visitTruncateTable(SqlBaseParser.TruncateTableContext context)
    {
        return new TruncateTable(getLocation(context), getQualifiedName(context.qualifiedName()));
    }

    @Override
    public Node visitMerge(SqlBaseParser.MergeContext context)
    {
        Table table = new Table(getLocation(context), getQualifiedName(context.qualifiedName()), visitIfPresent(context.branch, Identifier.class));
        Relation targetRelation = table;
        if (context.alias != null) {
            targetRelation = new AliasedRelation(table, (Identifier) visit(context.alias), null);
        }
        return new Merge(
                getLocation(context),
                targetRelation,
                (Relation) visit(context.relation()),
                (Expression) visit(context.expression()),
                visit(context.mergeCase(), MergeCase.class));
    }

    @Override
    public Node visitMergeInsert(SqlBaseParser.MergeInsertContext context)
    {
        return new MergeInsert(
                getLocation(context),
                visitIfPresent(context.condition, Expression.class),
                visit(context.targets, Identifier.class),
                visit(context.values, Expression.class));
    }

    @Override
    public Node visitMergeUpdate(SqlBaseParser.MergeUpdateContext context)
    {
        ImmutableList.Builder<MergeUpdate.Assignment> assignments = ImmutableList.builder();
        for (int i = 0; i < context.targets.size(); i++) {
            assignments.add(new MergeUpdate.Assignment(
                    (Identifier) visit(context.targets.get(i)),
                    (Expression) visit(context.values.get(i))));
        }

        return new MergeUpdate(getLocation(context), visitIfPresent(context.condition, Expression.class), assignments.build());
    }

    @Override
    public Node visitMergeDelete(SqlBaseParser.MergeDeleteContext context)
    {
        return new MergeDelete(getLocation(context), visitIfPresent(context.condition, Expression.class));
    }

    @Override
    public Node visitRenameTable(SqlBaseParser.RenameTableContext context)
    {
        return new RenameTable(getLocation(context), getQualifiedName(context.from), getQualifiedName(context.to), context.EXISTS() != null);
    }

    @Override
    public Node visitSetTableProperties(SqlBaseParser.SetTablePropertiesContext context)
    {
        List<Property> properties = ImmutableList.of();
        if (context.propertyAssignments() != null) {
            properties = visit(context.propertyAssignments().property(), Property.class);
        }

        return new SetProperties(getLocation(context), SetProperties.Type.TABLE, getQualifiedName(context.qualifiedName()), properties);
    }

    @Override
    public Node visitCommentTable(SqlBaseParser.CommentTableContext context)
    {
        Optional<String> comment = Optional.empty();

        if (context.string() != null) {
            comment = Optional.of(visitString(context.string()).getValue());
        }

        return new Comment(getLocation(context), Comment.Type.TABLE, getQualifiedName(context.qualifiedName()), comment);
    }

    @Override
    public Node visitCommentView(SqlBaseParser.CommentViewContext context)
    {
        Optional<String> comment = Optional.empty();

        if (context.string() != null) {
            comment = Optional.of(visitString(context.string()).getValue());
        }

        return new Comment(getLocation(context), Comment.Type.VIEW, getQualifiedName(context.qualifiedName()), comment);
    }

    @Override
    public Node visitCommentMaterializedView(SqlBaseParser.CommentMaterializedViewContext context)
    {
        Optional<String> comment = Optional.empty();

        if (context.string() != null) {
            comment = Optional.of(visitString(context.string()).getValue());
        }

        return new Comment(getLocation(context), Comment.Type.MATERIALIZED_VIEW, getQualifiedName(context.qualifiedName()), comment);
    }

    @Override
    public Node visitCommentColumn(SqlBaseParser.CommentColumnContext context)
    {
        Optional<String> comment = Optional.empty();

        if (context.string() != null) {
            comment = Optional.of(visitString(context.string()).getValue());
        }

        return new Comment(getLocation(context), Comment.Type.COLUMN, getQualifiedName(context.qualifiedName()), comment);
    }

    @Override
    public Node visitRenameColumn(SqlBaseParser.RenameColumnContext context)
    {
        return new RenameColumn(
                getLocation(context),
                getQualifiedName(context.tableName),
                getQualifiedName(context.from),
                (Identifier) visit(context.to),
                context.EXISTS().stream().anyMatch(node -> node.getSymbol().getTokenIndex() < context.COLUMN().getSymbol().getTokenIndex()),
                context.EXISTS().stream().anyMatch(node -> node.getSymbol().getTokenIndex() > context.COLUMN().getSymbol().getTokenIndex()));
    }

    @Override
    public Node visitAnalyze(SqlBaseParser.AnalyzeContext context)
    {
        List<Property> properties = ImmutableList.of();
        if (context.properties() != null) {
            properties = visit(context.properties().propertyAssignments().property(), Property.class);
        }
        return new Analyze(
                getLocation(context),
                getQualifiedName(context.qualifiedName()),
                properties);
    }

    @Override
    public Node visitAddColumn(SqlBaseParser.AddColumnContext context)
    {
        return new AddColumn(
                getLocation(context),
                getQualifiedName(context.qualifiedName()),
                (ColumnDefinition) visit(context.columnDefinition()),
                toColumnPosition(context),
                context.EXISTS().stream().anyMatch(node -> node.getSymbol().getTokenIndex() < context.COLUMN().getSymbol().getTokenIndex()),
                context.EXISTS().stream().anyMatch(node -> node.getSymbol().getTokenIndex() > context.COLUMN().getSymbol().getTokenIndex()));
    }

    private Optional<ColumnPosition> toColumnPosition(SqlBaseParser.AddColumnContext context)
    {
        if (context.FIRST() != null) {
            return Optional.of(new ColumnPosition.First());
        }

        if (context.AFTER() != null) {
            return Optional.of(new ColumnPosition.After(getIdentifierIfPresent(context.after).orElseThrow(() -> new IllegalArgumentException("AFTER requires an identifier"))));
        }

        if (context.LAST() != null) {
            return Optional.of(new ColumnPosition.Last());
        }

        return Optional.empty();
    }

    @Override
    public Node visitSetDefaultValue(SqlBaseParser.SetDefaultValueContext context)
    {
        return new SetDefaultValue(
                getLocation(context),
                getQualifiedName(context.tableName),
                getQualifiedName(context.columnName),
                (Expression) visit(context.literal()),
                context.EXISTS() != null);
    }

    @Override
    public Node visitDropDefaultValue(SqlBaseParser.DropDefaultValueContext context)
    {
        return new DropDefaultValue(
                getLocation(context),
                getQualifiedName(context.tableName),
                getQualifiedName(context.columnName),
                context.EXISTS() != null);
    }

    @Override
    public Node visitSetColumnType(SqlBaseParser.SetColumnTypeContext context)
    {
        return new SetColumnType(
                getLocation(context),
                getQualifiedName(context.tableName),
                getQualifiedName(context.columnName),
                (DataType) visit(context.type()),
                context.EXISTS() != null);
    }

    @Override
    public Node visitDropNotNullConstraint(SqlBaseParser.DropNotNullConstraintContext context)
    {
        return new DropNotNullConstraint(
                getLocation(context),
                getQualifiedName(context.tableName),
                (Identifier) visit(context.columnName),
                context.EXISTS() != null);
    }

    @Override
    public Node visitDropColumn(SqlBaseParser.DropColumnContext context)
    {
        return new DropColumn(
                getLocation(context),
                getQualifiedName(context.tableName),
                getQualifiedName(context.column),
                context.EXISTS().stream().anyMatch(node -> node.getSymbol().getTokenIndex() < context.COLUMN().getSymbol().getTokenIndex()),
                context.EXISTS().stream().anyMatch(node -> node.getSymbol().getTokenIndex() > context.COLUMN().getSymbol().getTokenIndex()));
    }

    @Override
    public Node visitTableExecute(SqlBaseParser.TableExecuteContext context)
    {
        List<CallArgument> arguments = ImmutableList.of();
        if (context.argument() != null) {
            arguments = visit(context.argument(), CallArgument.class);
        }

        return new TableExecute(
                getLocation(context),
                new Table(getLocation(context.TABLE()), getQualifiedName(context.tableName)),
                (Identifier) visit(context.procedureName),
                arguments,
                visitIfPresent(context.booleanExpression(), Expression.class));
    }

    @Override
    public Node visitMaterializedViewExecute(SqlBaseParser.MaterializedViewExecuteContext context)
    {
        List<CallArgument> arguments = ImmutableList.of();
        if (context.argument() != null) {
            arguments = visit(context.argument(), CallArgument.class);
        }

        return new MaterializedViewExecute(
                getLocation(context),
                new Table(getLocation(context.MATERIALIZED()), getQualifiedName(context.qualifiedName())),
                (Identifier) visit(context.procedureName),
                arguments,
                visitIfPresent(context.booleanExpression(), Expression.class));
    }

    @Override
    public Node visitCreateView(SqlBaseParser.CreateViewContext context)
    {
        Optional<String> comment = Optional.empty();
        if (context.COMMENT() != null) {
            comment = Optional.of(visitString(context.string()).getValue());
        }

        Optional<CreateView.Security> security = Optional.empty();
        if (context.DEFINER() != null) {
            security = Optional.of(CreateView.Security.DEFINER);
        }
        else if (context.INVOKER() != null) {
            security = Optional.of(CreateView.Security.INVOKER);
        }

        List<Property> properties = ImmutableList.of();
        if (context.properties() != null) {
            properties = visit(context.properties().propertyAssignments().property(), Property.class);
        }

        if (context.REPLACE() != null && context.EXISTS() != null) {
            throw parseError("'OR REPLACE' and 'IF NOT EXISTS' clauses can not be used together", context);
        }

        return new CreateView(
                getLocation(context),
                getQualifiedName(context.qualifiedName()),
                (Query) visit(context.rootQuery()),
                context.REPLACE() != null,
                context.EXISTS() != null,
                comment,
                security,
                properties);
    }

    @Override
    public Node visitRenameView(SqlBaseParser.RenameViewContext context)
    {
        return new RenameView(getLocation(context), getQualifiedName(context.from), getQualifiedName(context.to));
    }

    @Override
    public Node visitRenameMaterializedView(SqlBaseParser.RenameMaterializedViewContext context)
    {
        return new RenameMaterializedView(getLocation(context), getQualifiedName(context.from), getQualifiedName(context.to), context.EXISTS() != null);
    }

    @Override
    public Node visitSetMaterializedViewProperties(SqlBaseParser.SetMaterializedViewPropertiesContext context)
    {
        return new SetProperties(
                getLocation(context),
                SetProperties.Type.MATERIALIZED_VIEW,
                getQualifiedName(context.qualifiedName()),
                visit(context.propertyAssignments().property(), Property.class));
    }

    @Override
    public Node visitCreateFunction(SqlBaseParser.CreateFunctionContext context)
    {
        return new CreateFunction(
                getLocation(context),
                (FunctionSpecification) visit(context.functionSpecification()),
                context.REPLACE() != null);
    }

    @Override
    public Node visitDropFunction(SqlBaseParser.DropFunctionContext context)
    {
        return new DropFunction(
                getLocation(context),
                getQualifiedName(context.functionDeclaration().qualifiedName()),
                visit(context.functionDeclaration().parameterDeclaration(), ParameterDeclaration.class),
                context.EXISTS() != null);
    }

    @Override
    public Node visitCreateBranch(SqlBaseParser.CreateBranchContext context)
    {
        if (context.REPLACE() != null && context.EXISTS() != null) {
            throw parseError("'OR REPLACE' and 'IF NOT EXISTS' clauses can not be used together", context);
        }
        List<Property> properties = ImmutableList.of();
        if (context.properties() != null) {
            properties = visit(context.properties().propertyAssignments().property(), Property.class);
        }
        return new CreateBranch(
                getLocation(context),
                getQualifiedName(context.qualifiedName()),
                (Identifier) visit(context.branch),
                visitIfPresent(context.from, Identifier.class),
                toSaveMode(context.REPLACE(), context.EXISTS()),
                properties);
    }

    @Override
    public Node visitDropBranch(SqlBaseParser.DropBranchContext context)
    {
        return new DropBranch(
                getLocation(context),
                getQualifiedName(context.qualifiedName()),
                context.EXISTS() != null,
                (Identifier) visit(context.identifier()));
    }

    @Override
    public Node visitFastForwardBranch(SqlBaseParser.FastForwardBranchContext context)
    {
        return new FastForwardBranch(
                getLocation(context),
                getQualifiedName(context.qualifiedName()),
                (Identifier) visit(context.source),
                (Identifier) visit(context.target));
    }

    @Override
    public Node visitShowBranches(SqlBaseParser.ShowBranchesContext context)
    {
        return new ShowBranches(
                getLocation(context),
                getQualifiedName(context.qualifiedName()));
    }

    @Override
    public Node visitStartTransaction(SqlBaseParser.StartTransactionContext context)
    {
        return new StartTransaction(getLocation(context), visit(context.transactionMode(), TransactionMode.class));
    }

    @Override
    public Node visitCommit(SqlBaseParser.CommitContext context)
    {
        return new Commit(getLocation(context));
    }

    @Override
    public Node visitRollback(SqlBaseParser.RollbackContext context)
    {
        return new Rollback(getLocation(context));
    }

    @Override
    public Node visitTransactionAccessMode(SqlBaseParser.TransactionAccessModeContext context)
    {
        return new TransactionAccessMode(getLocation(context), context.accessMode.getType() == SqlBaseLexer.ONLY);
    }

    @Override
    public Node visitIsolationLevel(SqlBaseParser.IsolationLevelContext context)
    {
        return visit(context.levelOfIsolation());
    }

    @Override
    public Node visitReadUncommitted(SqlBaseParser.ReadUncommittedContext context)
    {
        return new Isolation(getLocation(context), Isolation.Level.READ_UNCOMMITTED);
    }

    @Override
    public Node visitReadCommitted(SqlBaseParser.ReadCommittedContext context)
    {
        return new Isolation(getLocation(context), Isolation.Level.READ_COMMITTED);
    }

    @Override
    public Node visitRepeatableRead(SqlBaseParser.RepeatableReadContext context)
    {
        return new Isolation(getLocation(context), Isolation.Level.REPEATABLE_READ);
    }

    @Override
    public Node visitSerializable(SqlBaseParser.SerializableContext context)
    {
        return new Isolation(getLocation(context), Isolation.Level.SERIALIZABLE);
    }

    @Override
    public Node visitCall(SqlBaseParser.CallContext context)
    {
        return new Call(
                getLocation(context),
                getQualifiedName(context.qualifiedName()),
                visit(context.argument(), CallArgument.class));
    }

    @Override
    public Node visitPrepare(SqlBaseParser.PrepareContext context)
    {
        return new Prepare(
                getLocation(context),
                (Identifier) visit(context.identifier()),
                (Statement) visit(context.statement()));
    }

    @Override
    public Node visitDeallocate(SqlBaseParser.DeallocateContext context)
    {
        return new Deallocate(
                getLocation(context),
                (Identifier) visit(context.identifier()));
    }

    @Override
    public Node visitExecute(SqlBaseParser.ExecuteContext context)
    {
        return new Execute(
                getLocation(context),
                (Identifier) visit(context.identifier()),
                visit(context.expression(), Expression.class));
    }

    @Override
    public Node visitExecuteImmediate(SqlBaseParser.ExecuteImmediateContext context)
    {
        return new ExecuteImmediate(
                getLocation(context),
                visitString(context.string()),
                visit(context.expression(), Expression.class));
    }

    @Override
    public Node visitDescribeOutput(SqlBaseParser.DescribeOutputContext context)
    {
        return new DescribeOutput(
                getLocation(context),
                (Identifier) visit(context.identifier()));
    }

    @Override
    public Node visitDescribeQueryOutput(SqlBaseParser.DescribeQueryOutputContext context)
    {
        return new DescribeOutput(
                getLocation(context),
                (Query) visit(context.rootQuery()));
    }

    @Override
    public Node visitDescribeInput(SqlBaseParser.DescribeInputContext context)
    {
        return new DescribeInput(
                getLocation(context),
                (Identifier) visit(context.identifier()));
    }

    @Override
    public Node visitProperty(SqlBaseParser.PropertyContext context)
    {
        NodeLocation location = getLocation(context);
        Identifier name = (Identifier) visit(context.identifier());
        SqlBaseParser.PropertyValueContext valueContext = context.propertyValue();
        if (valueContext instanceof SqlBaseParser.DefaultPropertyValueContext) {
            return new Property(location, name);
        }
        Expression value = (Expression) visit(((SqlBaseParser.NonDefaultPropertyValueContext) valueContext).expression());
        return new Property(location, name, value);
    }

    // ********************** query expressions ********************

    @Override
    public Node visitRootQuery(SqlBaseParser.RootQueryContext context)
    {
        Query query = (Query) visit(context.query());

        return new Query(
                getLocation(context),
                List.of(),
                Optional.ofNullable(context.functionSpecification())
                        .map(contexts -> visit(contexts, FunctionSpecification.class))
                        .orElseGet(ImmutableList::of),
                query.getWith(),
                query.getQueryBody(),
                query.getOrderBy(),
                query.getOffset(),
                query.getLimit());
    }

    @Override
    public Node visitRootQueryWithSession(SqlBaseParser.RootQueryWithSessionContext context)
    {
        Query query = (Query) visit(context.rootQuery());

        return new Query(
                getLocation(context),
                Optional.ofNullable(context.sessionProperty())
                        .map(contexts -> visit(contexts, SessionProperty.class))
                        .orElseGet(ImmutableList::of),
                query.getFunctions(),
                query.getWith(),
                query.getQueryBody(),
                query.getOrderBy(),
                query.getOffset(),
                query.getLimit());
    }

    @Override
    public Node visitQuery(SqlBaseParser.QueryContext context)
    {
        Query body = (Query) visit(context.queryNoWith());

        return new Query(
                getLocation(context),
                ImmutableList.of(),
                ImmutableList.of(),
                visitIfPresent(context.with(), With.class),
                body.getQueryBody(),
                body.getOrderBy(),
                body.getOffset(),
                body.getLimit());
    }

    @Override
    public Node visitWith(SqlBaseParser.WithContext context)
    {
        return new With(getLocation(context), context.RECURSIVE() != null, visit(context.namedQuery(), WithQuery.class));
    }

    @Override
    public Node visitNamedQuery(SqlBaseParser.NamedQueryContext context)
    {
        Optional<List<Identifier>> columns = Optional.empty();
        if (context.columnAliases() != null) {
            columns = Optional.of(visit(context.columnAliases().identifier(), Identifier.class));
        }

        return new WithQuery(
                getLocation(context),
                (Identifier) visit(context.name),
                (Query) visit(context.query()),
                columns);
    }

    @Override
    public Node visitQueryNoWith(SqlBaseParser.QueryNoWithContext context)
    {
        QueryBody term = (QueryBody) visit(context.queryTerm());

        Optional<OrderBy> orderBy = visitIfPresent(context.orderBy(), OrderBy.class);

        Optional<Offset> offset = Optional.empty();
        if (context.OFFSET() != null) {
            Expression rowCount = (Expression) visit(context.offset);
            offset = Optional.of(new Offset(getLocation(context.OFFSET()), rowCount));
        }

        Optional<Node> limit = Optional.empty();
        if (context.FETCH() != null) {
            Optional<Expression> rowCount = visitIfPresent(context.fetchFirst, Expression.class);
            limit = Optional.of(new FetchFirst(getLocation(context.FETCH()), rowCount, context.TIES() != null));
        }
        else if (context.LIMIT() != null) {
            Expression rowCount = (Expression) visit(context.limit);
            limit = Optional.of(new Limit(getLocation(context.LIMIT()), rowCount));
        }

        if (term instanceof QuerySpecification query) {
            // When we have a simple query specification
            // followed by order by, offset, limit or fetch,
            // fold the order by, limit, offset or fetch clauses
            // into the query specification (analyzer/planner
            // expects this structure to resolve references with respect
            // to columns defined in the query specification)

            return new Query(
                    getLocation(context),
                    ImmutableList.of(),
                    ImmutableList.of(),
                    Optional.empty(),
                    new QuerySpecification(
                            getLocation(context),
                            query.getSelect(),
                            query.getFrom(),
                            query.getWhere(),
                            query.getGroupBy(),
                            query.getHaving(),
                            query.getWindows(),
                            orderBy,
                            offset,
                            limit),
                    Optional.empty(),
                    Optional.empty(),
                    Optional.empty());
        }

        return new Query(
                getLocation(context),
                ImmutableList.of(),
                ImmutableList.of(),
                Optional.empty(),
                term,
                orderBy,
                offset,
                limit);
    }

    @Override
    public Node visitQuerySpecification(SqlBaseParser.QuerySpecificationContext context)
    {
        Optional<Relation> from = Optional.empty();
        List<SelectItem> selectItems = visit(context.selectItem(), SelectItem.class);

        List<Relation> relations = visit(context.relation(), Relation.class);
        if (!relations.isEmpty()) {
            // synthesize implicit join nodes
            Iterator<Relation> iterator = relations.iterator();
            Relation relation = iterator.next();

            while (iterator.hasNext()) {
                relation = new Join(getLocation(context), Join.Type.IMPLICIT, relation, iterator.next(), Optional.empty());
            }

            from = Optional.of(relation);
        }

        return new QuerySpecification(
                getLocation(context),
                new Select(getLocation(context.SELECT()), isDistinct(context.setQuantifier()), selectItems),
                from,
                visitIfPresent(context.where, Expression.class),
                visitIfPresent(context.groupBy(), GroupBy.class),
                visitIfPresent(context.having, Expression.class),
                visit(context.windowDefinition(), WindowDefinition.class),
                Optional.empty(),
                Optional.empty(),
                Optional.empty());
    }

    @Override
    public Node visitOrderBy(SqlBaseParser.OrderByContext context)
    {
        return new OrderBy(getLocation(context), visit(context.sortItem(), SortItem.class));
    }

    @Override
    public Node visitGroupBy(SqlBaseParser.GroupByContext context)
    {
        return new GroupBy(getLocation(context), isDistinct(context.setQuantifier()), visit(context.groupingElement(), GroupingElement.class));
    }

    @Override
    public Node visitSingleGroupingSet(SqlBaseParser.SingleGroupingSetContext context)
    {
        return new SimpleGroupBy(getLocation(context), visit(context.groupingSet().expression(), Expression.class));
    }

    @Override
    public Node visitAuto(SqlBaseParser.AutoContext context)
    {
        return new AutoGroupBy(getLocation(context));
    }

    @Override
    public Node visitRollup(SqlBaseParser.RollupContext context)
    {
        return new GroupingSets(getLocation(context), ROLLUP, context.groupingSet().stream()
                .map(groupingSet -> visit(groupingSet.expression(), Expression.class))
                .collect(toList()));
    }

    @Override
    public Node visitCube(SqlBaseParser.CubeContext context)
    {
        return new GroupingSets(getLocation(context), CUBE, context.groupingSet().stream()
                .map(groupingSet -> visit(groupingSet.expression(), Expression.class))
                .collect(toList()));
    }

    @Override
    public Node visitMultipleGroupingSets(SqlBaseParser.MultipleGroupingSetsContext context)
    {
        return new GroupingSets(getLocation(context), EXPLICIT, context.groupingSet().stream()
                .map(groupingSet -> visit(groupingSet.expression(), Expression.class))
                .collect(toList()));
    }

    @Override
    public Node visitLimitRowCount(SqlBaseParser.LimitRowCountContext context)
    {
        if (context.ALL() != null) {
            return new AllRows(getLocation(context.ALL()));
        }
        return visitRowCount(context.rowCount());
    }

    @Override
    public Node visitRowCount(SqlBaseParser.RowCountContext context)
    {
        if (context.INTEGER_VALUE() != null) {
            return new LongLiteral(getLocation(context.INTEGER_VALUE()), context.getText());
        }

        Parameter parameter = new Parameter(getLocation(context.QUESTION_MARK()), parameterPosition);
        parameterPosition++;
        return parameter;
    }

    @Override
    public Node visitWindowSpecification(SqlBaseParser.WindowSpecificationContext context)
    {
        return new WindowSpecification(
                getLocation(context),
                visitIfPresent(context.existingWindowName, Identifier.class),
                visit(context.partition, Expression.class),
                visitIfPresent(context.orderBy(), OrderBy.class),
                visitIfPresent(context.windowFrame(), WindowFrame.class));
    }

    @Override
    public Node visitWindowDefinition(SqlBaseParser.WindowDefinitionContext context)
    {
        return new WindowDefinition(
                getLocation(context),
                (Identifier) visit(context.name),
                (WindowSpecification) visit(context.windowSpecification()));
    }

    @Override
    public Node visitSetOperation(SqlBaseParser.SetOperationContext context)
    {
        QueryBody left = (QueryBody) visit(context.left);
        QueryBody right = (QueryBody) visit(context.right);

        boolean distinct = context.setQuantifier() == null || context.setQuantifier().DISTINCT() != null;

        CorrespondingContext correspondingContext = context.corresponding();
        Optional<Corresponding> corresponding = Optional.empty();
        if (correspondingContext != null) {
            List<Identifier> columns = correspondingContext.columnAliases() == null ? List.of() : visit(correspondingContext.columnAliases().identifier(), Identifier.class);
            corresponding = Optional.of(new Corresponding(getLocation(correspondingContext), columns));
        }

        return switch (context.operator.getType()) {
            case SqlBaseLexer.UNION -> new Union(getLocation(context.UNION()), ImmutableList.of(left, right), distinct, corresponding);
            case SqlBaseLexer.INTERSECT -> new Intersect(getLocation(context.INTERSECT()), ImmutableList.of(left, right), distinct, corresponding);
            case SqlBaseLexer.EXCEPT -> new Except(getLocation(context.EXCEPT()), left, right, distinct, corresponding);
            default -> throw new IllegalArgumentException("Unsupported set operation: " + context.operator.getText());
        };
    }

    @Override
    public Node visitSelectAll(SqlBaseParser.SelectAllContext context)
    {
        List<Identifier> aliases = ImmutableList.of();
        if (context.columnAliases() != null) {
            aliases = visit(context.columnAliases().identifier(), Identifier.class);
        }

        return new AllColumns(
                getLocation(context),
                visitIfPresent(context.primaryExpression(), Expression.class),
                aliases);
    }

    @Override
    public Node visitSelectSingle(SqlBaseParser.SelectSingleContext context)
    {
        return new SingleColumn(
                getLocation(context),
                getAliasedExpression(context.aliasedExpression()),
                getAlias(context.aliasedExpression()));
    }

    private Expression getAliasedExpression(SqlBaseParser.AliasedExpressionContext context)
    {
        return (Expression) visit(context.expression());
    }

    private Optional<Identifier> getAlias(SqlBaseParser.AliasedExpressionContext context)
    {
        return visitIfPresent(context.identifier(), Identifier.class);
    }

    @Override
    public Node visitTable(SqlBaseParser.TableContext context)
    {
        return new Table(getLocation(context), getQualifiedName(context.qualifiedName()));
    }

    @Override
    public Node visitSubquery(SqlBaseParser.SubqueryContext context)
    {
        return new TableSubquery(getLocation(context), (Query) visit(context.queryNoWith()));
    }

    @Override
    public Node visitInlineTable(SqlBaseParser.InlineTableContext context)
    {
        return new Values(getLocation(context), visit(context.expression(), Expression.class));
    }

    @Override
    public Node visitExplain(SqlBaseParser.ExplainContext context)
    {
        return new Explain(getLocation(context), (Statement) visit(context.statement()), visit(context.explainOption(), ExplainOption.class));
    }

    @Override
    public Node visitExplainAnalyze(SqlBaseParser.ExplainAnalyzeContext context)
    {
        return new ExplainAnalyze(getLocation(context), (Statement) visit(context.statement()), context.VERBOSE() != null);
    }

    @Override
    public Node visitExplainFormat(SqlBaseParser.ExplainFormatContext context)
    {
        return switch (context.value.getType()) {
            case SqlBaseLexer.GRAPHVIZ -> new ExplainFormat(getLocation(context), ExplainFormat.Type.GRAPHVIZ);
            case SqlBaseLexer.TEXT -> new ExplainFormat(getLocation(context), ExplainFormat.Type.TEXT);
            case SqlBaseLexer.JSON -> new ExplainFormat(getLocation(context), ExplainFormat.Type.JSON);
            default -> throw new IllegalArgumentException("Unsupported EXPLAIN format: " + context.value.getText());
        };
    }

    @Override
    public Node visitExplainType(SqlBaseParser.ExplainTypeContext context)
    {
        return switch (context.value.getType()) {
            case SqlBaseLexer.LOGICAL -> new ExplainType(getLocation(context), ExplainType.Type.LOGICAL);
            case SqlBaseLexer.DISTRIBUTED -> new ExplainType(getLocation(context), ExplainType.Type.DISTRIBUTED);
            case SqlBaseLexer.VALIDATE -> new ExplainType(getLocation(context), ExplainType.Type.VALIDATE);
            case SqlBaseLexer.IO -> new ExplainType(getLocation(context), ExplainType.Type.IO);
            default -> throw new IllegalArgumentException("Unsupported EXPLAIN type: " + context.value.getText());
        };
    }

    @Override
    public Node visitShowTables(SqlBaseParser.ShowTablesContext context)
    {
        return new ShowTables(
                getLocation(context),
                Optional.ofNullable(context.qualifiedName()).map(this::getQualifiedName),
                visitIfPresent(context.pattern, StringLiteral.class).map(StringLiteral::getValue),
                visitIfPresent(context.escape, StringLiteral.class).map(StringLiteral::getValue));
    }

    @Override
    public Node visitShowSchemas(SqlBaseParser.ShowSchemasContext context)
    {
        return new ShowSchemas(
                getLocation(context),
                visitIfPresent(context.identifier(), Identifier.class),
                visitIfPresent(context.pattern, StringLiteral.class).map(StringLiteral::getValue),
                visitIfPresent(context.escape, StringLiteral.class).map(StringLiteral::getValue));
    }

    @Override
    public Node visitShowCollations(SqlBaseParser.ShowCollationsContext context)
    {
        return new ShowCollations(
                getLocation(context),
                visitIfPresent(context.pattern, StringLiteral.class).map(StringLiteral::getValue),
                visitIfPresent(context.escape, StringLiteral.class).map(StringLiteral::getValue));
    }

    @Override
    public Node visitShowCatalogs(SqlBaseParser.ShowCatalogsContext context)
    {
        return new ShowCatalogs(
                getLocation(context),
                visitIfPresent(context.pattern, StringLiteral.class).map(StringLiteral::getValue),
                visitIfPresent(context.escape, StringLiteral.class).map(StringLiteral::getValue));
    }

    @Override
    public Node visitShowColumns(SqlBaseParser.ShowColumnsContext context)
    {
        return new ShowColumns(
                getLocation(context),
                getQualifiedName(context.qualifiedName()),
                visitIfPresent(context.pattern, StringLiteral.class).map(StringLiteral::getValue),
                visitIfPresent(context.escape, StringLiteral.class).map(StringLiteral::getValue));
    }

    @Override
    public Node visitShowStats(SqlBaseParser.ShowStatsContext context)
    {
        return new ShowStats(getLocation(context), new Table(getQualifiedName(context.qualifiedName())));
    }

    @Override
    public Node visitShowStatsForQuery(SqlBaseParser.ShowStatsForQueryContext context)
    {
        Query query = (Query) visit(context.rootQuery());
        return new ShowStats(getLocation(context), new TableSubquery(query));
    }

    @Override
    public Node visitShowCreateSchema(SqlBaseParser.ShowCreateSchemaContext context)
    {
        return new ShowCreate(getLocation(context), ShowCreate.Type.SCHEMA, getQualifiedName(context.qualifiedName()));
    }

    @Override
    public Node visitShowCreateView(SqlBaseParser.ShowCreateViewContext context)
    {
        return new ShowCreate(getLocation(context), ShowCreate.Type.VIEW, getQualifiedName(context.qualifiedName()));
    }

    @Override
    public Node visitShowCreateMaterializedView(SqlBaseParser.ShowCreateMaterializedViewContext context)
    {
        return new ShowCreate(getLocation(context), ShowCreate.Type.MATERIALIZED_VIEW, getQualifiedName(context.qualifiedName()));
    }

    @Override
    public Node visitShowCreateFunction(SqlBaseParser.ShowCreateFunctionContext context)
    {
        return new ShowCreate(getLocation(context), ShowCreate.Type.FUNCTION, getQualifiedName(context.qualifiedName()));
    }

    @Override
    public Node visitShowFunctions(SqlBaseParser.ShowFunctionsContext context)
    {
        return new ShowFunctions(
                getLocation(context),
                Optional.ofNullable(context.qualifiedName()).map(this::getQualifiedName),
                visitIfPresent(context.pattern, StringLiteral.class).map(StringLiteral::getValue),
                visitIfPresent(context.escape, StringLiteral.class).map(StringLiteral::getValue));
    }

    @Override
    public Node visitShowSession(SqlBaseParser.ShowSessionContext context)
    {
        return new ShowSession(
                getLocation(context),
                visitIfPresent(context.pattern, StringLiteral.class).map(StringLiteral::getValue),
                visitIfPresent(context.escape, StringLiteral.class).map(StringLiteral::getValue));
    }

    @Override
    public Node visitSetSession(SqlBaseParser.SetSessionContext context)
    {
        return new SetSession(getLocation(context), getQualifiedName(context.qualifiedName()), (Expression) visit(context.expression()));
    }

    @Override
    public Node visitResetSession(SqlBaseParser.ResetSessionContext context)
    {
        return new ResetSession(getLocation(context), getQualifiedName(context.qualifiedName()));
    }

    @Override
    public Node visitSetSessionAuthorization(SqlBaseParser.SetSessionAuthorizationContext context)
    {
        if (context.authorizationUser() instanceof SqlBaseParser.IdentifierUserContext || context.authorizationUser() instanceof SqlBaseParser.StringUserContext) {
            return new SetSessionAuthorization(getLocation(context), (Expression) visit(context.authorizationUser()));
        }
        throw new IllegalArgumentException("Unsupported Session Authorization User: " + context.authorizationUser());
    }

    @Override
    public Node visitResetSessionAuthorization(SqlBaseParser.ResetSessionAuthorizationContext context)
    {
        return new ResetSessionAuthorization(getLocation(context));
    }

    @Override
    public Node visitCreateRole(SqlBaseParser.CreateRoleContext context)
    {
        return new CreateRole(
                getLocation(context),
                (Identifier) visit(context.name),
                getGrantorSpecificationIfPresent(context.grantor()),
                visitIfPresent(context.catalog, Identifier.class));
    }

    @Override
    public Node visitDropRole(SqlBaseParser.DropRoleContext context)
    {
        return new DropRole(
                getLocation(context),
                (Identifier) visit(context.name),
                visitIfPresent(context.catalog, Identifier.class),
                context.EXISTS() != null);
    }

    @Override
    public Node visitGrantPrivileges(SqlBaseParser.GrantPrivilegesContext context)
    {
        List<String> privileges;
        if (context.ALL() != null) {
            privileges = null;
        }
        else {
            privileges = extractPrivileges(context.privilegeOrRole());
        }
        return new Grant(
                getLocation(context),
                privileges == null ? Optional.empty() : Optional.of(privileges),
                createGrantObject(getLocation(context), context.grantObject()),
                getPrincipalSpecification(context.principal()),
                context.OPTION() != null);
    }

    @Override
    public Node visitGrantRoles(SqlBaseParser.GrantRolesContext context)
    {
        return new GrantRoles(
                getLocation(context),
                extractRoles(context.privilegeOrRole()),
                ImmutableSet.copyOf(getPrincipalSpecifications(context.principal())),
                context.OPTION() != null,
                getGrantorSpecificationIfPresent(context.grantor()),
                visitIfPresent(context.catalog, Identifier.class));
    }

    @Override
    public Node visitRevokePrivileges(SqlBaseParser.RevokePrivilegesContext context)
    {
        List<String> privileges;
        if (context.ALL() != null) {
            privileges = null;
        }
        else {
            privileges = extractPrivileges(context.privilegeOrRole());
        }
        return new Revoke(
                getLocation(context),
                context.OPTION() != null,
                privileges == null ? Optional.empty() : Optional.of(privileges),
                createGrantObject(getLocation(context), context.grantObject()),
                getPrincipalSpecification(context.principal()));
    }

    @Override
    public Node visitRevokeRoles(SqlBaseParser.RevokeRolesContext context)
    {
        return new RevokeRoles(
                getLocation(context),
                ImmutableSet.copyOf(extractRoles(context.privilegeOrRole())),
                ImmutableSet.copyOf(getPrincipalSpecifications(context.principal())),
                context.OPTION() != null,
                getGrantorSpecificationIfPresent(context.grantor()),
                visitIfPresent(context.catalog, Identifier.class));
    }

    private static List<String> extractPrivileges(List<SqlBaseParser.PrivilegeOrRoleContext> privilegesOrRoles)
    {
        return privilegesOrRoles.stream().map(AstBuilder::privilegeToString).collect(toImmutableList());
    }

    private Set<Identifier> extractRoles(List<SqlBaseParser.PrivilegeOrRoleContext> privilegesOrRoles)
    {
        privilegesOrRoles.forEach(context -> {
            if (isPrivilegeKeywordContext(context)) {
                throw parseError("May not use a privilege name as a role name", context);
            }
        });
        return privilegesOrRoles.stream().map(context -> (Identifier) visit(context.identifier())).collect(toImmutableSet());
    }

    private static boolean isPrivilegeKeywordContext(SqlBaseParser.PrivilegeOrRoleContext context)
    {
        return context.CREATE() != null || context.SELECT() != null || context.INSERT() != null || context.UPDATE() != null || context.DELETE() != null;
    }

    private GrantObject createGrantObject(NodeLocation location, SqlBaseParser.GrantObjectContext context)
    {
        return new GrantObject(
                location,
                context.entityKind() == null ? Optional.empty() : Optional.of(context.entityKind().getText()),
                getQualifiedName(context.qualifiedName()),
                getIdentifierIfPresent(context.branch));
    }

    @Override
    public Node visitSetRole(SqlBaseParser.SetRoleContext context)
    {
        SetRole.Type type = SetRole.Type.ROLE;
        if (context.ALL() != null) {
            type = SetRole.Type.ALL;
        }
        else if (context.NONE() != null) {
            type = SetRole.Type.NONE;
        }
        return new SetRole(
                getLocation(context),
                type,
                getIdentifierIfPresent(context.role),
                visitIfPresent(context.catalog, Identifier.class));
    }

    @Override
    public Node visitDeny(SqlBaseParser.DenyContext context)
    {
        Optional<List<String>> privileges;
        if (context.ALL() != null) {
            privileges = Optional.empty();
        }
        else {
            privileges = Optional.of(context.privilege().stream()
                    .map(AstBuilder::privilegeToString)
                    .collect(toList()));
        }
        return new Deny(
                getLocation(context),
                privileges,
                createGrantObject(getLocation(context), context.grantObject()),
                getPrincipalSpecification(context.grantee));
    }

    private static String privilegeToString(RuleContext context)
    {
        checkArgument(context.getChildCount() >= 1, "Privilege context must have at least one child");
        List<String> children = new ArrayList<>();
        for (int i = 0; i < context.getChildCount(); i++) {
            children.add(context.getChild(i).getText());
        }
        return String.join(" ", children);
    }

    @Override
    public Node visitShowGrants(SqlBaseParser.ShowGrantsContext context)
    {
        return new ShowGrants(
                getLocation(context),
                context.grantObject() == null ||
                        context.grantObject().isEmpty() ? Optional.empty() : Optional.of(createGrantObject(getLocation(context), context.grantObject())));
    }

    @Override
    public Node visitShowRoles(SqlBaseParser.ShowRolesContext context)
    {
        return new ShowRoles(
                getLocation(context),
                getIdentifierIfPresent(context.identifier()),
                context.CURRENT() != null);
    }

    @Override
    public Node visitShowRoleGrants(SqlBaseParser.ShowRoleGrantsContext context)
    {
        return new ShowRoleGrants(
                getLocation(context),
                getIdentifierIfPresent(context.identifier()));
    }

    @Override
    public Node visitSetPath(SqlBaseParser.SetPathContext context)
    {
        return new SetPath(getLocation(context), (PathSpecification) visit(context.pathSpecification()));
    }

    @Override
    public Node visitSetTimeZone(SqlBaseParser.SetTimeZoneContext context)
    {
        Optional<Expression> timeZone = Optional.empty();
        if (context.expression() != null) {
            timeZone = Optional.of((Expression) visit(context.expression()));
        }
        return new SetTimeZone(getLocation(context), timeZone);
    }

    @Override
    public Node visitSetCollation(SqlBaseParser.SetCollationContext context)
    {
        return new SetCollation(getLocation(context), Optional.of((Identifier) visit(context.collation)), padAttribute(context.padAttribute()));
    }

    @Override
    public Node visitSetNoCollation(SqlBaseParser.SetNoCollationContext context)
    {
        return new SetCollation(getLocation(context), Optional.empty(), Optional.empty());
    }

    // ***************** boolean expressions ******************

    @Override
    public Node visitLogicalNot(SqlBaseParser.LogicalNotContext context)
    {
        return new NotExpression(getLocation(context), (Expression) visit(context.booleanExpression()));
    }

    @Override
    public Node visitOr(SqlBaseParser.OrContext context)
    {
        List<ParserRuleContext> terms = flatten(context, element -> {
            if (element instanceof SqlBaseParser.OrContext or) {
                return Optional.of(or.booleanExpression());
            }

            return Optional.empty();
        });

        return new LogicalExpression(getLocation(context), LogicalExpression.Operator.OR, visit(terms, Expression.class));
    }

    @Override
    public Node visitAnd(SqlBaseParser.AndContext context)
    {
        List<ParserRuleContext> terms = flatten(context, element -> {
            if (element instanceof SqlBaseParser.AndContext and) {
                return Optional.of(and.booleanExpression());
            }

            return Optional.empty();
        });

        return new LogicalExpression(getLocation(context), LogicalExpression.Operator.AND, visit(terms, Expression.class));
    }

    private static List<ParserRuleContext> flatten(ParserRuleContext root, Function<ParserRuleContext, Optional<List<? extends ParserRuleContext>>> extractChildren)
    {
        List<ParserRuleContext> result = new ArrayList<>();
        Deque<ParserRuleContext> pending = new ArrayDeque<>();
        pending.push(root);

        while (!pending.isEmpty()) {
            ParserRuleContext next = pending.pop();

            Optional<List<? extends ParserRuleContext>> children = extractChildren.apply(next);
            if (children.isEmpty()) {
                result.add(next);
            }
            else {
                for (int i = children.get().size() - 1; i >= 0; i--) {
                    pending.push(children.get().get(i));
                }
            }
        }

        return result;
    }

    // *************** from clause *****************

    @Override
    public Node visitJoinRelation(SqlBaseParser.JoinRelationContext context)
    {
        Relation left = (Relation) visit(context.left);
        Relation right;

        if (context.CROSS() != null) {
            right = (Relation) visit(context.right);
            return new Join(getLocation(context), Join.Type.CROSS, left, right, Optional.empty());
        }

        JoinCriteria criteria;
        if (context.NATURAL() != null) {
            right = (Relation) visit(context.right);
            criteria = new NaturalJoin();
        }
        else {
            right = (Relation) visit(context.rightRelation);
            if (context.joinCriteria().ON() != null) {
                criteria = new JoinOn((Expression) visit(context.joinCriteria().booleanExpression()));
            }
            else if (context.joinCriteria().USING() != null) {
                criteria = new JoinUsing(visit(context.joinCriteria().identifier(), Identifier.class));
            }
            else {
                throw new IllegalArgumentException("Unsupported join criteria");
            }
        }

        Join.Type joinType;
        if (context.joinType().LEFT() != null) {
            joinType = Join.Type.LEFT;
        }
        else if (context.joinType().RIGHT() != null) {
            joinType = Join.Type.RIGHT;
        }
        else if (context.joinType().FULL() != null) {
            joinType = Join.Type.FULL;
        }
        else {
            joinType = Join.Type.INNER;
        }

        return new Join(getLocation(context), joinType, left, right, Optional.of(criteria));
    }

    @Override
    public Node visitSampledRelation(SqlBaseParser.SampledRelationContext context)
    {
        Relation child = (Relation) visit(context.pivot());

        if (context.TABLESAMPLE() == null) {
            return child;
        }

        return new SampledRelation(
                getLocation(context),
                child,
                getSamplingMethod((Token) context.sampleType().getChild(0).getPayload()),
                (Expression) visit(context.percentage));
    }

    @Override
    public Node visitPatternRecognition(SqlBaseParser.PatternRecognitionContext context)
    {
        Relation child = (Relation) visit(context.aliasedRelation());

        if (context.MATCH_RECOGNIZE() == null) {
            return child;
        }

        Optional<OrderBy> orderBy = visitIfPresent(context.orderBy(), OrderBy.class);

        Optional<PatternSearchMode> searchMode = Optional.empty();
        if (context.INITIAL() != null) {
            searchMode = Optional.of(new PatternSearchMode(getLocation(context.INITIAL()), INITIAL));
        }
        else if (context.SEEK() != null) {
            searchMode = Optional.of(new PatternSearchMode(getLocation(context.SEEK()), SEEK));
        }

        PatternRecognitionRelation relation = new PatternRecognitionRelation(
                getLocation(context),
                child,
                visit(context.partition, Expression.class),
                orderBy,
                visit(context.measureDefinition(), MeasureDefinition.class),
                getRowsPerMatch(context.rowsPerMatch()),
                visitIfPresent(context.skipTo(), SkipTo.class),
                searchMode,
                (RowPattern) visit(context.rowPattern()),
                visit(context.subsetDefinition(), SubsetDefinition.class),
                visit(context.variableDefinition(), VariableDefinition.class));

        if (context.identifier() == null) {
            return relation;
        }

        List<Identifier> aliases = null;
        if (context.columnAliases() != null) {
            aliases = visit(context.columnAliases().identifier(), Identifier.class);
        }

        return new AliasedRelation(getLocation(context), relation, (Identifier) visit(context.identifier()), aliases);
    }

    @Override
    public Node visitMeasureDefinition(SqlBaseParser.MeasureDefinitionContext context)
    {
        return new MeasureDefinition(getLocation(context), (Expression) visit(context.expression()), (Identifier) visit(context.identifier()));
    }

    @Override
    public Node visitPivot(SqlBaseParser.PivotContext context)
    {
        Relation child = (Relation) visit(context.patternRecognition());

        if (context.PIVOT() == null) {
            return child;
        }

        List<PivotAggregation> aggregations = visit(context.pivotAggregation(), PivotAggregation.class);
        List<Expression> pivotColumns = buildPivotColumns(context.pivotColumns());
        List<PivotValueGroup> valueGroups = visit(context.pivotValueGroup(), PivotValueGroup.class);

        Optional<GroupBy> groupBy = Optional.empty();
        if (context.GROUP() != null) {
            groupBy = Optional.of((GroupBy) visit(context.groupBy()));
        }

        Pivot pivot = new Pivot(getLocation(context), child, aggregations, pivotColumns, valueGroups, groupBy);

        if (context.identifier() == null) {
            return pivot;
        }

        List<Identifier> aliases = null;
        if (context.columnAliases() != null) {
            aliases = visit(context.columnAliases().identifier(), Identifier.class);
        }

        return new AliasedRelation(getLocation(context), pivot, (Identifier) visit(context.identifier()), aliases);
    }

    @Override
    public Node visitPivotAggregation(SqlBaseParser.PivotAggregationContext context)
    {
        return new PivotAggregation(getLocation(context), getAliasedExpression(context.aliasedExpression()), getAlias(context.aliasedExpression()));
    }

    @Override
    public Node visitPivotValueGroup(SqlBaseParser.PivotValueGroupContext context)
    {
        if (context.aliasedExpression() != null) {
            return new PivotValueGroup(getLocation(context), List.of(getAliasedExpression(context.aliasedExpression())), getAlias(context.aliasedExpression()));
        }
        Optional<Identifier> alias = Optional.empty();
        if (context.identifier() != null) {
            alias = Optional.of((Identifier) visit(context.identifier()));
        }
        return new PivotValueGroup(
                getLocation(context),
                visit(context.expression(), Expression.class),
                alias);
    }

    private List<Expression> buildPivotColumns(SqlBaseParser.PivotColumnsContext context)
    {
        // A pivot column is a qualifiedName. The usual way to turn one into an Expression,
        // DereferenceExpression.from(QualifiedName), builds the nodes from a QualifiedName, which
        // carries no source locations; the resulting expression would have none either, so an
        // analyzer error on a pivot column (an unknown name, a type mismatch) would have no
        // position to point at. Build the column from the located identifiers instead, chaining
        // them into a DereferenceExpression for a compound name such as t.a.
        ImmutableList.Builder<Expression> builder = ImmutableList.builder();
        for (SqlBaseParser.QualifiedNameContext qualifiedNameContext : context.qualifiedName()) {
            List<Identifier> parts = visit(qualifiedNameContext.identifier(), Identifier.class);
            Expression column = parts.getFirst();
            for (Identifier part : parts.subList(1, parts.size())) {
                column = new DereferenceExpression(getLocation(qualifiedNameContext), column, part);
            }
            builder.add(column);
        }
        return builder.build();
    }

    private static Optional<RowsPerMatch> getRowsPerMatch(SqlBaseParser.RowsPerMatchContext context)
    {
        if (context == null) {
            return Optional.empty();
        }

        if (context.ONE() != null) {
            return Optional.of(ONE);
        }

        if (context.emptyMatchHandling() == null) {
            return Optional.of(ALL_SHOW_EMPTY);
        }

        if (context.emptyMatchHandling().SHOW() != null) {
            return Optional.of(ALL_SHOW_EMPTY);
        }

        if (context.emptyMatchHandling().OMIT() != null) {
            return Optional.of(ALL_OMIT_EMPTY);
        }

        return Optional.of(ALL_WITH_UNMATCHED);
    }

    @Override
    public Node visitSkipTo(SqlBaseParser.SkipToContext context)
    {
        if (context.PAST() != null) {
            return skipPastLastRow(getLocation(context));
        }

        if (context.NEXT() != null) {
            return skipToNextRow(getLocation(context));
        }

        if (context.FIRST() != null) {
            return skipToFirst(getLocation(context), (Identifier) visit(context.identifier()));
        }

        return skipToLast(getLocation(context), (Identifier) visit(context.identifier()));
    }

    @Override
    public Node visitSubsetDefinition(SqlBaseParser.SubsetDefinitionContext context)
    {
        return new SubsetDefinition(getLocation(context), (Identifier) visit(context.name), visit(context.union, Identifier.class));
    }

    @Override
    public Node visitVariableDefinition(SqlBaseParser.VariableDefinitionContext context)
    {
        return new VariableDefinition(getLocation(context), (Identifier) visit(context.identifier()), (Expression) visit(context.expression()));
    }

    @Override
    public Node visitAliasedRelation(SqlBaseParser.AliasedRelationContext context)
    {
        Relation child = (Relation) visit(context.relationPrimary());

        if (context.identifier() == null) {
            return child;
        }

        List<Identifier> aliases = null;
        if (context.columnAliases() != null) {
            aliases = visit(context.columnAliases().identifier(), Identifier.class);
        }

        return new AliasedRelation(getLocation(context), child, (Identifier) visit(context.identifier()), aliases);
    }

    @Override
    public Node visitTableName(SqlBaseParser.TableNameContext context)
    {
        if (context.queryPeriod() != null) {
            return new Table(getLocation(context), getQualifiedName(context.qualifiedName()), (QueryPeriod) visit(context.queryPeriod()), Optional.empty());
        }
        return new Table(getLocation(context), getQualifiedName(context.qualifiedName()));
    }

    @Override
    public Node visitSubqueryRelation(SqlBaseParser.SubqueryRelationContext context)
    {
        return new TableSubquery(getLocation(context), (Query) visit(context.query()));
    }

    @Override
    public Node visitUnnest(SqlBaseParser.UnnestContext context)
    {
        return new Unnest(getLocation(context), visit(context.expression(), Expression.class), context.ORDINALITY() != null);
    }

    @Override
    public Node visitLateral(SqlBaseParser.LateralContext context)
    {
        return new Lateral(getLocation(context), (Query) visit(context.query()));
    }

    @Override
    public Node visitNearest(SqlBaseParser.NearestContext context)
    {
        return new Nearest(
                getLocation(context),
                (Relation) visit(context.relation()),
                visitIfPresent(context.where, Expression.class),
                (Expression) visit(context.match));
    }

    @Override
    public Node visitTableFunctionInvocation(SqlBaseParser.TableFunctionInvocationContext context)
    {
        return visit(context.tableFunctionCall());
    }

    @Override
    public Node visitTableFunctionCall(SqlBaseParser.TableFunctionCallContext context)
    {
        QualifiedName name = getQualifiedName(context.qualifiedName());
        List<TableFunctionArgument> arguments = visit(context.tableFunctionArgument(), TableFunctionArgument.class);
        List<List<QualifiedName>> copartitioning = ImmutableList.of();
        if (context.COPARTITION() != null) {
            copartitioning = context.copartitionTables().stream()
                    .map(tablesList -> tablesList.qualifiedName().stream()
                            .map(this::getQualifiedName)
                            .collect(toImmutableList()))
                    .collect(toImmutableList());
        }

        return new TableFunctionInvocation(getLocation(context), name, arguments, copartitioning);
    }

    @Override
    public Node visitTableFunctionArgument(SqlBaseParser.TableFunctionArgumentContext context)
    {
        Optional<Identifier> name = visitIfPresent(context.identifier(), Identifier.class);
        Node value;
        if (context.tableArgument() != null) {
            value = visit(context.tableArgument());
        }
        else if (context.descriptorArgument() != null) {
            value = visit(context.descriptorArgument());
        }
        else {
            value = visit(context.expression());
        }

        return new TableFunctionArgument(getLocation(context), name, value);
    }

    @Override
    public Node visitTableArgument(SqlBaseParser.TableArgumentContext context)
    {
        Relation table = (Relation) visit(context.tableArgumentRelation());

        Optional<List<Expression>> partitionBy = Optional.empty();
        if (context.PARTITION() != null) {
            partitionBy = Optional.of(visit(context.expression(), Expression.class));
        }

        Optional<OrderBy> orderBy = Optional.empty();
        if (context.ORDER() != null) {
            orderBy = Optional.of(new OrderBy(getLocation(context.ORDER()), visit(context.sortItem(), SortItem.class)));
        }

        Optional<EmptyTableTreatment> emptyTableTreatment = Optional.empty();
        if (context.PRUNE() != null) {
            emptyTableTreatment = Optional.of(new EmptyTableTreatment(getLocation(context.PRUNE()), Treatment.PRUNE));
        }
        else if (context.KEEP() != null) {
            emptyTableTreatment = Optional.of(new EmptyTableTreatment(getLocation(context.KEEP()), Treatment.KEEP));
        }

        return new TableFunctionTableArgument(getLocation(context), table, partitionBy, orderBy, emptyTableTreatment);
    }

    @Override
    public Node visitTableArgumentTable(SqlBaseParser.TableArgumentTableContext context)
    {
        Relation relation = new Table(getLocation(context.TABLE()), getQualifiedName(context.qualifiedName()));

        if (context.identifier() != null) {
            Identifier alias = (Identifier) visit(context.identifier());
            if (context.AS() == null) {
                validateArgumentAlias(alias, context.identifier());
            }
            List<Identifier> columnNames = null;
            if (context.columnAliases() != null) {
                columnNames = visit(context.columnAliases().identifier(), Identifier.class);
            }
            relation = new AliasedRelation(getLocation(context.TABLE()), relation, alias, columnNames);
        }

        return relation;
    }

    @Override
    public Node visitTableArgumentQuery(SqlBaseParser.TableArgumentQueryContext context)
    {
        Relation relation = new TableSubquery(getLocation(context.TABLE()), (Query) visit(context.query()));

        if (context.identifier() != null) {
            Identifier alias = (Identifier) visit(context.identifier());
            if (context.AS() == null) {
                validateArgumentAlias(alias, context.identifier());
            }
            List<Identifier> columnNames = null;
            if (context.columnAliases() != null) {
                columnNames = visit(context.columnAliases().identifier(), Identifier.class);
            }
            relation = new AliasedRelation(getLocation(context.TABLE()), relation, alias, columnNames);
        }

        return relation;
    }

    @Override
    public Node visitDescriptorArgument(SqlBaseParser.DescriptorArgumentContext context)
    {
        if (context.NULL() != null) {
            return nullDescriptorArgument(getLocation(context));
        }
        List<DescriptorField> fields = visit(context.descriptorField(), DescriptorField.class);
        return descriptorArgument(getLocation(context), new Descriptor(getLocation(context.DESCRIPTOR()), fields));
    }

    @Override
    public Node visitDescriptorField(SqlBaseParser.DescriptorFieldContext context)
    {
        return new DescriptorField(getLocation(context), (Identifier) visit(context.identifier()), visitIfPresent(context.type(), DataType.class));
    }

    @Override
    public Node visitParenthesizedRelation(SqlBaseParser.ParenthesizedRelationContext context)
    {
        return visit(context.relation());
    }

    // ********************* predicates *******************

    @Override
    public Node visitPredicated(SqlBaseParser.PredicatedContext context)
    {
        if (context.predicate() != null) {
            return new Predicated(
                    getLocation(context.predicate()),
                    (Expression) visit(context.valueExpression),
                    (Predicate) visit(context.predicate()));
        }

        return visit(context.valueExpression);
    }

    @Override
    public Node visitComparison(SqlBaseParser.ComparisonContext context)
    {
        return new ComparisonPredicate(
                getLocation(context.comparisonOperator()),
                getComparisonOperator(((TerminalNode) context.comparisonOperator().getChild(0)).getSymbol()),
                (Expression) visit(context.right));
    }

    @Override
    public Node visitDistinctFrom(SqlBaseParser.DistinctFromContext context)
    {
        return new DistinctFromPredicate(getLocation(context), context.NOT() != null, (Expression) visit(context.right));
    }

    @Override
    public Node visitOverlaps(SqlBaseParser.OverlapsContext context)
    {
        return new OverlapsPredicate(
                getLocation(context.OVERLAPS()),
                (Expression) visit(context.right));
    }

    @Override
    public Node visitBetween(SqlBaseParser.BetweenContext context)
    {
        Optional<Symmetry> symmetry = Optional.empty();
        if (context.SYMMETRIC() != null) {
            symmetry = Optional.of(Symmetry.SYMMETRIC);
        }
        else if (context.ASYMMETRIC() != null) {
            symmetry = Optional.of(Symmetry.ASYMMETRIC);
        }

        return new BetweenPredicate(
                getLocation(context),
                context.NOT() != null,
                symmetry,
                (Expression) visit(context.lower),
                (Expression) visit(context.upper));
    }

    @Override
    public Node visitNullPredicate(SqlBaseParser.NullPredicateContext context)
    {
        return new IsNullPredicate(getLocation(context), context.NOT() != null);
    }

    @Override
    public Node visitBooleanTest(SqlBaseParser.BooleanTestContext context)
    {
        TruthValue truthValue = switch (context.truthValue.getType()) {
            case SqlBaseLexer.TRUE -> TruthValue.TRUE;
            case SqlBaseLexer.FALSE -> TruthValue.FALSE;
            case SqlBaseLexer.UNKNOWN -> TruthValue.UNKNOWN;
            default -> throw new IllegalArgumentException("Unsupported truth value: " + context.truthValue.getText());
        };

        return new BooleanTestPredicate(getLocation(context), context.NOT() != null, truthValue);
    }

    @Override
    public Node visitLike(SqlBaseParser.LikeContext context)
    {
        return new LikePredicate(
                getLocation(context),
                context.NOT() != null,
                (Expression) visit(context.pattern),
                visitIfPresent(context.escape, Expression.class));
    }

    @Override
    public Node visitInList(SqlBaseParser.InListContext context)
    {
        return new InPredicate(
                getLocation(context),
                context.NOT() != null,
                new InListExpression(getLocation(context), visit(context.expression(), Expression.class)));
    }

    @Override
    public Node visitInSubquery(SqlBaseParser.InSubqueryContext context)
    {
        return new InPredicate(
                getLocation(context),
                context.NOT() != null,
                new SubqueryExpression(getLocation(context), (Query) visit(context.query())));
    }

    @Override
    public Node visitExists(SqlBaseParser.ExistsContext context)
    {
        return new ExistsPredicate(getLocation(context), new SubqueryExpression(getLocation(context), (Query) visit(context.query())));
    }

    @Override
    public Node visitUnique(SqlBaseParser.UniqueContext context)
    {
        return new UniquePredicate(getLocation(context), new SubqueryExpression(getLocation(context), (Query) visit(context.query())));
    }

    @Override
    public Node visitQuantifiedComparison(SqlBaseParser.QuantifiedComparisonContext context)
    {
        return new QuantifiedComparisonPredicate(
                getLocation(context.comparisonOperator()),
                getComparisonOperator(((TerminalNode) context.comparisonOperator().getChild(0)).getSymbol()),
                getComparisonQuantifier(((TerminalNode) context.comparisonQuantifier().getChild(0)).getSymbol()),
                new SubqueryExpression(getLocation(context.query()), (Query) visit(context.query())));
    }

    @Override
    public Node visitMatch(SqlBaseParser.MatchContext context)
    {
        MatchPredicate.Type type = MatchPredicate.Type.SIMPLE;
        if (context.matchType != null) {
            type = switch (context.matchType.getType()) {
                case SqlBaseLexer.SIMPLE -> MatchPredicate.Type.SIMPLE;
                case SqlBaseLexer.PARTIAL -> MatchPredicate.Type.PARTIAL;
                case SqlBaseLexer.FULL -> MatchPredicate.Type.FULL;
                default -> throw new IllegalArgumentException("Unsupported MATCH type: " + context.matchType.getText());
            };
        }
        return new MatchPredicate(
                getLocation(context),
                context.UNIQUE() != null,
                type,
                new SubqueryExpression(getLocation(context.query()), (Query) visit(context.query())));
    }

    // ************** value expressions **************

    @Override
    public Node visitArithmeticUnary(SqlBaseParser.ArithmeticUnaryContext context)
    {
        Expression child = (Expression) visit(context.valueExpression());

        return switch (context.operator.getType()) {
            case SqlBaseLexer.MINUS -> ArithmeticUnaryExpression.negative(getLocation(context), child);
            case SqlBaseLexer.PLUS -> ArithmeticUnaryExpression.positive(getLocation(context), child);
            default -> throw new UnsupportedOperationException("Unsupported sign: " + context.operator.getText());
        };
    }

    @Override
    public Node visitArithmeticBinary(SqlBaseParser.ArithmeticBinaryContext context)
    {
        return new ArithmeticBinaryExpression(
                getLocation(context.operator),
                getArithmeticBinaryOperator(context.operator),
                (Expression) visit(context.left),
                (Expression) visit(context.right));
    }

    @Override
    public Node visitConcatenation(SqlBaseParser.ConcatenationContext context)
    {
        return new FunctionCall(
                getLocation(context.CONCAT()),
                QualifiedName.of("concat"),
                ImmutableList.of(
                        (Expression) visit(context.left),
                        (Expression) visit(context.right)));
    }

    @Override
    public Node visitAtTimeZone(SqlBaseParser.AtTimeZoneContext context)
    {
        return new AtTimeZone(
                getLocation(context.AT()),
                (Expression) visit(context.valueExpression()),
                (Expression) visit(context.timeZoneSpecifier()));
    }

    @Override
    public Node visitAtLocal(SqlBaseParser.AtLocalContext context)
    {
        return new AtLocal(
                getLocation(context.AT()),
                (Expression) visit(context.valueExpression()));
    }

    @Override
    public Node visitCollate(SqlBaseParser.CollateContext context)
    {
        if (context.valueExpression() instanceof SqlBaseParser.CollateContext) {
            // ISO/IEC 9075-2 6.32: a character factor has at most one collate clause, so a second
            // one applies only to a parenthesized expression
            throw parseError("An expression can have only one COLLATE clause; use parentheses to change its collation", context);
        }
        return new CollateExpression(
                getLocation(context.COLLATE()),
                (Expression) visit(context.valueExpression()),
                (Identifier) visit(context.collation),
                padAttribute(context.padAttribute()));
    }

    private static Optional<PadAttribute> padAttribute(SqlBaseParser.PadAttributeContext context)
    {
        if (context == null) {
            return Optional.empty();
        }
        return Optional.of(context.SPACE() != null ? PadAttribute.PAD_SPACE : PadAttribute.NO_PAD);
    }

    @Override
    public Node visitCollationFor(SqlBaseParser.CollationForContext context)
    {
        return new CollationFor(getLocation(context), (Expression) visit(context.valueExpression()));
    }

    @Override
    public Node visitTimeZoneInterval(SqlBaseParser.TimeZoneIntervalContext context)
    {
        return visit(context.interval());
    }

    @Override
    public Node visitTimeZoneString(SqlBaseParser.TimeZoneStringContext context)
    {
        return visit(context.string());
    }

    // ********************* primary expressions **********************

    @Override
    public Node visitParenthesizedExpression(SqlBaseParser.ParenthesizedExpressionContext context)
    {
        return visit(context.expression());
    }

    @Override
    public Node visitIntervalValueExpression(SqlBaseParser.IntervalValueExpressionContext context)
    {
        Expression expression = (Expression) visit(context.valueExpression());
        check(expression instanceof ArithmeticBinaryExpression binary && binary.getOperator() == ArithmeticBinaryExpression.Operator.SUBTRACT,
                "Qualified datetime difference must be a subtraction",
                context);
        ArithmeticBinaryExpression subtraction = (ArithmeticBinaryExpression) expression;
        return new IntervalValueExpression(
                getLocation(context),
                subtraction.getLeft(),
                subtraction.getRight(),
                new IntervalDataType(getLocation(context), (IntervalQualifier) visit(context.intervalQualifier())));
    }

    @Override
    public Node visitRowConstructor(SqlBaseParser.RowConstructorContext context)
    {
        if (context.fieldConstructor().isEmpty()) {
            return new Row(getLocation(context), visit(context.expression(), Expression.class).stream()
                    .map(expression -> new Row.Field(expression.getLocation().orElseThrow(), Optional.empty(), expression))
                    .toList());
        }
        return new Row(getLocation(context), visit(context.fieldConstructor(), Row.Field.class));
    }

    @Override
    public Node visitFieldConstructor(SqlBaseParser.FieldConstructorContext context)
    {
        return new Row.Field(
                getLocation(context),
                getAlias(context.aliasedExpression()),
                getAliasedExpression(context.aliasedExpression()));
    }

    @Override
    public Node visitArrayConstructor(SqlBaseParser.ArrayConstructorContext context)
    {
        return new Array(getLocation(context), visit(context.expression(), Expression.class));
    }

    @Override
    public Node visitCast(SqlBaseParser.CastContext context)
    {
        boolean isTryCast = context.TRY_CAST() != null;
        DataType type = (DataType) visit(context.type());
        if (containsCollateClause(type)) {
            // ISO/IEC 9075-2 6.13 SR 1b: a cast target has the collation of its character set
            throw parseError("COLLATE is not allowed in a CAST target type; use expression COLLATE collation", context.type());
        }
        return new Cast(getLocation(context), (Expression) visit(context.expression()), type, isTryCast);
    }

    private static boolean containsCollateClause(Node node)
    {
        return node instanceof CollatedDataType || node.getChildren().stream().anyMatch(child -> containsCollateClause(child));
    }

    @Override
    public Node visitCurrentDate(SqlBaseParser.CurrentDateContext context)
    {
        return new CurrentDate(getLocation(context));
    }

    @Override
    public Node visitLocalTimestamp(SqlBaseParser.LocalTimestampContext context)
    {
        return parsePrecision(context.precision)
                .map(precision -> new LocalTimestamp(getLocation(context), precision))
                .orElseGet(() -> new LocalTimestamp(getLocation(context)));
    }

    @Override
    public Node visitCurrentTime(SqlBaseParser.CurrentTimeContext context)
    {
        return parsePrecision(context.precision)
                .map(precision -> new CurrentTime(getLocation(context), Optional.of(precision)))
                .orElseGet(() -> new CurrentTime(getLocation(context), Optional.empty()));
    }

    @Override
    public Node visitLocalTime(SqlBaseParser.LocalTimeContext context)
    {
        return parsePrecision(context.precision)
                .map(precision -> new LocalTime(getLocation(context), precision))
                .orElseGet(() -> new LocalTime(getLocation(context)));
    }

    @Override
    public Node visitCurrentTimestamp(SqlBaseParser.CurrentTimestampContext context)
    {
        return parsePrecision(context.precision)
                .map(precision -> new CurrentTimestamp(getLocation(context), Optional.of(precision)))
                .orElseGet(() -> new CurrentTimestamp(getLocation(context), Optional.empty()));
    }

    private static Optional<Integer> parsePrecision(Token precision)
    {
        if (precision == null) {
            return Optional.empty();
        }

        return Optional.of(Integer.parseInt(precision.getText()));
    }

    @Override
    public Node visitCurrentCatalog(SqlBaseParser.CurrentCatalogContext context)
    {
        return new CurrentCatalog(getLocation(context.CURRENT_CATALOG()));
    }

    @Override
    public Node visitCurrentSchema(SqlBaseParser.CurrentSchemaContext context)
    {
        return new CurrentSchema(getLocation(context.CURRENT_SCHEMA()));
    }

    @Override
    public Node visitCurrentUser(SqlBaseParser.CurrentUserContext context)
    {
        return new CurrentUser(getLocation(context.CURRENT_USER()));
    }

    @Override
    public Node visitCurrentPath(SqlBaseParser.CurrentPathContext context)
    {
        return new CurrentPath(getLocation(context.CURRENT_PATH()));
    }

    @Override
    public Node visitExtract(SqlBaseParser.ExtractContext context)
    {
        String fieldString = context.identifier().getText();
        Extract.Field field;
        try {
            field = Extract.Field.valueOf(fieldString.toUpperCase(ENGLISH));
        }
        catch (IllegalArgumentException e) {
            throw parseError(
                    "Invalid EXTRACT field %s, valid fields are: %s".formatted(
                            fieldString,
                            Stream.of(Extract.Field.values())
                                    .map(Enum::name)
                                    .collect(joining(", "))),
                    context);
        }
        return new Extract(getLocation(context), (Expression) visit(context.valueExpression()), field);
    }

    /**
     * Returns the corresponding {@link FunctionCall} for the `LISTAGG` primary expression.
     * <p>
     * Although the syntax tree should represent the structure of the original parsed query
     * as closely as possible and any semantic interpretation should be part of the
     * analysis/planning phase, in case of `LISTAGG` aggregation function it is more pragmatic
     * now to create a synthetic {@link FunctionCall} expression during the parsing of the syntax tree.
     *
     * @param context `LISTAGG` expression context
     */
    @Override
    public Node visitListagg(SqlBaseParser.ListaggContext context)
    {
        Optional<Window> window = visitIfPresent(context.over(), Window.class);
        OrderBy orderBy = (OrderBy) visit(context.orderBy());
        boolean distinct = isDistinct(context.setQuantifier());

        Expression expression = (Expression) visit(context.expression());
        StringLiteral separator = context.string() == null ? new StringLiteral(getLocation(context), "") : visitString(context.string());
        BooleanLiteral overflowError = new BooleanLiteral(getLocation(context), "true");
        StringLiteral overflowFiller = new StringLiteral(getLocation(context), "...");
        BooleanLiteral showOverflowEntryCount = new BooleanLiteral(getLocation(context), "false");

        SqlBaseParser.ListAggOverflowBehaviorContext overflowBehavior = context.listAggOverflowBehavior();
        if (overflowBehavior != null) {
            if (overflowBehavior.ERROR() != null) {
                overflowError = new BooleanLiteral(getLocation(context), "true");
            }
            else if (overflowBehavior.TRUNCATE() != null) {
                overflowError = new BooleanLiteral(getLocation(context), "false");
                if (overflowBehavior.string() != null) {
                    overflowFiller = visitString(overflowBehavior.string());
                }
                SqlBaseParser.ListaggCountIndicationContext listaggCountIndicationContext = overflowBehavior.listaggCountIndication();
                if (listaggCountIndicationContext.WITH() != null) {
                    showOverflowEntryCount = new BooleanLiteral(getLocation(context), "true");
                }
                else if (listaggCountIndicationContext.WITHOUT() != null) {
                    showOverflowEntryCount = new BooleanLiteral(getLocation(context), "false");
                }
            }
        }

        List<Expression> arguments = ImmutableList.of(expression, separator, overflowError, overflowFiller, showOverflowEntryCount);

        // TODO model this as a ListAgg node in the AST
        return new FunctionCall(
                Optional.of(getLocation(context)),
                QualifiedName.of("LISTAGG"),
                window,
                visitIfPresent(context.filter(), Expression.class),
                Optional.of(orderBy),
                distinct,
                Optional.empty(),
                Optional.empty(),
                arguments);
    }

    @Override
    public Node visitTrim(SqlBaseParser.TrimContext context)
    {
        if (context.FROM() != null && context.trimsSpecification() == null && context.trimChar == null) {
            throw parseError("The 'trim' function must have specification, char or both arguments when it takes FROM", context);
        }

        Trim.Specification specification = context.trimsSpecification() == null ? Trim.Specification.BOTH : toTrimSpecification((Token) context.trimsSpecification().getChild(0).getPayload());
        return new Trim(
                getLocation(context),
                specification,
                (Expression) visit(context.trimSource),
                visitIfPresent(context.trimChar, Expression.class));
    }

    private static Trim.Specification toTrimSpecification(Token token)
    {
        return switch (token.getType()) {
            case SqlBaseLexer.BOTH -> Trim.Specification.BOTH;
            case SqlBaseLexer.LEADING -> Trim.Specification.LEADING;
            case SqlBaseLexer.TRAILING -> Trim.Specification.TRAILING;
            default -> throw new IllegalArgumentException("Unsupported trim specification: " + token.getText());
        };
    }

    @Override
    public Node visitJsonExists(SqlBaseParser.JsonExistsContext context)
    {
        JsonPathInvocation jsonPathInvocation = (JsonPathInvocation) visit(context.jsonPathInvocation());

        SqlBaseParser.JsonExistsErrorBehaviorContext errorBehaviorContext = context.jsonExistsErrorBehavior();
        JsonExists.ErrorBehavior errorBehavior;
        if (errorBehaviorContext == null || errorBehaviorContext.FALSE() != null) {
            errorBehavior = FALSE;
        }
        else if (errorBehaviorContext.TRUE() != null) {
            errorBehavior = TRUE;
        }
        else if (errorBehaviorContext.UNKNOWN() != null) {
            errorBehavior = UNKNOWN;
        }
        else if (errorBehaviorContext.ERROR() != null) {
            errorBehavior = ERROR;
        }
        else {
            throw parseError("Unexpected error behavior: " + errorBehaviorContext.getText(), errorBehaviorContext);
        }

        return new JsonExists(
                getLocation(context),
                jsonPathInvocation,
                errorBehavior);
    }

    @Override
    public Node visitJsonValue(SqlBaseParser.JsonValueContext context)
    {
        JsonPathInvocation jsonPathInvocation = (JsonPathInvocation) visit(context.jsonPathInvocation());

        Optional<DataType> returnedType = visitIfPresent(context.type(), DataType.class);

        SqlBaseParser.JsonValueBehaviorContext emptyBehaviorContext = context.emptyBehavior;
        JsonValue.EmptyOrErrorBehavior emptyBehavior;
        Optional<Expression> emptyDefault = Optional.empty();
        if (emptyBehaviorContext == null || emptyBehaviorContext.NULL() != null) {
            emptyBehavior = JsonValue.EmptyOrErrorBehavior.NULL;
        }
        else if (emptyBehaviorContext.ERROR() != null) {
            emptyBehavior = JsonValue.EmptyOrErrorBehavior.ERROR;
        }
        else if (emptyBehaviorContext.DEFAULT() != null) {
            emptyBehavior = DEFAULT;
            emptyDefault = visitIfPresent(emptyBehaviorContext.expression(), Expression.class);
        }
        else {
            throw parseError("Unexpected empty behavior: " + emptyBehaviorContext.getText(), emptyBehaviorContext);
        }

        SqlBaseParser.JsonValueBehaviorContext errorBehaviorContext = context.errorBehavior;
        JsonValue.EmptyOrErrorBehavior errorBehavior;
        Optional<Expression> errorDefault = Optional.empty();
        if (errorBehaviorContext == null || errorBehaviorContext.NULL() != null) {
            errorBehavior = JsonValue.EmptyOrErrorBehavior.NULL;
        }
        else if (errorBehaviorContext.ERROR() != null) {
            errorBehavior = JsonValue.EmptyOrErrorBehavior.ERROR;
        }
        else if (errorBehaviorContext.DEFAULT() != null) {
            errorBehavior = DEFAULT;
            errorDefault = visitIfPresent(errorBehaviorContext.expression(), Expression.class);
        }
        else {
            throw parseError("Unexpected error behavior: " + errorBehaviorContext.getText(), errorBehaviorContext);
        }

        return new JsonValue(
                getLocation(context),
                jsonPathInvocation,
                returnedType,
                emptyBehavior,
                emptyDefault,
                errorBehavior,
                errorDefault);
    }

    @Override
    public Node visitJsonConstructor(SqlBaseParser.JsonConstructorContext context)
    {
        Expression jsonInput = (Expression) visit(context.jsonValueExpression().expression());

        JsonFormat inputFormat;
        if (context.jsonValueExpression().FORMAT() == null) {
            inputFormat = JSON;
        }
        else {
            inputFormat = getJsonFormat(context.jsonValueExpression().jsonRepresentation());
        }

        return new JsonConstructor(getLocation(context), jsonInput, inputFormat);
    }

    @Override
    public Node visitJsonQuery(SqlBaseParser.JsonQueryContext context)
    {
        JsonPathInvocation jsonPathInvocation = (JsonPathInvocation) visit(context.jsonPathInvocation());

        Optional<DataType> returnedType = visitIfPresent(context.type(), DataType.class);

        Optional<JsonFormat> jsonOutputFormat = Optional.empty();
        if (context.FORMAT() != null) {
            jsonOutputFormat = Optional.of(getJsonFormat(context.jsonRepresentation()));
        }

        SqlBaseParser.JsonQueryWrapperBehaviorContext wrapperBehaviorContext = context.jsonQueryWrapperBehavior();
        JsonQuery.ArrayWrapperBehavior wrapperBehavior;
        if (wrapperBehaviorContext == null || wrapperBehaviorContext.WITHOUT() != null) {
            wrapperBehavior = WITHOUT;
        }
        else if (wrapperBehaviorContext.CONDITIONAL() != null) {
            wrapperBehavior = CONDITIONAL;
        }
        else {
            wrapperBehavior = UNCONDITIONAL;
        }

        Optional<JsonQuery.QuotesBehavior> quotesBehavior = Optional.empty();
        if (context.KEEP() != null) {
            quotesBehavior = Optional.of(KEEP);
        }
        else if (context.OMIT() != null) {
            quotesBehavior = Optional.of(OMIT);
        }

        SqlBaseParser.JsonQueryBehaviorContext emptyBehaviorContext = context.emptyBehavior;
        JsonQuery.EmptyOrErrorBehavior emptyBehavior;
        if (emptyBehaviorContext == null || emptyBehaviorContext.NULL() != null) {
            emptyBehavior = JsonQuery.EmptyOrErrorBehavior.NULL;
        }
        else if (emptyBehaviorContext.ERROR() != null) {
            emptyBehavior = JsonQuery.EmptyOrErrorBehavior.ERROR;
        }
        else if (emptyBehaviorContext.ARRAY() != null) {
            emptyBehavior = EMPTY_ARRAY;
        }
        else if (emptyBehaviorContext.OBJECT() != null) {
            emptyBehavior = EMPTY_OBJECT;
        }
        else {
            throw parseError("Unexpected empty behavior: " + emptyBehaviorContext.getText(), emptyBehaviorContext);
        }

        SqlBaseParser.JsonQueryBehaviorContext errorBehaviorContext = context.errorBehavior;
        JsonQuery.EmptyOrErrorBehavior errorBehavior;
        if (errorBehaviorContext == null || errorBehaviorContext.NULL() != null) {
            errorBehavior = JsonQuery.EmptyOrErrorBehavior.NULL;
        }
        else if (errorBehaviorContext.ERROR() != null) {
            errorBehavior = JsonQuery.EmptyOrErrorBehavior.ERROR;
        }
        else if (errorBehaviorContext.ARRAY() != null) {
            errorBehavior = EMPTY_ARRAY;
        }
        else if (errorBehaviorContext.OBJECT() != null) {
            errorBehavior = EMPTY_OBJECT;
        }
        else {
            throw parseError("Unexpected error behavior: " + errorBehaviorContext.getText(), errorBehaviorContext);
        }

        return new JsonQuery(
                getLocation(context),
                jsonPathInvocation,
                returnedType,
                jsonOutputFormat,
                wrapperBehavior,
                quotesBehavior,
                emptyBehavior,
                errorBehavior);
    }

    @Override
    public Node visitJsonPathInvocation(SqlBaseParser.JsonPathInvocationContext context)
    {
        Expression jsonInput = (Expression) visit(context.jsonValueExpression().expression());

        JsonFormat inputFormat;
        if (context.jsonValueExpression().FORMAT() == null) {
            inputFormat = JSON; // default
        }
        else {
            inputFormat = getJsonFormat(context.jsonValueExpression().jsonRepresentation());
        }

        StringLiteral jsonPath = visitString(context.path);
        Optional<Identifier> pathName = visitIfPresent(context.pathName, Identifier.class);
        List<JsonPathParameter> pathParameters = visit(context.jsonArgument(), JsonPathParameter.class);

        return new JsonPathInvocation(getLocation(context), jsonInput, inputFormat, jsonPath, pathName, pathParameters);
    }

    private static JsonFormat getJsonFormat(SqlBaseParser.JsonRepresentationContext context)
    {
        if (context.UTF8() != null) {
            return UTF8;
        }
        if (context.UTF16() != null) {
            return UTF16;
        }
        if (context.UTF32() != null) {
            return UTF32;
        }
        return JSON;
    }

    @Override
    public Node visitJsonArgument(SqlBaseParser.JsonArgumentContext context)
    {
        return new JsonPathParameter(
                getLocation(context),
                (Identifier) visit(context.identifier()),
                (Expression) visit(context.jsonValueExpression().expression()),
                Optional.ofNullable(context.jsonValueExpression().jsonRepresentation())
                        .map(AstBuilder::getJsonFormat));
    }

    @Override
    public Node visitJsonSerialize(SqlBaseParser.JsonSerializeContext context)
    {
        Expression jsonInput = (Expression) visit(context.jsonValueExpression().expression());

        JsonFormat inputFormat;
        if (context.jsonValueExpression().FORMAT() == null) {
            inputFormat = JSON;
        }
        else {
            inputFormat = getJsonFormat(context.jsonValueExpression().jsonRepresentation());
        }

        Optional<DataType> returnedType = visitIfPresent(context.type(), DataType.class);

        Optional<JsonFormat> jsonOutputFormat = Optional.empty();
        if (context.FORMAT() != null) {
            jsonOutputFormat = Optional.of(getJsonFormat(context.jsonRepresentation()));
        }

        JsonSerialize.OnErrorBehavior errorBehavior = (context.errorBehavior != null && context.errorBehavior.NULL() != null)
                ? JsonSerialize.OnErrorBehavior.NULL
                : JsonSerialize.OnErrorBehavior.ERROR;

        return new JsonSerialize(
                getLocation(context),
                jsonInput,
                inputFormat,
                returnedType,
                jsonOutputFormat,
                errorBehavior);
    }

    @Override
    public Node visitJsonObject(SqlBaseParser.JsonObjectContext context)
    {
        List<JsonObjectMember> members = visit(context.jsonObjectMember(), JsonObjectMember.class);

        boolean nullOnNull = context.ABSENT() == null;
        boolean uniqueKeys = context.WITH() != null;

        Optional<DataType> returnedType = visitIfPresent(context.type(), DataType.class);

        Optional<JsonFormat> jsonOutputFormat = Optional.empty();
        if (context.FORMAT() != null) {
            jsonOutputFormat = Optional.of(getJsonFormat(context.jsonRepresentation()));
        }

        return new JsonObject(getLocation(context), members, nullOnNull, uniqueKeys, returnedType, jsonOutputFormat);
    }

    @Override
    public Node visitJsonObjectMember(SqlBaseParser.JsonObjectMemberContext context)
    {
        return new JsonObjectMember(
                getLocation(context),
                (Expression) visit(context.expression()),
                (Expression) visit(context.jsonValueExpression().expression()),
                Optional.ofNullable(context.jsonValueExpression().jsonRepresentation())
                        .map(AstBuilder::getJsonFormat));
    }

    @Override
    public Node visitJsonArray(SqlBaseParser.JsonArrayContext context)
    {
        List<JsonArrayElement> elements = visit(context.jsonValueExpression(), JsonArrayElement.class);

        boolean nullOnNull = context.NULL(0) != null && context.NULL(1) != null; // "NULL ON NULL"

        Optional<DataType> returnedType = visitIfPresent(context.type(), DataType.class);

        Optional<JsonFormat> jsonOutputFormat = Optional.empty();
        if (context.FORMAT() != null) {
            jsonOutputFormat = Optional.of(getJsonFormat(context.jsonRepresentation()));
        }

        return new JsonArray(getLocation(context), elements, nullOnNull, returnedType, jsonOutputFormat);
    }

    @Override
    public Node visitJsonValueExpression(SqlBaseParser.JsonValueExpressionContext context)
    {
        return new JsonArrayElement(
                getLocation(context),
                (Expression) visit(context.expression()),
                Optional.ofNullable(context.jsonRepresentation())
                        .map(AstBuilder::getJsonFormat));
    }

    @Override
    public Node visitSubstring(SqlBaseParser.SubstringContext context)
    {
        return new FunctionCall(getLocation(context), QualifiedName.of("substr"), visit(context.valueExpression(), Expression.class));
    }

    @Override
    public Node visitPosition(SqlBaseParser.PositionContext context)
    {
        List<Expression> arguments = visit(context.valueExpression(), Expression.class).reversed();
        return new FunctionCall(getLocation(context), QualifiedName.of("strpos"), arguments);
    }

    @Override
    public Node visitOverlay(SqlBaseParser.OverlayContext context)
    {
        return new Overlay(
                getLocation(context),
                (Expression) visit(context.source),
                (Expression) visit(context.replacement),
                (Expression) visit(context.start),
                visitIfPresent(context.length, Expression.class));
    }

    @Override
    public Node visitNormalize(SqlBaseParser.NormalizeContext context)
    {
        Expression str = (Expression) visit(context.valueExpression());
        String normalForm = Optional.ofNullable(context.normalForm()).map(ParserRuleContext::getText).orElse("NFC");
        return new FunctionCall(
                getLocation(context),
                QualifiedName.of(ImmutableList.of(new Identifier("normalize", true))), // delimited to avoid ambiguity with NORMALIZE SQL construct
                ImmutableList.of(str, new StringLiteral(getLocation(context), normalForm)));
    }

    @Override
    public Node visitSubscript(SqlBaseParser.SubscriptContext context)
    {
        return new SubscriptExpression(getLocation(context), (Expression) visit(context.value), (Expression) visit(context.index));
    }

    @Override
    public Node visitArrayWildcardSubscript(SqlBaseParser.ArrayWildcardSubscriptContext context)
    {
        return new ArrayWildcardSubscript(getLocation(context), (Expression) visit(context.value));
    }

    @Override
    public Node visitSubqueryExpression(SqlBaseParser.SubqueryExpressionContext context)
    {
        return new SubqueryExpression(getLocation(context), (Query) visit(context.query()));
    }

    @Override
    public Node visitDereference(SqlBaseParser.DereferenceContext context)
    {
        return new DereferenceExpression(
                getLocation(context),
                (Expression) visit(context.base),
                (Identifier) visit(context.fieldName));
    }

    @Override
    public Node visitStringLiteralDereference(SqlBaseParser.StringLiteralDereferenceContext context)
    {
        // SQL:2023 T863: `<base>.<character string literal>` names a JSON
        // member whose name is the literal's content. Normalize to a
        // delimited-identifier dereference so downstream analysis treats it
        // uniformly with `base."name"` (T861); the case-sensitive,
        // arbitrary-character member name is preserved verbatim.
        StringLiteral literal = (StringLiteral) visit(context.stringField);
        Identifier field = new Identifier(getLocation(context.stringField), literal.getValue(), true);
        return new DereferenceExpression(getLocation(context), (Expression) visit(context.base), field);
    }

    @Override
    public Node visitColumnReference(SqlBaseParser.ColumnReferenceContext context)
    {
        return visit(context.identifier());
    }

    @Override
    public Node visitSimpleCase(SqlBaseParser.SimpleCaseContext context)
    {
        return new SimpleCaseExpression(
                getLocation(context),
                (Expression) visit(context.operand),
                visit(context.simpleWhenClause(), WhenClause.class),
                visitIfPresent(context.elseExpression, Expression.class));
    }

    @Override
    public Node visitSearchedCase(SqlBaseParser.SearchedCaseContext context)
    {
        return new SearchedCaseExpression(
                getLocation(context),
                visit(context.searchedWhenClause(), WhenClause.class),
                visitIfPresent(context.elseExpression, Expression.class));
    }

    @Override
    public Node visitSimpleWhenClause(SqlBaseParser.SimpleWhenClauseContext context)
    {
        if (context.partial != null) {
            return new WhenClause(getLocation(context), (Predicate) visit(context.partial), (Expression) visit(context.result));
        }
        return new WhenClause(getLocation(context), (Expression) visit(context.condition), (Expression) visit(context.result));
    }

    @Override
    public Node visitSearchedWhenClause(SqlBaseParser.SearchedWhenClauseContext context)
    {
        return new WhenClause(getLocation(context), (Expression) visit(context.condition), (Expression) visit(context.result));
    }

    @Override
    public Node visitFunctionCall(SqlBaseParser.FunctionCallContext context)
    {
        Optional<Expression> filter = visitIfPresent(context.filter(), Expression.class);
        Optional<Window> window = visitIfPresent(context.over(), Window.class);

        Optional<OrderBy> orderBy = visitIfPresent(context.orderBy(), OrderBy.class);

        QualifiedName name = getQualifiedName(context.qualifiedName());

        boolean distinct = isDistinct(context.setQuantifier());

        SqlBaseParser.NullTreatmentContext nullTreatment = context.nullTreatment();

        SqlBaseParser.ProcessingModeContext processingMode = context.processingMode();

        List<CallArgument> arguments = visit(context.argument(), CallArgument.class);
        if (context.label != null) {
            // `f(label.*)` form — captured separately by the grammar, never has named args.
            // Rewrite to a synthetic single-argument list before arity-sensitive operator branches.
            DereferenceExpression labelRef = new DereferenceExpression(getLocation(context.label), (Identifier) visit(context.label));
            arguments = ImmutableList.of(new CallArgument(labelRef.getLocation().orElse(null), Optional.empty(), labelRef));
        }
        boolean hasNamedArguments = arguments.stream().anyMatch(argument -> argument.getName().isPresent());

        if (name.toString().equalsIgnoreCase("if")) {
            check(arguments.size() == 2 || arguments.size() == 3, "Invalid number of arguments for 'if' function", context);
            check(window.isEmpty(), "OVER clause not valid for 'if' function", context);
            check(!distinct, "DISTINCT not valid for 'if' function", context);
            check(nullTreatment == null, "Null treatment clause not valid for 'if' function", context);
            check(processingMode == null, "Running or final semantics not valid for 'if' function", context);
            check(filter.isEmpty(), "FILTER not valid for 'if' function", context);
            check(!hasNamedArguments, "Named arguments are not supported for 'if' function", context);

            Expression elseExpression = null;
            if (arguments.size() == 3) {
                elseExpression = arguments.get(2).getValue();
            }

            return new IfExpression(
                    getLocation(context),
                    arguments.get(0).getValue(),
                    arguments.get(1).getValue(),
                    elseExpression);
        }

        if (name.toString().equalsIgnoreCase("nullif")) {
            check(arguments.size() == 2, "Invalid number of arguments for 'nullif' function", context);
            check(window.isEmpty(), "OVER clause not valid for 'nullif' function", context);
            check(!distinct, "DISTINCT not valid for 'nullif' function", context);
            check(nullTreatment == null, "Null treatment clause not valid for 'nullif' function", context);
            check(processingMode == null, "Running or final semantics not valid for 'nullif' function", context);
            check(filter.isEmpty(), "FILTER not valid for 'nullif' function", context);
            check(!hasNamedArguments, "Named arguments are not supported for 'nullif' function", context);

            return new NullIfExpression(
                    getLocation(context),
                    arguments.get(0).getValue(),
                    arguments.get(1).getValue());
        }

        if (name.toString().equalsIgnoreCase("coalesce")) {
            check(arguments.size() >= 2, "The 'coalesce' function must have at least two arguments", context);
            check(window.isEmpty(), "OVER clause not valid for 'coalesce' function", context);
            check(!distinct, "DISTINCT not valid for 'coalesce' function", context);
            check(nullTreatment == null, "Null treatment clause not valid for 'coalesce' function", context);
            check(processingMode == null, "Running or final semantics not valid for 'coalesce' function", context);
            check(filter.isEmpty(), "FILTER not valid for 'coalesce' function", context);
            check(!hasNamedArguments, "Named arguments are not supported for 'coalesce' function", context);

            return new CoalesceExpression(getLocation(context), arguments.stream().map(CallArgument::getValue).collect(toImmutableList()));
        }

        if (name.toString().equalsIgnoreCase("try")) {
            check(arguments.size() == 1, "The 'try' function must have exactly one argument", context);
            check(window.isEmpty(), "OVER clause not valid for 'try' function", context);
            check(!distinct, "DISTINCT not valid for 'try' function", context);
            check(nullTreatment == null, "Null treatment clause not valid for 'try' function", context);
            check(processingMode == null, "Running or final semantics not valid for 'try' function", context);
            check(filter.isEmpty(), "FILTER not valid for 'try' function", context);
            check(!hasNamedArguments, "Named arguments are not supported for 'try' function", context);

            return new TryExpression(getLocation(context), getOnlyElement(arguments).getValue());
        }

        if (name.toString().equalsIgnoreCase("format")) {
            check(arguments.size() >= 2, "The 'format' function must have at least two arguments", context);
            check(window.isEmpty(), "OVER clause not valid for 'format' function", context);
            check(!distinct, "DISTINCT not valid for 'format' function", context);
            check(nullTreatment == null, "Null treatment clause not valid for 'format' function", context);
            check(processingMode == null, "Running or final semantics not valid for 'format' function", context);
            check(filter.isEmpty(), "FILTER not valid for 'format' function", context);
            check(!hasNamedArguments, "Named arguments are not supported for 'format' function", context);

            return new Format(getLocation(context), arguments.stream().map(CallArgument::getValue).collect(toImmutableList()));
        }

        Optional<NullTreatment> nulls = Optional.empty();
        if (nullTreatment != null) {
            if (nullTreatment.IGNORE() != null) {
                nulls = Optional.of(NullTreatment.IGNORE);
            }
            else if (nullTreatment.RESPECT() != null) {
                nulls = Optional.of(NullTreatment.RESPECT);
            }
        }

        Optional<ProcessingMode> mode = Optional.empty();
        if (processingMode != null) {
            if (processingMode.RUNNING() != null) {
                mode = Optional.of(new ProcessingMode(getLocation(processingMode), RUNNING));
            }
            else if (processingMode.FINAL() != null) {
                mode = Optional.of(new ProcessingMode(getLocation(processingMode), FINAL));
            }
        }

        return new FunctionCall(
                getLocation(context),
                name,
                window,
                filter,
                orderBy,
                distinct,
                nulls,
                mode,
                arguments);
    }

    @Override
    public Node visitStaticMethodCall(SqlBaseParser.StaticMethodCallContext context)
    {
        return new StaticMethodCall(
                getLocation(context),
                getQualifiedName(context.qualifiedName()),
                (Identifier) visit(context.methodName()),
                visit(context.argument(), CallArgument.class));
    }

    @Override
    public Node visitMethodCall(SqlBaseParser.MethodCallContext context)
    {
        return new MethodCall(
                getLocation(context),
                (Expression) visit(context.primaryExpression()),
                (Identifier) visit(context.methodName()),
                visit(context.argument(), CallArgument.class));
    }

    @Override
    public Node visitMethodName(SqlBaseParser.MethodNameContext context)
    {
        if (context.identifier() != null) {
            return visit(context.identifier());
        }
        // a keyword used as a method name
        return new Identifier(getLocation(context), context.getText(), false);
    }

    @Override
    public Node visitMeasure(SqlBaseParser.MeasureContext context)
    {
        return new WindowOperation(getLocation(context), (Identifier) visit(context.identifier()), (Window) visit(context.over()));
    }

    @Override
    public Node visitLambda(SqlBaseParser.LambdaContext context)
    {
        List<LambdaArgumentDeclaration> arguments = visit(context.identifier(), Identifier.class).stream()
                .map(argument -> new LambdaArgumentDeclaration(argument.getLocation().orElseThrow(), argument))
                .collect(toList());

        Expression body = (Expression) visit(context.expression());

        return new LambdaExpression(getLocation(context), arguments, body);
    }

    @Override
    public Node visitFilter(SqlBaseParser.FilterContext context)
    {
        return visit(context.booleanExpression());
    }

    @Override
    public Node visitOver(SqlBaseParser.OverContext context)
    {
        if (context.windowName != null) {
            return new WindowReference(getLocation(context), (Identifier) visit(context.windowName));
        }

        return visit(context.windowSpecification());
    }

    @Override
    public Node visitColumnDefinition(SqlBaseParser.ColumnDefinitionContext context)
    {
        Optional<String> comment = Optional.empty();
        if (context.COMMENT() != null) {
            comment = Optional.of(visitString(context.string()).getValue());
        }

        List<Property> properties = ImmutableList.of();
        if (context.properties() != null) {
            properties = visit(context.properties().propertyAssignments().property(), Property.class);
        }

        boolean nullable = context.NOT() == null;

        return new ColumnDefinition(
                getLocation(context),
                getQualifiedName(context.qualifiedName()),
                (DataType) visit(context.type()),
                visitIfPresent(context.literal(), Expression.class),
                nullable,
                properties,
                comment);
    }

    @Override
    public Node visitLikeClause(SqlBaseParser.LikeClauseContext context)
    {
        return new LikeClause(
                getLocation(context),
                getQualifiedName(context.qualifiedName()),
                Optional.ofNullable(context.optionType)
                        .map(AstBuilder::getPropertiesOption));
    }

    @Override
    public Node visitSortItem(SqlBaseParser.SortItemContext context)
    {
        return new SortItem(
                getLocation(context),
                (Expression) visit(context.expression()),
                Optional.ofNullable(context.ordering)
                        .map(AstBuilder::getOrderingType)
                        .orElse(SortItem.Ordering.ASCENDING),
                Optional.ofNullable(context.nullOrdering)
                        .map(AstBuilder::getNullOrderingType)
                        .orElse(SortItem.NullOrdering.UNDEFINED));
    }

    @Override
    public Node visitWindowFrame(SqlBaseParser.WindowFrameContext context)
    {
        Optional<PatternSearchMode> searchMode = Optional.empty();
        if (context.INITIAL() != null) {
            searchMode = Optional.of(new PatternSearchMode(getLocation(context.INITIAL()), INITIAL));
        }
        else if (context.SEEK() != null) {
            searchMode = Optional.of(new PatternSearchMode(getLocation(context.SEEK()), SEEK));
        }

        WindowFrame.Exclusion exclusion = WindowFrame.Exclusion.NO_OTHERS;
        if (context.frameExclusion() != null) {
            exclusion = getFrameExclusion(context.frameExclusion());
        }

        return new WindowFrame(
                getLocation(context),
                getFrameType(context.frameExtent().frameType),
                (FrameBound) visit(context.frameExtent().start),
                visitIfPresent(context.frameExtent().end, FrameBound.class),
                exclusion,
                visit(context.measureDefinition(), MeasureDefinition.class),
                visitIfPresent(context.skipTo(), SkipTo.class),
                searchMode,
                visitIfPresent(context.rowPattern(), RowPattern.class),
                visit(context.subsetDefinition(), SubsetDefinition.class),
                visit(context.variableDefinition(), VariableDefinition.class));
    }

    @Override
    public Node visitUnboundedFrame(SqlBaseParser.UnboundedFrameContext context)
    {
        return new FrameBound(getLocation(context), getUnboundedFrameBoundType(context.boundType));
    }

    @Override
    public Node visitBoundedFrame(SqlBaseParser.BoundedFrameContext context)
    {
        return new FrameBound(getLocation(context), getBoundedFrameBoundType(context.boundType), (Expression) visit(context.expression()));
    }

    @Override
    public Node visitCurrentRowBound(SqlBaseParser.CurrentRowBoundContext context)
    {
        return new FrameBound(getLocation(context), FrameBound.Type.CURRENT_ROW);
    }

    @Override
    public Node visitGroupingOperation(SqlBaseParser.GroupingOperationContext context)
    {
        List<QualifiedName> arguments = context.qualifiedName().stream()
                .map(this::getQualifiedName)
                .collect(toList());

        return new GroupingOperation(getLocation(context), arguments);
    }

    @Override
    public Node visitUnquotedIdentifier(SqlBaseParser.UnquotedIdentifierContext context)
    {
        return new Identifier(getLocation(context), context.getText(), false);
    }

    @Override
    public Node visitQuotedIdentifier(SqlBaseParser.QuotedIdentifierContext context)
    {
        String token = context.getText();
        String identifier = token.substring(1, token.length() - 1)
                .replace("\"\"", "\"");

        return new Identifier(getLocation(context), identifier, true);
    }

    @Override
    public Node visitPatternAlternation(SqlBaseParser.PatternAlternationContext context)
    {
        List<RowPattern> parts = visit(context.rowPattern(), RowPattern.class);
        return new PatternAlternation(getLocation(context), parts);
    }

    @Override
    public Node visitPatternConcatenation(SqlBaseParser.PatternConcatenationContext context)
    {
        List<RowPattern> parts = visit(context.rowPattern(), RowPattern.class);
        return new PatternConcatenation(getLocation(context), parts);
    }

    @Override
    public Node visitQuantifiedPrimary(SqlBaseParser.QuantifiedPrimaryContext context)
    {
        RowPattern primary = (RowPattern) visit(context.patternPrimary());
        if (context.patternQuantifier() != null) {
            return new QuantifiedPattern(getLocation(context), primary, (PatternQuantifier) visit(context.patternQuantifier()));
        }
        return primary;
    }

    @Override
    public Node visitPatternVariable(SqlBaseParser.PatternVariableContext context)
    {
        return new PatternVariable(getLocation(context), (Identifier) visit(context.identifier()));
    }

    @Override
    public Node visitEmptyPattern(SqlBaseParser.EmptyPatternContext context)
    {
        return new EmptyPattern(getLocation(context));
    }

    @Override
    public Node visitPatternPermutation(SqlBaseParser.PatternPermutationContext context)
    {
        return new PatternPermutation(getLocation(context), visit(context.rowPattern(), RowPattern.class));
    }

    @Override
    public Node visitGroupedPattern(SqlBaseParser.GroupedPatternContext context)
    {
        // skip parentheses
        return visit(context.rowPattern());
    }

    @Override
    public Node visitPartitionStartAnchor(SqlBaseParser.PartitionStartAnchorContext context)
    {
        return new AnchorPattern(getLocation(context), PARTITION_START);
    }

    @Override
    public Node visitPartitionEndAnchor(SqlBaseParser.PartitionEndAnchorContext context)
    {
        return new AnchorPattern(getLocation(context), PARTITION_END);
    }

    @Override
    public Node visitExcludedPattern(SqlBaseParser.ExcludedPatternContext context)
    {
        return new ExcludedPattern(getLocation(context), (RowPattern) visit(context.rowPattern()));
    }

    @Override
    public Node visitZeroOrMoreQuantifier(SqlBaseParser.ZeroOrMoreQuantifierContext context)
    {
        boolean greedy = context.reluctant == null;
        return new ZeroOrMoreQuantifier(getLocation(context), greedy);
    }

    @Override
    public Node visitOneOrMoreQuantifier(SqlBaseParser.OneOrMoreQuantifierContext context)
    {
        boolean greedy = context.reluctant == null;
        return new OneOrMoreQuantifier(getLocation(context), greedy);
    }

    @Override
    public Node visitZeroOrOneQuantifier(SqlBaseParser.ZeroOrOneQuantifierContext context)
    {
        boolean greedy = context.reluctant == null;
        return new ZeroOrOneQuantifier(getLocation(context), greedy);
    }

    @Override
    public Node visitRangeQuantifier(SqlBaseParser.RangeQuantifierContext context)
    {
        boolean greedy = context.reluctant == null;

        Optional<LongLiteral> atLeast = Optional.empty();
        Optional<LongLiteral> atMost = Optional.empty();
        if (context.exactly != null) {
            atLeast = Optional.of(new LongLiteral(getLocation(context.exactly), context.exactly.getText()));
            atMost = Optional.of(new LongLiteral(getLocation(context.exactly), context.exactly.getText()));
        }
        if (context.atLeast != null) {
            atLeast = Optional.of(new LongLiteral(getLocation(context.atLeast), context.atLeast.getText()));
        }
        if (context.atMost != null) {
            atMost = Optional.of(new LongLiteral(getLocation(context.atMost), context.atMost.getText()));
        }
        return new RangeQuantifier(getLocation(context), greedy, atLeast, atMost);
    }

    // ************** literals **************

    @Override
    public Node visitNullLiteral(SqlBaseParser.NullLiteralContext context)
    {
        return new NullLiteral(getLocation(context));
    }

    @Override
    public Node visitBasicStringLiteral(SqlBaseParser.BasicStringLiteralContext context)
    {
        return new StringLiteral(getLocation(context), unquote(context.STRING().getText()));
    }

    @Override
    public Node visitUnicodeStringLiteral(SqlBaseParser.UnicodeStringLiteralContext context)
    {
        return new StringLiteral(getLocation(context), decodeUnicodeLiteral(context));
    }

    @Override
    public Node visitBinaryLiteral(SqlBaseParser.BinaryLiteralContext context)
    {
        String raw = context.BINARY_LITERAL().getText();
        return new BinaryLiteral(getLocation(context), unquote(raw.substring(1)));
    }

    @Override
    public Node visitTypeConstructor(SqlBaseParser.TypeConstructorContext context)
    {
        String value = visitString(context.string()).getValue();

        if (context.DOUBLE() != null) {
            // TODO: Temporary hack that should be removed with new planner.
            return new GenericLiteral(getLocation(context), "DOUBLE", value);
        }

        String type = context.identifier().getText();
        if (type.equalsIgnoreCase("decimal")) {
            return new DecimalLiteral(getLocation(context), value);
        }

        return new GenericLiteral(getLocation(context), type, value);
    }

    @Override
    public Node visitIntegerLiteral(SqlBaseParser.IntegerLiteralContext context)
    {
        return new LongLiteral(getLocation(context), context.getText());
    }

    @Override
    public Node visitDecimalLiteral(SqlBaseParser.DecimalLiteralContext context)
    {
        return new DecimalLiteral(getLocation(context), context.getText());
    }

    @Override
    public Node visitDoubleLiteral(SqlBaseParser.DoubleLiteralContext context)
    {
        return new DoubleLiteral(getLocation(context), context.getText());
    }

    @Override
    public Node visitBooleanValue(SqlBaseParser.BooleanValueContext context)
    {
        return new BooleanLiteral(getLocation(context), context.getText());
    }

    @Override
    public Node visitInterval(SqlBaseParser.IntervalContext context)
    {
        IntervalQualifier qualifier = (IntervalQualifier) visit(context.intervalQualifier());
        return new IntervalLiteral(
                getLocation(context),
                visitString(context.string()).getValue(),
                Optional.ofNullable(context.sign)
                        .map(AstBuilder::getIntervalSign)
                        .orElse(IntervalLiteral.Sign.POSITIVE),
                qualifier);
    }

    @Override
    public Node visitParameter(SqlBaseParser.ParameterContext context)
    {
        Parameter parameter = new Parameter(getLocation(context), parameterPosition);
        parameterPosition++;
        return parameter;
    }

    // ***************** arguments *****************

    @Override
    public Node visitPositionalArgument(SqlBaseParser.PositionalArgumentContext context)
    {
        return new CallArgument(getLocation(context), Optional.empty(), (Expression) visit(context.expression()));
    }

    @Override
    public Node visitNamedArgument(SqlBaseParser.NamedArgumentContext context)
    {
        return new CallArgument(getLocation(context), Optional.of((Identifier) visit(context.identifier())), (Expression) visit(context.expression()));
    }

    @Override
    public Node visitQualifiedArgument(SqlBaseParser.QualifiedArgumentContext context)
    {
        return new PathElement(getLocation(context), Optional.of((Identifier) visit(context.identifier(0))), (Identifier) visit(context.identifier(1)));
    }

    @Override
    public Node visitUnqualifiedArgument(SqlBaseParser.UnqualifiedArgumentContext context)
    {
        return new PathElement(getLocation(context), Optional.empty(), (Identifier) visit(context.identifier()));
    }

    @Override
    public Node visitPathSpecification(SqlBaseParser.PathSpecificationContext context)
    {
        return new PathSpecification(getLocation(context), visit(context.pathElement(), PathElement.class));
    }

    @Override
    public Node visitRowType(SqlBaseParser.RowTypeContext context)
    {
        List<RowDataType.Field> fields = context.rowField().stream()
                .map(this::visit)
                .map(RowDataType.Field.class::cast)
                .collect(toImmutableList());

        return new RowDataType(getLocation(context), fields);
    }

    @Override
    public Node visitRowField(SqlBaseParser.RowFieldContext context)
    {
        return new RowDataType.Field(
                getLocation(context),
                visitIfPresent(context.identifier(), Identifier.class),
                (DataType) visit(context.type()));
    }

    @Override
    public Node visitGenericType(SqlBaseParser.GenericTypeContext context)
    {
        List<DataTypeParameter> parameters = context.typeParameter().stream()
                .map(this::visit)
                .map(DataTypeParameter.class::cast)
                .collect(toImmutableList());

        return new GenericDataType(getLocation(context), (Identifier) visit(context.identifier()), parameters);
    }

    @Override
    public Node visitCollatedType(SqlBaseParser.CollatedTypeContext context)
    {
        DataType type = (DataType) visit(context.type());
        if (type instanceof CollatedDataType) {
            // ISO/IEC 9075-2 6.1: a character string type has at most one collate clause
            throw parseError("A type can have only one COLLATE clause", context);
        }
        return new CollatedDataType(getLocation(context), type, (Identifier) visit(context.collation), padAttribute(context.padAttribute()));
    }

    @Override
    public Node visitTypeParameter(SqlBaseParser.TypeParameterContext context)
    {
        if (context.INTEGER_VALUE() != null) {
            return new NumericParameter(getLocation(context), context.getText());
        }

        return new TypeParameter((DataType) visit(context.type()));
    }

    @Override
    public Node visitIntervalType(SqlBaseParser.IntervalTypeContext context)
    {
        return intervalTypeRewriter.apply(new IntervalDataType(
                getLocation(context),
                (IntervalQualifier) visit(context.intervalQualifier())));
    }

    @Override
    public Node visitCompositeYearToMonthInterval(SqlBaseParser.CompositeYearToMonthIntervalContext context)
    {
        return new CompositeIntervalQualifier(
                getLocation(context),
                visitIfPresent(context.precision, DataTypeParameter.class),
                new IntervalField.Year(),
                new IntervalField.Month());
    }

    @Override
    public Node visitSimpleYearMonthInterval(SqlBaseParser.SimpleYearMonthIntervalContext context)
    {
        return new SimpleIntervalQualifier(
                getLocation(context),
                visitIfPresent(context.precision, DataTypeParameter.class),
                switch (context.field.getType()) {
                    case YEAR -> new IntervalField.Year();
                    case MONTH -> new IntervalField.Month();
                    default -> throw parseError("Unexpected year-month interval field: " + context.field.getText(), context);
                });
    }

    @Override
    public Node visitSimpleDayTimeInterval(SqlBaseParser.SimpleDayTimeIntervalContext context)
    {
        return new SimpleIntervalQualifier(
                getLocation(context),
                visitIfPresent(context.precision, DataTypeParameter.class),
                switch (context.field.getType()) {
                    case DAY -> new IntervalField.Day();
                    case HOUR -> new IntervalField.Hour();
                    case MINUTE -> new IntervalField.Minute();
                    default -> throw parseError("Unexpected day-time interval field: " + context.field.getText(), context);
                });
    }

    @Override
    public Node visitSecondsDayTimeInterval(SqlBaseParser.SecondsDayTimeIntervalContext context)
    {
        return new SimpleIntervalQualifier(
                getLocation(context),
                visitIfPresent(context.leadingPrecision, DataTypeParameter.class),
                new IntervalField.Second(visitIfPresent(context.fractionalPrecision, DataTypeParameter.class)));
    }

    @Override
    public Node visitCompositeDayTimeInterval(SqlBaseParser.CompositeDayTimeIntervalContext context)
    {
        IntervalField from = switch (context.start.getType()) {
            case DAY -> new IntervalField.Day();
            case HOUR -> new IntervalField.Hour();
            case MINUTE -> new IntervalField.Minute();
            default -> throw parseError("Unexpected day-time interval start field: " + context.start.getText(), context);
        };

        IntervalField to = switch (context.end.getType()) {
            case HOUR -> new IntervalField.Hour();
            case MINUTE -> new IntervalField.Minute();
            case SECOND -> new IntervalField.Second(visitIfPresent(context.fractionalPrecision, DataTypeParameter.class));
            default -> throw parseError("Unexpected day-time interval end field: " + context.end.getText(), context);
        };

        boolean valid = from instanceof IntervalField.Day ||
                (from instanceof IntervalField.Hour && (to instanceof IntervalField.Minute || to instanceof IntervalField.Second)) ||
                (from instanceof IntervalField.Minute && to instanceof IntervalField.Second);

        if (!valid) {
            throw parseError("Invalid interval qualifier: " + context.start.getText() + " TO " + context.end.getText(), context);
        }

        return new CompositeIntervalQualifier(
                getLocation(context),
                visitIfPresent(context.leadingPrecision, DataTypeParameter.class),
                from,
                to);
    }

    @Override
    public Node visitDateTimeType(SqlBaseParser.DateTimeTypeContext context)
    {
        DateTimeDataType.Type type;

        if (context.base.getType() == TIME) {
            type = DateTimeDataType.Type.TIME;
        }
        else if (context.base.getType() == TIMESTAMP) {
            type = DateTimeDataType.Type.TIMESTAMP;
        }
        else {
            throw parseError("Unexpected datetime type: " + context.getText(), context);
        }

        return new DateTimeDataType(
                getLocation(context),
                type,
                context.WITH() != null,
                visitIfPresent(context.precision, DataTypeParameter.class));
    }

    @Override
    public Node visitDoublePrecisionType(SqlBaseParser.DoublePrecisionTypeContext context)
    {
        return new GenericDataType(
                getLocation(context),
                new Identifier(getLocation(context.DOUBLE()), context.DOUBLE().getText(), false),
                ImmutableList.of());
    }

    @Override
    public Node visitLegacyArrayType(SqlBaseParser.LegacyArrayTypeContext context)
    {
        return new GenericDataType(
                getLocation(context),
                new Identifier(getLocation(context.ARRAY()), context.ARRAY().getText(), false),
                ImmutableList.of(new TypeParameter((DataType) visit(context.type()))));
    }

    @Override
    public Node visitLegacyMapType(SqlBaseParser.LegacyMapTypeContext context)
    {
        return new GenericDataType(
                getLocation(context),
                new Identifier(getLocation(context.MAP()), context.MAP().getText(), false),
                ImmutableList.of(
                        new TypeParameter((DataType) visit(context.keyType)),
                        new TypeParameter((DataType) visit(context.valueType))));
    }

    @Override
    public Node visitArrayType(SqlBaseParser.ArrayTypeContext context)
    {
        if (context.INTEGER_VALUE() != null) {
            throw new UnsupportedOperationException("Explicit array size not supported");
        }

        return new GenericDataType(
                getLocation(context),
                new Identifier(getLocation(context.ARRAY()), context.ARRAY().getText(), false),
                ImmutableList.of(new TypeParameter((DataType) visit(context.type()))));
    }

    @Override
    public Node visitQueryPeriod(SqlBaseParser.QueryPeriodContext context)
    {
        QueryPeriod.RangeType type = getRangeType((Token) context.rangeType().getChild(0).getPayload());
        Expression marker = (Expression) visit(context.valueExpression());
        return new QueryPeriod(getLocation(context), type, marker);
    }

    @Override
    public Node visitJsonTable(SqlBaseParser.JsonTableContext context)
    {
        JsonPathInvocation jsonPathInvocation = (JsonPathInvocation) visit(context.jsonPathInvocation());
        List<JsonTableColumnDefinition> columns = visit(context.jsonTableColumn(), JsonTableColumnDefinition.class);
        Optional<JsonTablePlan> plan = visitIfPresent(context.jsonTableSpecificPlan(), JsonTablePlan.class);
        if (plan.isEmpty()) {
            plan = visitIfPresent(context.jsonTableDefaultPlan(), JsonTablePlan.class);
        }
        Optional<JsonTable.ErrorBehavior> errorBehavior = Optional.empty();
        if (context.EMPTY() != null) {
            errorBehavior = Optional.of(JsonTable.ErrorBehavior.EMPTY);
        }
        else if (context.ERROR(0) != null) {
            errorBehavior = Optional.of(JsonTable.ErrorBehavior.ERROR);
        }

        return new JsonTable(getLocation(context), jsonPathInvocation, columns, plan, errorBehavior);
    }

    @Override
    public Node visitOrdinalityColumn(SqlBaseParser.OrdinalityColumnContext context)
    {
        return new OrdinalityColumn(getLocation(context), (Identifier) visit(context.identifier()));
    }

    @Override
    public Node visitValueColumn(SqlBaseParser.ValueColumnContext context)
    {
        JsonValue.EmptyOrErrorBehavior emptyBehavior;
        Optional<Expression> emptyDefault = Optional.empty();
        SqlBaseParser.JsonValueBehaviorContext emptyBehaviorContext = context.emptyBehavior;
        if (emptyBehaviorContext == null || emptyBehaviorContext.NULL() != null) {
            emptyBehavior = JsonValue.EmptyOrErrorBehavior.NULL;
        }
        else if (emptyBehaviorContext.ERROR() != null) {
            emptyBehavior = JsonValue.EmptyOrErrorBehavior.ERROR;
        }
        else if (emptyBehaviorContext.DEFAULT() != null) {
            emptyBehavior = DEFAULT;
            emptyDefault = visitIfPresent(emptyBehaviorContext.expression(), Expression.class);
        }
        else {
            throw new IllegalArgumentException("Unexpected empty behavior: " + emptyBehaviorContext.getText());
        }

        Optional<JsonValue.EmptyOrErrorBehavior> errorBehavior = Optional.empty();
        Optional<Expression> errorDefault = Optional.empty();
        SqlBaseParser.JsonValueBehaviorContext errorBehaviorContext = context.errorBehavior;
        if (errorBehaviorContext != null) {
            if (errorBehaviorContext.NULL() != null) {
                errorBehavior = Optional.of(JsonValue.EmptyOrErrorBehavior.NULL);
            }
            else if (errorBehaviorContext.ERROR() != null) {
                errorBehavior = Optional.of(JsonValue.EmptyOrErrorBehavior.ERROR);
            }
            else if (errorBehaviorContext.DEFAULT() != null) {
                errorBehavior = Optional.of(DEFAULT);
                errorDefault = visitIfPresent(errorBehaviorContext.expression(), Expression.class);
            }
            else {
                throw new IllegalArgumentException("Unexpected error behavior: " + errorBehaviorContext.getText());
            }
        }

        return new ValueColumn(
                getLocation(context),
                (Identifier) visit(context.identifier()),
                (DataType) visit(context.type()),
                visitIfPresent(context.string(), StringLiteral.class),
                emptyBehavior,
                emptyDefault,
                errorBehavior,
                errorDefault);
    }

    @Override
    public Node visitQueryColumn(SqlBaseParser.QueryColumnContext context)
    {
        SqlBaseParser.JsonQueryWrapperBehaviorContext wrapperBehaviorContext = context.jsonQueryWrapperBehavior();
        JsonQuery.ArrayWrapperBehavior wrapperBehavior;
        if (wrapperBehaviorContext == null || wrapperBehaviorContext.WITHOUT() != null) {
            wrapperBehavior = WITHOUT;
        }
        else if (wrapperBehaviorContext.CONDITIONAL() != null) {
            wrapperBehavior = CONDITIONAL;
        }
        else {
            wrapperBehavior = UNCONDITIONAL;
        }

        Optional<JsonQuery.QuotesBehavior> quotesBehavior = Optional.empty();
        if (context.KEEP() != null) {
            quotesBehavior = Optional.of(KEEP);
        }
        else if (context.OMIT() != null) {
            quotesBehavior = Optional.of(OMIT);
        }

        JsonQuery.EmptyOrErrorBehavior emptyBehavior;
        SqlBaseParser.JsonQueryBehaviorContext emptyBehaviorContext = context.emptyBehavior;
        if (emptyBehaviorContext == null || emptyBehaviorContext.NULL() != null) {
            emptyBehavior = JsonQuery.EmptyOrErrorBehavior.NULL;
        }
        else if (emptyBehaviorContext.ERROR() != null) {
            emptyBehavior = JsonQuery.EmptyOrErrorBehavior.ERROR;
        }
        else if (emptyBehaviorContext.ARRAY() != null) {
            emptyBehavior = EMPTY_ARRAY;
        }
        else if (emptyBehaviorContext.OBJECT() != null) {
            emptyBehavior = EMPTY_OBJECT;
        }
        else {
            throw new IllegalArgumentException("Unexpected empty behavior: " + emptyBehaviorContext.getText());
        }

        Optional<JsonQuery.EmptyOrErrorBehavior> errorBehavior = Optional.empty();
        SqlBaseParser.JsonQueryBehaviorContext errorBehaviorContext = context.errorBehavior;
        if (errorBehaviorContext != null) {
            if (errorBehaviorContext.NULL() != null) {
                errorBehavior = Optional.of(JsonQuery.EmptyOrErrorBehavior.NULL);
            }
            else if (errorBehaviorContext.ERROR() != null) {
                errorBehavior = Optional.of(JsonQuery.EmptyOrErrorBehavior.ERROR);
            }
            else if (errorBehaviorContext.ARRAY() != null) {
                errorBehavior = Optional.of(EMPTY_ARRAY);
            }
            else if (errorBehaviorContext.OBJECT() != null) {
                errorBehavior = Optional.of(EMPTY_OBJECT);
            }
            else {
                throw new IllegalArgumentException("Unexpected error behavior: " + errorBehaviorContext.getText());
            }
        }

        return new QueryColumn(
                getLocation(context),
                (Identifier) visit(context.identifier()),
                (DataType) visit(context.type()),
                getJsonFormat(context.jsonRepresentation()),
                visitIfPresent(context.string(), StringLiteral.class),
                wrapperBehavior,
                quotesBehavior,
                emptyBehavior,
                errorBehavior);
    }

    @Override
    public Node visitNestedColumns(SqlBaseParser.NestedColumnsContext context)
    {
        return new NestedColumns(
                getLocation(context),
                visitString(context.string()),
                visitIfPresent(context.identifier(), Identifier.class),
                visit(context.jsonTableColumn(), JsonTableColumnDefinition.class));
    }

    @Override
    public Node visitJoinPlan(SqlBaseParser.JoinPlanContext context)
    {
        ParentChildPlanType type;
        if (context.OUTER() != null) {
            type = ParentChildPlanType.OUTER;
        }
        else if (context.INNER() != null) {
            type = ParentChildPlanType.INNER;
        }
        else {
            throw new IllegalArgumentException("Unexpected parent-child type: " + context.getText());
        }

        return new PlanParentChild(
                getLocation(context),
                type,
                (PlanLeaf) visit(context.jsonTablePathName()),
                (JsonTableSpecificPlan) visit(context.planPrimary()));
    }

    @Override
    public Node visitUnionPlan(SqlBaseParser.UnionPlanContext context)
    {
        return new PlanSiblings(getLocation(context), SiblingsPlanType.UNION, visit(context.planPrimary(), JsonTableSpecificPlan.class));
    }

    @Override
    public Node visitCrossPlan(SqlBaseParser.CrossPlanContext context)
    {
        return new PlanSiblings(getLocation(context), SiblingsPlanType.CROSS, visit(context.planPrimary(), JsonTableSpecificPlan.class));
    }

    @Override
    public Node visitJsonTablePathName(SqlBaseParser.JsonTablePathNameContext context)
    {
        return new PlanLeaf(getLocation(context), (Identifier) visit(context.identifier()));
    }

    @Override
    public Node visitPlanPrimary(SqlBaseParser.PlanPrimaryContext context)
    {
        if (context.jsonTablePathName() != null) {
            return visit(context.jsonTablePathName());
        }
        return visit(context.jsonTableSpecificPlan());
    }

    @Override
    public Node visitJsonTableDefaultPlan(SqlBaseParser.JsonTableDefaultPlanContext context)
    {
        ParentChildPlanType parentChildPlanType = ParentChildPlanType.OUTER;
        if (context.INNER() != null) {
            parentChildPlanType = ParentChildPlanType.INNER;
        }
        SiblingsPlanType siblingsPlanType = SiblingsPlanType.UNION;
        if (context.CROSS() != null) {
            siblingsPlanType = SiblingsPlanType.CROSS;
        }

        return new JsonTableDefaultPlan(getLocation(context), parentChildPlanType, siblingsPlanType);
    }

    // ***************** functions & stored procedures *****************

    @Override
    public Node visitFunctionSpecification(SqlBaseParser.FunctionSpecificationContext context)
    {
        Optional<ControlStatement> statement = visitIfPresent(context.controlStatement(), ControlStatement.class);
        statement.ifPresent(body -> {
            if (!(body instanceof ReturnStatement || body instanceof CompoundStatement)) {
                throw parseError("Function body must start with RETURN or BEGIN", context.controlStatement());
            }
        });

        return new FunctionSpecification(
                getLocation(context),
                getQualifiedName(context.functionDeclaration().qualifiedName()),
                visit(context.functionDeclaration().parameterDeclaration(), ParameterDeclaration.class),
                (ReturnsClause) visit(context.returnsClause()),
                visit(context.routineCharacteristic(), RoutineCharacteristic.class),
                statement,
                visitIfPresent(context.functionDefinition(), StringLiteral.class));
    }

    @Override
    public Node visitFunctionDefinition(SqlBaseParser.FunctionDefinitionContext context)
    {
        String value = context.getText();
        value = value.substring(2, value.length() - 2);
        if (value.isEmpty() || ((value.charAt(0) != '\r') && (value.charAt(0) != '\n'))) {
            throw parseError("Function definition must start with a newline after opening quotes", context);
        }
        // strip leading \r or \n or \r\n
        if (value.charAt(0) == '\r') {
            value = value.substring(1);
        }
        if (!value.isEmpty() && value.charAt(0) == '\n') {
            value = value.substring(1);
        }
        return new StringLiteral(getLocation(context), value);
    }

    @Override
    public Node visitSessionProperty(SqlBaseParser.SessionPropertyContext context)
    {
        return new SessionProperty(
                getLocation(context),
                getQualifiedName(context.qualifiedName()),
                (Expression) visit(context.expression()));
    }

    @Override
    public Node visitParameterDeclaration(SqlBaseParser.ParameterDeclarationContext context)
    {
        return new ParameterDeclaration(
                getLocation(context),
                getIdentifierIfPresent(context.identifier()),
                (DataType) visit(context.type()));
    }

    @Override
    public Node visitReturnsClause(SqlBaseParser.ReturnsClauseContext context)
    {
        return new ReturnsClause(getLocation(context), (DataType) visit(context.type()));
    }

    @Override
    public Node visitLanguageCharacteristic(SqlBaseParser.LanguageCharacteristicContext context)
    {
        return new LanguageCharacteristic(getLocation(context), (Identifier) visit(context.identifier()));
    }

    @Override
    public Node visitDeterministicCharacteristic(SqlBaseParser.DeterministicCharacteristicContext context)
    {
        return new DeterministicCharacteristic(getLocation(context), context.NOT() == null);
    }

    @Override
    public Node visitReturnsNullOnNullInputCharacteristic(SqlBaseParser.ReturnsNullOnNullInputCharacteristicContext context)
    {
        return NullInputCharacteristic.returnsNullOnNullInput(getLocation(context));
    }

    @Override
    public Node visitCalledOnNullInputCharacteristic(SqlBaseParser.CalledOnNullInputCharacteristicContext context)
    {
        return NullInputCharacteristic.calledOnNullInput(getLocation(context));
    }

    @Override
    public Node visitSecurityCharacteristic(SqlBaseParser.SecurityCharacteristicContext context)
    {
        return new SecurityCharacteristic(getLocation(context), (context.INVOKER() != null)
                ? SecurityCharacteristic.Security.INVOKER
                : SecurityCharacteristic.Security.DEFINER);
    }

    @Override
    public Node visitCommentCharacteristic(SqlBaseParser.CommentCharacteristicContext context)
    {
        return new CommentCharacteristic(getLocation(context), visitString(context.string()).getValue());
    }

    @Override
    public Node visitPropertiesCharacteristic(SqlBaseParser.PropertiesCharacteristicContext context)
    {
        return new PropertiesCharacteristic(
                getLocation(context),
                visit(context.properties().propertyAssignments().property(), Property.class));
    }

    @Override
    public Node visitReturnStatement(SqlBaseParser.ReturnStatementContext context)
    {
        return new ReturnStatement(getLocation(context), (Expression) visit(context.valueExpression()));
    }

    @Override
    public Node visitAssignmentStatement(SqlBaseParser.AssignmentStatementContext context)
    {
        return new AssignmentStatement(
                getLocation(context),
                (Identifier) visit(context.identifier()),
                (Expression) visit(context.expression()));
    }

    @Override
    public Node visitSimpleCaseStatement(SqlBaseParser.SimpleCaseStatementContext context)
    {
        return new CaseStatement(
                getLocation(context),
                visitIfPresent(context.expression(), Expression.class),
                visit(context.caseStatementWhenClause(), CaseStatementWhenClause.class),
                visitIfPresent(context.elseClause(), ElseClause.class));
    }

    @Override
    public Node visitSearchedCaseStatement(SqlBaseParser.SearchedCaseStatementContext context)
    {
        return new CaseStatement(
                getLocation(context),
                Optional.empty(),
                visit(context.caseStatementWhenClause(), CaseStatementWhenClause.class),
                visitIfPresent(context.elseClause(), ElseClause.class));
    }

    @Override
    public Node visitCaseStatementWhenClause(SqlBaseParser.CaseStatementWhenClauseContext context)
    {
        return new CaseStatementWhenClause(
                getLocation(context),
                (Expression) visit(context.expression()),
                visit(context.sqlStatementList().controlStatement(), ControlStatement.class));
    }

    @Override
    public Node visitIfStatement(SqlBaseParser.IfStatementContext context)
    {
        return new IfStatement(
                getLocation(context),
                (Expression) visit(context.expression()),
                visit(context.sqlStatementList().controlStatement(), ControlStatement.class),
                visit(context.elseIfClause(), ElseIfClause.class),
                visitIfPresent(context.elseClause(), ElseClause.class));
    }

    @Override
    public Node visitElseIfClause(SqlBaseParser.ElseIfClauseContext context)
    {
        return new ElseIfClause(
                getLocation(context),
                (Expression) visit(context.expression()),
                visit(context.sqlStatementList().controlStatement(), ControlStatement.class));
    }

    @Override
    public Node visitElseClause(SqlBaseParser.ElseClauseContext context)
    {
        return new ElseClause(
                getLocation(context),
                visit(context.sqlStatementList().controlStatement(), ControlStatement.class));
    }

    @Override
    public Node visitIterateStatement(SqlBaseParser.IterateStatementContext context)
    {
        return new IterateStatement(
                getLocation(context),
                (Identifier) visit(context.identifier()));
    }

    @Override
    public Node visitLeaveStatement(SqlBaseParser.LeaveStatementContext context)
    {
        return new LeaveStatement(
                getLocation(context),
                (Identifier) visit(context.identifier()));
    }

    @Override
    public Node visitVariableDeclaration(SqlBaseParser.VariableDeclarationContext context)
    {
        return new VariableDeclaration(
                getLocation(context),
                visit(context.identifier(), Identifier.class),
                (DataType) visit(context.type()),
                visitIfPresent(context.valueExpression(), Expression.class));
    }

    @Override
    public Node visitCompoundStatement(SqlBaseParser.CompoundStatementContext context)
    {
        return new CompoundStatement(
                getLocation(context),
                visit(context.variableDeclaration(), VariableDeclaration.class),
                visit(Optional.ofNullable(context.sqlStatementList())
                        .map(SqlBaseParser.SqlStatementListContext::controlStatement)
                        .orElse(ImmutableList.of()), ControlStatement.class));
    }

    @Override
    public Node visitLoopStatement(SqlBaseParser.LoopStatementContext context)
    {
        return new LoopStatement(
                getLocation(context),
                getIdentifierIfPresent(context.label),
                visit(context.sqlStatementList().controlStatement(), ControlStatement.class));
    }

    @Override
    public Node visitWhileStatement(SqlBaseParser.WhileStatementContext context)
    {
        return new WhileStatement(
                getLocation(context),
                getIdentifierIfPresent(context.label),
                (Expression) visit(context.expression()),
                visit(context.sqlStatementList().controlStatement(), ControlStatement.class));
    }

    @Override
    public Node visitRepeatStatement(SqlBaseParser.RepeatStatementContext context)
    {
        return new RepeatStatement(
                getLocation(context),
                getIdentifierIfPresent(context.label),
                visit(context.sqlStatementList().controlStatement(), ControlStatement.class),
                (Expression) visit(context.expression()));
    }

    // ***************** helpers *****************

    @Override
    protected Node defaultResult()
    {
        return null;
    }

    @Override
    protected Node aggregateResult(Node aggregate, Node nextResult)
    {
        if (nextResult == null) {
            throw new UnsupportedOperationException("not yet implemented");
        }

        if (aggregate == null) {
            return nextResult;
        }

        throw new UnsupportedOperationException("not yet implemented");
    }

    private enum UnicodeDecodeState
    {
        EMPTY,
        ESCAPED,
        UNICODE_SEQUENCE,
    }

    private static String decodeUnicodeLiteral(SqlBaseParser.UnicodeStringLiteralContext context)
    {
        char escape;
        if (context.UESCAPE() != null) {
            String escapeString = unquote(context.STRING().getText());
            check(!escapeString.isEmpty(), "Empty Unicode escape character", context);
            check(escapeString.length() == 1, "Invalid Unicode escape character: " + escapeString, context);
            escape = escapeString.charAt(0);
            check(isValidUnicodeEscape(escape), "Invalid Unicode escape character: " + escapeString, context);
        }
        else {
            escape = '\\';
        }

        String rawContent = unquote(context.UNICODE_STRING().getText().substring(2));
        StringBuilder unicodeStringBuilder = new StringBuilder();
        StringBuilder escapedCharacterBuilder = new StringBuilder();
        int charactersNeeded = 0;
        UnicodeDecodeState state = UnicodeDecodeState.EMPTY;
        for (int i = 0; i < rawContent.length(); i++) {
            char ch = rawContent.charAt(i);
            switch (state) {
                case EMPTY -> {
                    if (ch == escape) {
                        state = UnicodeDecodeState.ESCAPED;
                    }
                    else {
                        unicodeStringBuilder.append(ch);
                    }
                }
                case ESCAPED -> {
                    if (ch == escape) {
                        unicodeStringBuilder.append(escape);
                        state = UnicodeDecodeState.EMPTY;
                    }
                    else if (ch == '+') {
                        state = UnicodeDecodeState.UNICODE_SEQUENCE;
                        charactersNeeded = 6;
                    }
                    else if (isHexDigit(ch)) {
                        state = UnicodeDecodeState.UNICODE_SEQUENCE;
                        charactersNeeded = 4;
                        escapedCharacterBuilder.append(ch);
                    }
                    else {
                        throw parseError("Invalid hexadecimal digit: " + ch, context);
                    }
                }
                case UNICODE_SEQUENCE -> {
                    check(isHexDigit(ch), "Incomplete escape sequence: " + escapedCharacterBuilder, context);
                    escapedCharacterBuilder.append(ch);
                    if (charactersNeeded == escapedCharacterBuilder.length()) {
                        String currentEscapedCode = escapedCharacterBuilder.toString();
                        escapedCharacterBuilder.setLength(0);
                        int codePoint = Integer.parseInt(currentEscapedCode, 16);
                        check(Character.isValidCodePoint(codePoint), "Invalid escaped character: " + currentEscapedCode, context);
                        if (Character.isSupplementaryCodePoint(codePoint)) {
                            unicodeStringBuilder.appendCodePoint(codePoint);
                        }
                        else {
                            char currentCodePoint = (char) codePoint;
                            if (Character.isSurrogate(currentCodePoint)) {
                                throw parseError("Invalid escaped character: %s. Escaped character is a surrogate. Use '\\+123456' instead.".formatted(currentEscapedCode), context);
                            }
                            unicodeStringBuilder.append(currentCodePoint);
                        }
                        state = UnicodeDecodeState.EMPTY;
                        charactersNeeded = -1;
                    }
                    else {
                        check(charactersNeeded > escapedCharacterBuilder.length(), "Unexpected escape sequence length: " + escapedCharacterBuilder.length(), context);
                    }
                }
                default -> throw new UnsupportedOperationException();
            }
        }

        check(state == UnicodeDecodeState.EMPTY, "Incomplete escape sequence: " + escapedCharacterBuilder, context);
        return unicodeStringBuilder.toString();
    }

    private <T> Optional<T> visitIfPresent(ParserRuleContext context, Class<T> clazz)
    {
        return Optional.ofNullable(context)
                .map(this::visit)
                .map(clazz::cast);
    }

    private <T> List<T> visit(List<? extends ParserRuleContext> contexts, Class<T> clazz)
    {
        return contexts.stream()
                .map(this::visit)
                .map(clazz::cast)
                .collect(toList());
    }

    @SuppressWarnings("TypeMayBeWeakened")
    private StringLiteral visitString(SqlBaseParser.StringContext context)
    {
        return (StringLiteral) visit(context);
    }

    private static String unquote(String value)
    {
        return value.substring(1, value.length() - 1)
                .replace("''", "'");
    }

    private static LikeClause.PropertiesOption getPropertiesOption(Token token)
    {
        return switch (token.getType()) {
            case SqlBaseLexer.INCLUDING -> LikeClause.PropertiesOption.INCLUDING;
            case SqlBaseLexer.EXCLUDING -> LikeClause.PropertiesOption.EXCLUDING;
            default -> throw new IllegalArgumentException("Unsupported LIKE option type: " + token.getText());
        };
    }

    private QualifiedName getQualifiedName(SqlBaseParser.QualifiedNameContext context)
    {
        return QualifiedName.of(visit(context.identifier(), Identifier.class));
    }

    private static boolean isDistinct(SqlBaseParser.SetQuantifierContext setQuantifier)
    {
        return setQuantifier != null && setQuantifier.DISTINCT() != null;
    }

    private static boolean isHexDigit(char c)
    {
        return ((c >= '0') && (c <= '9')) ||
                ((c >= 'A') && (c <= 'F')) ||
                ((c >= 'a') && (c <= 'f'));
    }

    private static boolean isValidUnicodeEscape(char c)
    {
        return c < 0x7F && c > 0x20 && !isHexDigit(c) && c != '"' && c != '+' && c != '\'';
    }

    private Optional<Identifier> getIdentifierIfPresent(ParserRuleContext context)
    {
        return Optional.ofNullable(context).map(c -> (Identifier) visit(c));
    }

    private static ArithmeticBinaryExpression.Operator getArithmeticBinaryOperator(Token operator)
    {
        return switch (operator.getType()) {
            case SqlBaseLexer.PLUS -> ArithmeticBinaryExpression.Operator.ADD;
            case SqlBaseLexer.MINUS -> ArithmeticBinaryExpression.Operator.SUBTRACT;
            case SqlBaseLexer.ASTERISK -> ArithmeticBinaryExpression.Operator.MULTIPLY;
            case SqlBaseLexer.SLASH -> ArithmeticBinaryExpression.Operator.DIVIDE;
            case SqlBaseLexer.PERCENT -> ArithmeticBinaryExpression.Operator.MODULO;
            default -> throw new UnsupportedOperationException("Unsupported operator: " + operator.getText());
        };
    }

    private static ComparisonPredicate.Operator getComparisonOperator(Token symbol)
    {
        return switch (symbol.getType()) {
            case SqlBaseLexer.EQ -> ComparisonPredicate.Operator.EQUAL;
            case SqlBaseLexer.NEQ -> ComparisonPredicate.Operator.NOT_EQUAL;
            case SqlBaseLexer.LT -> ComparisonPredicate.Operator.LESS_THAN;
            case SqlBaseLexer.LTE -> ComparisonPredicate.Operator.LESS_THAN_OR_EQUAL;
            case SqlBaseLexer.GT -> ComparisonPredicate.Operator.GREATER_THAN;
            case SqlBaseLexer.GTE -> ComparisonPredicate.Operator.GREATER_THAN_OR_EQUAL;
            default -> throw new IllegalArgumentException("Unsupported operator: " + symbol.getText());
        };
    }

    private static IntervalLiteral.Sign getIntervalSign(Token token)
    {
        return switch (token.getType()) {
            case SqlBaseLexer.MINUS -> IntervalLiteral.Sign.NEGATIVE;
            case SqlBaseLexer.PLUS -> IntervalLiteral.Sign.POSITIVE;
            default -> throw new IllegalArgumentException("Unsupported sign: " + token.getText());
        };
    }

    private static WindowFrame.Type getFrameType(Token type)
    {
        return switch (type.getType()) {
            case SqlBaseLexer.RANGE -> WindowFrame.Type.RANGE;
            case SqlBaseLexer.ROWS -> WindowFrame.Type.ROWS;
            case SqlBaseLexer.GROUPS -> WindowFrame.Type.GROUPS;
            default -> throw new IllegalArgumentException("Unsupported frame type: " + type.getText());
        };
    }

    private static WindowFrame.Exclusion getFrameExclusion(SqlBaseParser.FrameExclusionContext context)
    {
        if (context.CURRENT() != null) {
            return WindowFrame.Exclusion.CURRENT_ROW;
        }
        if (context.GROUP() != null) {
            return WindowFrame.Exclusion.GROUP;
        }
        if (context.TIES() != null) {
            return WindowFrame.Exclusion.TIES;
        }
        if (context.NO() != null) {
            return WindowFrame.Exclusion.NO_OTHERS;
        }
        throw new IllegalArgumentException("Unsupported frame exclusion: " + context.getText());
    }

    private static FrameBound.Type getBoundedFrameBoundType(Token token)
    {
        return switch (token.getType()) {
            case SqlBaseLexer.PRECEDING -> FrameBound.Type.PRECEDING;
            case SqlBaseLexer.FOLLOWING -> FrameBound.Type.FOLLOWING;
            default -> throw new IllegalArgumentException("Unsupported bound type: " + token.getText());
        };
    }

    private static FrameBound.Type getUnboundedFrameBoundType(Token token)
    {
        return switch (token.getType()) {
            case SqlBaseLexer.PRECEDING -> FrameBound.Type.UNBOUNDED_PRECEDING;
            case SqlBaseLexer.FOLLOWING -> FrameBound.Type.UNBOUNDED_FOLLOWING;
            default -> throw new IllegalArgumentException("Unsupported bound type: " + token.getText());
        };
    }

    private static SampledRelation.Type getSamplingMethod(Token token)
    {
        return switch (token.getType()) {
            case SqlBaseLexer.BERNOULLI -> SampledRelation.Type.BERNOULLI;
            case SqlBaseLexer.SYSTEM -> SampledRelation.Type.SYSTEM;
            default -> throw new IllegalArgumentException("Unsupported sampling method: " + token.getText());
        };
    }

    private static SortItem.NullOrdering getNullOrderingType(Token token)
    {
        return switch (token.getType()) {
            case SqlBaseLexer.FIRST -> SortItem.NullOrdering.FIRST;
            case SqlBaseLexer.LAST -> SortItem.NullOrdering.LAST;
            default -> throw new IllegalArgumentException("Unsupported ordering: " + token.getText());
        };
    }

    private static SortItem.Ordering getOrderingType(Token token)
    {
        return switch (token.getType()) {
            case SqlBaseLexer.ASC -> SortItem.Ordering.ASCENDING;
            case SqlBaseLexer.DESC -> SortItem.Ordering.DESCENDING;
            default -> throw new IllegalArgumentException("Unsupported ordering: " + token.getText());
        };
    }

    private static QuantifiedComparisonPredicate.Quantifier getComparisonQuantifier(Token symbol)
    {
        return switch (symbol.getType()) {
            case SqlBaseLexer.ALL -> QuantifiedComparisonPredicate.Quantifier.ALL;
            case SqlBaseLexer.ANY -> QuantifiedComparisonPredicate.Quantifier.ANY;
            case SqlBaseLexer.SOME -> QuantifiedComparisonPredicate.Quantifier.SOME;
            default -> throw new IllegalArgumentException("Unsupported quantifier: " + symbol.getText());
        };
    }

    private List<PrincipalSpecification> getPrincipalSpecifications(List<SqlBaseParser.PrincipalContext> principals)
    {
        return principals.stream().map(this::getPrincipalSpecification).collect(toList());
    }

    private Optional<GrantorSpecification> getGrantorSpecificationIfPresent(SqlBaseParser.GrantorContext context)
    {
        return Optional.ofNullable(context).map(this::getGrantorSpecification);
    }

    private GrantorSpecification getGrantorSpecification(SqlBaseParser.GrantorContext context)
    {
        if (context instanceof SqlBaseParser.SpecifiedPrincipalContext specifiedPrincipalContext) {
            return new GrantorSpecification(GrantorSpecification.Type.PRINCIPAL, Optional.of(getPrincipalSpecification(specifiedPrincipalContext.principal())));
        }
        if (context instanceof SqlBaseParser.CurrentUserGrantorContext) {
            return new GrantorSpecification(GrantorSpecification.Type.CURRENT_USER, Optional.empty());
        }
        if (context instanceof SqlBaseParser.CurrentRoleGrantorContext) {
            return new GrantorSpecification(GrantorSpecification.Type.CURRENT_ROLE, Optional.empty());
        }
        throw new IllegalArgumentException("Unsupported grantor: " + context);
    }

    private PrincipalSpecification getPrincipalSpecification(SqlBaseParser.PrincipalContext context)
    {
        if (context instanceof SqlBaseParser.UnspecifiedPrincipalContext unspecifiedPrincipalContext) {
            return new PrincipalSpecification(PrincipalSpecification.Type.UNSPECIFIED, (Identifier) visit(unspecifiedPrincipalContext.identifier()));
        }
        if (context instanceof SqlBaseParser.UserPrincipalContext userPrincipalContext) {
            return new PrincipalSpecification(PrincipalSpecification.Type.USER, (Identifier) visit(userPrincipalContext.identifier()));
        }
        if (context instanceof SqlBaseParser.RolePrincipalContext rolePrincipalContext) {
            return new PrincipalSpecification(PrincipalSpecification.Type.ROLE, (Identifier) visit(rolePrincipalContext.identifier()));
        }
        throw new IllegalArgumentException("Unsupported principal: " + context);
    }

    private static void check(boolean condition, String message, ParserRuleContext context)
    {
        if (!condition) {
            throw parseError(message, context);
        }
    }

    private NodeLocation getLocation(TerminalNode terminalNode)
    {
        requireNonNull(terminalNode, "terminalNode is null");
        return getLocation(terminalNode.getSymbol());
    }

    private NodeLocation getLocation(ParserRuleContext parserRuleContext)
    {
        requireNonNull(parserRuleContext, "parserRuleContext is null");
        return getLocation(parserRuleContext.getStart());
    }

    private NodeLocation getLocation(Token token)
    {
        requireNonNull(token, "token is null");
        return baseLocation
                .map(location -> new NodeLocation(
                        token.getLine() + location.line() - 1,
                        token.getCharPositionInLine() + 1 + (token.getLine() == 1 ? location.column() : 0)))
                .orElse(new NodeLocation(token.getLine(), token.getCharPositionInLine() + 1));
    }

    private static ParsingException parseError(String message, ParserRuleContext context)
    {
        return new ParsingException(message, null, context.getStart().getLine(), context.getStart().getCharPositionInLine() + 1);
    }

    private static QueryPeriod.RangeType getRangeType(Token token)
    {
        return switch (token.getType()) {
            case SqlBaseLexer.TIMESTAMP -> QueryPeriod.RangeType.TIMESTAMP;
            case SqlBaseLexer.VERSION -> QueryPeriod.RangeType.VERSION;
            default -> throw new IllegalArgumentException("Unsupported query period range type: " + token.getText());
        };
    }

    private static void validateArgumentAlias(Identifier alias, ParserRuleContext context)
    {
        check(alias.isDelimited() || !alias.getValue().equalsIgnoreCase("COPARTITION"),
                "The word \"COPARTITION\" is ambiguous in this context. " +
                        "To alias an argument, precede the alias with \"AS\". " +
                        "To specify co-partitioning, change the argument order so that the last argument cannot be aliased.",
                context);
    }
}
