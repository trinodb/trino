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
package io.trino.sql.analyzer;

import com.google.common.base.Joiner;
import com.google.common.base.VerifyException;
import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableMultimap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.ListMultimap;
import com.google.common.collect.Multimap;
import com.google.common.collect.Sets;
import com.google.common.collect.Streams;
import com.google.common.math.IntMath;
import io.airlift.slice.Slice;
import io.trino.Session;
import io.trino.SystemSessionProperties;
import io.trino.connector.CatalogHandle;
import io.trino.connector.system.GlobalSystemConnector;
import io.trino.execution.Column;
import io.trino.execution.warnings.WarningCollector;
import io.trino.metadata.AnalyzePropertyManager;
import io.trino.metadata.FunctionResolver;
import io.trino.metadata.MaterializedViewDefinition;
import io.trino.metadata.Metadata;
import io.trino.metadata.OperatorNotFoundException;
import io.trino.metadata.QualifiedObjectName;
import io.trino.metadata.RedirectionAwareTableHandle;
import io.trino.metadata.RedirectionAwareView;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TableExecuteHandle;
import io.trino.metadata.TableFunctionMetadata;
import io.trino.metadata.TableFunctionRegistry;
import io.trino.metadata.TableHandle;
import io.trino.metadata.TableLayout;
import io.trino.metadata.TableMetadata;
import io.trino.metadata.TableProceduresPropertyManager;
import io.trino.metadata.TableProceduresRegistry;
import io.trino.metadata.TablePropertyManager;
import io.trino.metadata.TableSchema;
import io.trino.metadata.TableVersion;
import io.trino.metadata.ViewColumn;
import io.trino.metadata.ViewDefinition;
import io.trino.operator.table.ExcludeColumnsFunction.ExcludeColumnsFunctionHandle;
import io.trino.security.AccessControl;
import io.trino.security.AllowAllAccessControl;
import io.trino.security.InjectedConnectorAccessControl;
import io.trino.security.SecurityContext;
import io.trino.security.ViewAccessControl;
import io.trino.spi.ErrorCode;
import io.trino.spi.TrinoException;
import io.trino.spi.TrinoWarning;
import io.trino.spi.connector.CatalogSchemaName;
import io.trino.spi.connector.CatalogSchemaTableName;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ColumnSchema;
import io.trino.spi.connector.ConnectorMaterializedViewDefinition.WhenStaleBehavior;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.MaterializedViewFreshness;
import io.trino.spi.connector.PointerType;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.TableProcedureMetadata;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.function.FunctionKind;
import io.trino.spi.function.OperatorType;
import io.trino.spi.function.table.Argument;
import io.trino.spi.function.table.ArgumentSpecification;
import io.trino.spi.function.table.ConnectorTableFunction;
import io.trino.spi.function.table.Descriptor;
import io.trino.spi.function.table.DescriptorArgument;
import io.trino.spi.function.table.DescriptorArgumentSpecification;
import io.trino.spi.function.table.ReturnTypeSpecification;
import io.trino.spi.function.table.ReturnTypeSpecification.DescribedTable;
import io.trino.spi.function.table.ScalarArgument;
import io.trino.spi.function.table.ScalarArgumentSpecification;
import io.trino.spi.function.table.TableArgument;
import io.trino.spi.function.table.TableArgumentSpecification;
import io.trino.spi.function.table.TableFunctionAnalysis;
import io.trino.spi.security.AccessDeniedException;
import io.trino.spi.security.GroupProvider;
import io.trino.spi.security.Identity;
import io.trino.spi.security.ViewExpression;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.CharType;
import io.trino.spi.type.Collation;
import io.trino.spi.type.DateType;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeNotFoundException;
import io.trino.spi.type.VarcharType;
import io.trino.sql.ExpressionFormatter;
import io.trino.sql.InterpretedFunctionInvoker;
import io.trino.sql.PlannerContext;
import io.trino.sql.analyzer.Analysis.CorrespondingAnalysis;
import io.trino.sql.analyzer.Analysis.GroupingSetAnalysis;
import io.trino.sql.analyzer.Analysis.JsonTableAnalysis;
import io.trino.sql.analyzer.Analysis.MergeAnalysis;
import io.trino.sql.analyzer.Analysis.NearestAnalysis;
import io.trino.sql.analyzer.Analysis.PivotAnalysis;
import io.trino.sql.analyzer.Analysis.PivotOutputColumn;
import io.trino.sql.analyzer.Analysis.ResolvedWindow;
import io.trino.sql.analyzer.Analysis.SelectExpression;
import io.trino.sql.analyzer.Analysis.SourceColumn;
import io.trino.sql.analyzer.Analysis.TableArgumentAnalysis;
import io.trino.sql.analyzer.Analysis.TableFunctionInvocationAnalysis;
import io.trino.sql.analyzer.Analysis.UnnestAnalysis;
import io.trino.sql.analyzer.CollationSemantics.Collated;
import io.trino.sql.analyzer.CollationSemantics.CollationShape;
import io.trino.sql.analyzer.CollationSemantics.Derivation;
import io.trino.sql.analyzer.ExpressionAnalyzer.ParametersTypeAndAnalysis;
import io.trino.sql.analyzer.ExpressionAnalyzer.TypeAndAnalysis;
import io.trino.sql.analyzer.JsonPathAnalyzer.JsonPathAnalysis;
import io.trino.sql.analyzer.Scope.AsteriskedIdentifierChainBasis;
import io.trino.sql.parser.ParsingException;
import io.trino.sql.parser.SqlParser;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.ScopeAware;
import io.trino.sql.tree.AddColumn;
import io.trino.sql.tree.AliasedRelation;
import io.trino.sql.tree.AllColumns;
import io.trino.sql.tree.AllRows;
import io.trino.sql.tree.Analyze;
import io.trino.sql.tree.AutoGroupBy;
import io.trino.sql.tree.Call;
import io.trino.sql.tree.CallArgument;
import io.trino.sql.tree.ColumnDefinition;
import io.trino.sql.tree.Comment;
import io.trino.sql.tree.Commit;
import io.trino.sql.tree.ComparisonPredicate;
import io.trino.sql.tree.Corresponding;
import io.trino.sql.tree.CreateCatalog;
import io.trino.sql.tree.CreateMaterializedView;
import io.trino.sql.tree.CreateSchema;
import io.trino.sql.tree.CreateTable;
import io.trino.sql.tree.CreateTableAsSelect;
import io.trino.sql.tree.CreateView;
import io.trino.sql.tree.Deallocate;
import io.trino.sql.tree.Delete;
import io.trino.sql.tree.Deny;
import io.trino.sql.tree.DereferenceExpression;
import io.trino.sql.tree.DropCatalog;
import io.trino.sql.tree.DropColumn;
import io.trino.sql.tree.DropDefaultValue;
import io.trino.sql.tree.DropMaterializedView;
import io.trino.sql.tree.DropNotNullConstraint;
import io.trino.sql.tree.DropSchema;
import io.trino.sql.tree.DropTable;
import io.trino.sql.tree.DropView;
import io.trino.sql.tree.EmptyTableTreatment;
import io.trino.sql.tree.Except;
import io.trino.sql.tree.Execute;
import io.trino.sql.tree.ExecuteImmediate;
import io.trino.sql.tree.Explain;
import io.trino.sql.tree.ExplainAnalyze;
import io.trino.sql.tree.Expression;
import io.trino.sql.tree.ExpressionRewriter;
import io.trino.sql.tree.ExpressionTreeRewriter;
import io.trino.sql.tree.FetchFirst;
import io.trino.sql.tree.FieldReference;
import io.trino.sql.tree.FrameBound;
import io.trino.sql.tree.FunctionCall;
import io.trino.sql.tree.FunctionSpecification;
import io.trino.sql.tree.Grant;
import io.trino.sql.tree.GroupBy;
import io.trino.sql.tree.GroupingElement;
import io.trino.sql.tree.GroupingOperation;
import io.trino.sql.tree.GroupingSets;
import io.trino.sql.tree.Identifier;
import io.trino.sql.tree.Insert;
import io.trino.sql.tree.Intersect;
import io.trino.sql.tree.IntervalLiteral;
import io.trino.sql.tree.Join;
import io.trino.sql.tree.JoinCriteria;
import io.trino.sql.tree.JoinOn;
import io.trino.sql.tree.JoinUsing;
import io.trino.sql.tree.JsonPathInvocation;
import io.trino.sql.tree.JsonPathParameter;
import io.trino.sql.tree.JsonTable;
import io.trino.sql.tree.JsonTableColumnDefinition;
import io.trino.sql.tree.JsonTableSpecificPlan;
import io.trino.sql.tree.Lateral;
import io.trino.sql.tree.Limit;
import io.trino.sql.tree.Literal;
import io.trino.sql.tree.LongLiteral;
import io.trino.sql.tree.MaterializedViewExecute;
import io.trino.sql.tree.MeasureDefinition;
import io.trino.sql.tree.Merge;
import io.trino.sql.tree.MergeCase;
import io.trino.sql.tree.MergeDelete;
import io.trino.sql.tree.MergeInsert;
import io.trino.sql.tree.MergeUpdate;
import io.trino.sql.tree.NaturalJoin;
import io.trino.sql.tree.Nearest;
import io.trino.sql.tree.NestedColumns;
import io.trino.sql.tree.Node;
import io.trino.sql.tree.NodeLocation;
import io.trino.sql.tree.NodeRef;
import io.trino.sql.tree.Offset;
import io.trino.sql.tree.OrderBy;
import io.trino.sql.tree.OrdinalityColumn;
import io.trino.sql.tree.Parameter;
import io.trino.sql.tree.PatternRecognitionRelation;
import io.trino.sql.tree.Pivot;
import io.trino.sql.tree.PivotAggregation;
import io.trino.sql.tree.PivotValueGroup;
import io.trino.sql.tree.PlanLeaf;
import io.trino.sql.tree.PlanParentChild;
import io.trino.sql.tree.PlanSiblings;
import io.trino.sql.tree.Predicated;
import io.trino.sql.tree.Prepare;
import io.trino.sql.tree.Property;
import io.trino.sql.tree.QualifiedName;
import io.trino.sql.tree.Query;
import io.trino.sql.tree.QueryColumn;
import io.trino.sql.tree.QueryPeriod;
import io.trino.sql.tree.QuerySpecification;
import io.trino.sql.tree.RefreshMaterializedView;
import io.trino.sql.tree.RefreshView;
import io.trino.sql.tree.Relation;
import io.trino.sql.tree.RenameColumn;
import io.trino.sql.tree.RenameMaterializedView;
import io.trino.sql.tree.RenameSchema;
import io.trino.sql.tree.RenameTable;
import io.trino.sql.tree.RenameView;
import io.trino.sql.tree.ResetSession;
import io.trino.sql.tree.ResetSessionAuthorization;
import io.trino.sql.tree.Revoke;
import io.trino.sql.tree.Rollback;
import io.trino.sql.tree.Row;
import io.trino.sql.tree.RowPattern;
import io.trino.sql.tree.SampledRelation;
import io.trino.sql.tree.SecurityCharacteristic;
import io.trino.sql.tree.Select;
import io.trino.sql.tree.SelectItem;
import io.trino.sql.tree.SetAuthorizationStatement;
import io.trino.sql.tree.SetCollation;
import io.trino.sql.tree.SetColumnType;
import io.trino.sql.tree.SetDefaultValue;
import io.trino.sql.tree.SetOperation;
import io.trino.sql.tree.SetProperties;
import io.trino.sql.tree.SetSession;
import io.trino.sql.tree.SetSessionAuthorization;
import io.trino.sql.tree.SetTimeZone;
import io.trino.sql.tree.SimpleGroupBy;
import io.trino.sql.tree.SingleColumn;
import io.trino.sql.tree.SkipTo;
import io.trino.sql.tree.SortItem;
import io.trino.sql.tree.StartTransaction;
import io.trino.sql.tree.Statement;
import io.trino.sql.tree.StringLiteral;
import io.trino.sql.tree.SubqueryExpression;
import io.trino.sql.tree.SubscriptExpression;
import io.trino.sql.tree.SubsetDefinition;
import io.trino.sql.tree.Table;
import io.trino.sql.tree.TableExecute;
import io.trino.sql.tree.TableFunctionArgument;
import io.trino.sql.tree.TableFunctionDescriptorArgument;
import io.trino.sql.tree.TableFunctionInvocation;
import io.trino.sql.tree.TableFunctionTableArgument;
import io.trino.sql.tree.TableSubquery;
import io.trino.sql.tree.TruncateTable;
import io.trino.sql.tree.Union;
import io.trino.sql.tree.Unnest;
import io.trino.sql.tree.Update;
import io.trino.sql.tree.UpdateAssignment;
import io.trino.sql.tree.Use;
import io.trino.sql.tree.ValueColumn;
import io.trino.sql.tree.Values;
import io.trino.sql.tree.VariableDefinition;
import io.trino.sql.tree.Window;
import io.trino.sql.tree.WindowDefinition;
import io.trino.sql.tree.WindowFrame;
import io.trino.sql.tree.WindowOperation;
import io.trino.sql.tree.WindowReference;
import io.trino.sql.tree.WindowSpecification;
import io.trino.sql.tree.With;
import io.trino.sql.tree.WithQuery;
import io.trino.transaction.TransactionManager;
import io.trino.type.CharVarcharCoercion;
import io.trino.type.TypeCoercion;

import java.math.RoundingMode;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkNotNull;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getLast;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.SystemSessionProperties.getMaxGroupingSets;
import static io.trino.metadata.FunctionResolver.toPath;
import static io.trino.metadata.GlobalFunctionCatalog.isBuiltinFunctionName;
import static io.trino.metadata.MetadataUtil.createQualifiedObjectName;
import static io.trino.metadata.MetadataUtil.getRequiredCatalogHandle;
import static io.trino.metadata.TableVersion.toTableVersion;
import static io.trino.spi.ErrorType.USER_ERROR;
import static io.trino.spi.StandardErrorCode.AMBIGUOUS_NAME;
import static io.trino.spi.StandardErrorCode.AMBIGUOUS_RETURN_TYPE;
import static io.trino.spi.StandardErrorCode.BRANCH_NOT_FOUND;
import static io.trino.spi.StandardErrorCode.COLLATION_MISMATCH;
import static io.trino.spi.StandardErrorCode.COLUMN_NOT_FOUND;
import static io.trino.spi.StandardErrorCode.COLUMN_TYPE_UNKNOWN;
import static io.trino.spi.StandardErrorCode.DUPLICATE_COLUMN_NAME;
import static io.trino.spi.StandardErrorCode.DUPLICATE_COLUMN_OR_PATH_NAME;
import static io.trino.spi.StandardErrorCode.DUPLICATE_NAMED_QUERY;
import static io.trino.spi.StandardErrorCode.DUPLICATE_PROPERTY;
import static io.trino.spi.StandardErrorCode.DUPLICATE_RANGE_VARIABLE;
import static io.trino.spi.StandardErrorCode.DUPLICATE_WINDOW_NAME;
import static io.trino.spi.StandardErrorCode.EXPRESSION_NOT_AGGREGATE;
import static io.trino.spi.StandardErrorCode.EXPRESSION_NOT_CONSTANT;
import static io.trino.spi.StandardErrorCode.EXPRESSION_NOT_IN_DISTINCT;
import static io.trino.spi.StandardErrorCode.FUNCTION_IMPLEMENTATION_ERROR;
import static io.trino.spi.StandardErrorCode.FUNCTION_NOT_FOUND;
import static io.trino.spi.StandardErrorCode.FUNCTION_NOT_WINDOW;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.INVALID_ARGUMENTS;
import static io.trino.spi.StandardErrorCode.INVALID_CATALOG_PROPERTY;
import static io.trino.spi.StandardErrorCode.INVALID_CHECK_CONSTRAINT;
import static io.trino.spi.StandardErrorCode.INVALID_COLUMN_MASK;
import static io.trino.spi.StandardErrorCode.INVALID_COLUMN_REFERENCE;
import static io.trino.spi.StandardErrorCode.INVALID_COPARTITIONING;
import static io.trino.spi.StandardErrorCode.INVALID_DEFAULT_COLUMN_VALUE;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.StandardErrorCode.INVALID_GRACE_PERIOD;
import static io.trino.spi.StandardErrorCode.INVALID_LIMIT_CLAUSE;
import static io.trino.spi.StandardErrorCode.INVALID_ORDER_BY;
import static io.trino.spi.StandardErrorCode.INVALID_PARTITION_BY;
import static io.trino.spi.StandardErrorCode.INVALID_PLAN;
import static io.trino.spi.StandardErrorCode.INVALID_RECURSIVE_REFERENCE;
import static io.trino.spi.StandardErrorCode.INVALID_ROW_FILTER;
import static io.trino.spi.StandardErrorCode.INVALID_TABLE_FUNCTION_INVOCATION;
import static io.trino.spi.StandardErrorCode.INVALID_VIEW;
import static io.trino.spi.StandardErrorCode.INVALID_WINDOW_FRAME;
import static io.trino.spi.StandardErrorCode.INVALID_WINDOW_REFERENCE;
import static io.trino.spi.StandardErrorCode.MISMATCHED_COLUMN_ALIASES;
import static io.trino.spi.StandardErrorCode.MISSING_ARGUMENT;
import static io.trino.spi.StandardErrorCode.MISSING_COLUMN_ALIASES;
import static io.trino.spi.StandardErrorCode.MISSING_COLUMN_NAME;
import static io.trino.spi.StandardErrorCode.MISSING_GROUP_BY;
import static io.trino.spi.StandardErrorCode.MISSING_ORDER_BY;
import static io.trino.spi.StandardErrorCode.MISSING_PATH_NAME;
import static io.trino.spi.StandardErrorCode.MISSING_RETURN_TYPE;
import static io.trino.spi.StandardErrorCode.NESTED_RECURSIVE;
import static io.trino.spi.StandardErrorCode.NESTED_ROW_PATTERN_RECOGNITION;
import static io.trino.spi.StandardErrorCode.NESTED_WINDOW;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.StandardErrorCode.NULL_TREATMENT_NOT_ALLOWED;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.StandardErrorCode.SCHEMA_NOT_FOUND;
import static io.trino.spi.StandardErrorCode.SYNTAX_ERROR;
import static io.trino.spi.StandardErrorCode.TABLE_ALREADY_EXISTS;
import static io.trino.spi.StandardErrorCode.TABLE_HAS_NO_COLUMNS;
import static io.trino.spi.StandardErrorCode.TABLE_NOT_FOUND;
import static io.trino.spi.StandardErrorCode.TOO_MANY_GROUPING_SETS;
import static io.trino.spi.StandardErrorCode.TYPE_MISMATCH;
import static io.trino.spi.StandardErrorCode.UNSUPPORTED_SUBQUERY;
import static io.trino.spi.StandardErrorCode.VIEW_IS_RECURSIVE;
import static io.trino.spi.StandardErrorCode.VIEW_IS_STALE;
import static io.trino.spi.connector.MaterializedViewFreshness.Freshness.FRESH;
import static io.trino.spi.connector.MaterializedViewFreshness.Freshness.FRESH_WITHIN_GRACE_PERIOD;
import static io.trino.spi.connector.StandardWarningCode.REDUNDANT_ORDER_BY;
import static io.trino.spi.function.FunctionKind.AGGREGATE;
import static io.trino.spi.function.FunctionKind.WINDOW;
import static io.trino.spi.function.table.DescriptorArgument.NULL_DESCRIPTOR;
import static io.trino.spi.function.table.ReturnTypeSpecification.GenericTable.GENERIC_TABLE;
import static io.trino.spi.function.table.ReturnTypeSpecification.OnlyPassThrough.ONLY_PASS_THROUGH;
import static io.trino.spi.security.AccessDeniedException.denyExecuteFunction;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.TimestampWithTimeZoneType.createTimestampWithTimeZoneType;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_NANOSECOND;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createUnboundedVarcharType;
import static io.trino.sql.NodeUtils.getSortItemsFromOrderBy;
import static io.trino.sql.analyzer.AggregationAnalyzer.containsAggregation;
import static io.trino.sql.analyzer.AggregationAnalyzer.verifyOrderByAggregations;
import static io.trino.sql.analyzer.AggregationAnalyzer.verifySourceAggregations;
import static io.trino.sql.analyzer.Analyzer.verifyNoAggregateWindowOrGroupingFunctions;
import static io.trino.sql.analyzer.CanonicalizationAware.canonicalizationAwareKey;
import static io.trino.sql.analyzer.ConstantEvaluator.evaluateConstant;
import static io.trino.sql.analyzer.DeterminismEvaluator.containsCurrentTimeFunctions;
import static io.trino.sql.analyzer.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.analyzer.ExpressionAnalyzer.analyzeJsonQueryExpression;
import static io.trino.sql.analyzer.ExpressionAnalyzer.analyzeJsonValueExpression;
import static io.trino.sql.analyzer.ExpressionAnalyzer.createConstantAnalyzer;
import static io.trino.sql.analyzer.ExpressionTreeUtils.asQualifiedName;
import static io.trino.sql.analyzer.ExpressionTreeUtils.extractAggregateFunctions;
import static io.trino.sql.analyzer.ExpressionTreeUtils.extractExpressions;
import static io.trino.sql.analyzer.ExpressionTreeUtils.extractLocation;
import static io.trino.sql.analyzer.ExpressionTreeUtils.extractWindowExpressions;
import static io.trino.sql.analyzer.ExpressionTreeUtils.extractWindowFunctions;
import static io.trino.sql.analyzer.ExpressionTreeUtils.extractWindowMeasures;
import static io.trino.sql.analyzer.Scope.BasisType.TABLE;
import static io.trino.sql.analyzer.ScopeReferenceExtractor.getReferencesToScope;
import static io.trino.sql.analyzer.ScopeReferenceExtractor.hasReferencesToScope;
import static io.trino.sql.analyzer.SemanticExceptions.semanticException;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.analyzer.TypeDescriptorTranslator.toTypeDescriptor;
import static io.trino.sql.tree.BooleanLiteral.TRUE_LITERAL;
import static io.trino.sql.tree.DereferenceExpression.getQualifiedName;
import static io.trino.sql.tree.Join.Type.FULL;
import static io.trino.sql.tree.Join.Type.INNER;
import static io.trino.sql.tree.Join.Type.LEFT;
import static io.trino.sql.tree.Join.Type.RIGHT;
import static io.trino.sql.tree.PatternRecognitionRelation.RowsPerMatch.ONE;
import static io.trino.sql.tree.SaveMode.IGNORE;
import static io.trino.sql.tree.SaveMode.REPLACE;
import static io.trino.sql.util.AstUtils.preOrder;
import static io.trino.type.JsonType.JSON;
import static io.trino.type.UnknownType.UNKNOWN;
import static io.trino.type.collation.Collations.hasNonDefaultCollation;
import static io.trino.util.Failures.toFailure;
import static java.lang.Math.toIntExact;
import static java.lang.String.format;
import static java.util.Collections.nCopies;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;

class StatementAnalyzer
{
    private static final Set<String> WINDOW_VALUE_FUNCTIONS = ImmutableSet.of("lead", "lag", "first_value", "last_value", "nth_value");
    private static final Set<String> DISALLOWED_WINDOW_FRAME_FUNCTIONS = ImmutableSet.of("lead", "lag", "ntile", "rank", "dense_rank", "percent_rank", "cume_dist", "row_number");

    private final StatementAnalyzerFactory statementAnalyzerFactory;
    private final Analysis analysis;
    private final Metadata metadata;
    private final PlannerContext plannerContext;
    private final TypeCoercion typeCoercion;
    private final Session session;
    private final CharVarcharCoercion charVarcharCoercion;
    private final SqlParser sqlParser;
    private final GroupProvider groupProvider;
    private final AccessControl accessControl;
    private final TransactionManager transactionManager;
    private final TableProceduresRegistry tableProceduresRegistry;
    private final TableFunctionRegistry tableFunctionRegistry;
    private final TablePropertyManager tablePropertyManager;
    private final AnalyzePropertyManager analyzePropertyManager;
    private final TableProceduresPropertyManager tableProceduresPropertyManager;
    private final FunctionResolver functionResolver;

    private final WarningCollector warningCollector;
    private final CorrelationSupport correlationSupport;

    StatementAnalyzer(
            StatementAnalyzerFactory statementAnalyzerFactory,
            Analysis analysis,
            PlannerContext plannerContext,
            SqlParser sqlParser,
            GroupProvider groupProvider,
            AccessControl accessControl,
            TransactionManager transactionManager,
            Session session,
            TableProceduresRegistry tableProceduresRegistry,
            TableFunctionRegistry tableFunctionRegistry,
            TablePropertyManager tablePropertyManager,
            AnalyzePropertyManager analyzePropertyManager,
            TableProceduresPropertyManager tableProceduresPropertyManager,
            WarningCollector warningCollector,
            CorrelationSupport correlationSupport)
    {
        this.statementAnalyzerFactory = requireNonNull(statementAnalyzerFactory, "statementAnalyzerFactory is null");
        this.analysis = requireNonNull(analysis, "analysis is null");
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
        this.metadata = plannerContext.getMetadata();
        this.charVarcharCoercion = getCharVarcharCoercion(session);
        this.typeCoercion = new TypeCoercion(plannerContext.getTypeManager()::getType, charVarcharCoercion);
        this.sqlParser = requireNonNull(sqlParser, "sqlParser is null");
        this.groupProvider = requireNonNull(groupProvider, "groupProvider is null");
        this.accessControl = requireNonNull(accessControl, "accessControl is null");
        this.transactionManager = requireNonNull(transactionManager, "transactionManager is null");
        this.session = requireNonNull(session, "session is null");
        this.tableProceduresRegistry = requireNonNull(tableProceduresRegistry, "tableProceduresRegistry is null");
        this.tableFunctionRegistry = requireNonNull(tableFunctionRegistry, "tableFunctionRegistry is null");
        this.tablePropertyManager = requireNonNull(tablePropertyManager, "tablePropertyManager is null");
        this.analyzePropertyManager = requireNonNull(analyzePropertyManager, "analyzePropertyManager is null");
        this.tableProceduresPropertyManager = tableProceduresPropertyManager;
        this.warningCollector = requireNonNull(warningCollector, "warningCollector is null");
        this.correlationSupport = requireNonNull(correlationSupport, "correlationSupport is null");
        this.functionResolver = plannerContext.getFunctionResolver(warningCollector);
    }

    public Scope analyze(Node node)
    {
        return analyze(node, Optional.empty(), true);
    }

    public Scope analyze(Node node, Scope outerQueryScope)
    {
        return analyze(node, Optional.of(outerQueryScope), false);
    }

    private Scope analyze(Node node, Optional<Scope> outerQueryScope, boolean isTopLevel)
    {
        return new Visitor(outerQueryScope, warningCollector, Optional.empty(), isTopLevel)
                .process(node, Optional.empty());
    }

    private Scope analyzeForUpdate(Relation relation, Optional<Scope> outerQueryScope, UpdateKind updateKind)
    {
        return new Visitor(outerQueryScope, warningCollector, Optional.of(updateKind), true)
                .process(relation, Optional.empty());
    }

    private enum UpdateKind
    {
        DELETE,
        UPDATE,
        MERGE,
    }

    /**
     * Visitor context represents local query scope (if exists). The invariant is
     * that the local query scopes hierarchy should always have outer query scope
     * (if provided) as ancestor.
     */
    private final class Visitor
    {
        private Scope dispatch(Node root, Optional<Scope> context)
        {
            return switch (root) {
                case AddColumn node -> visitAddColumn(node, context);
                case AliasedRelation node -> visitAliasedRelation(node, context);
                case Analyze node -> visitAnalyze(node, context);
                case Call node -> createAndAssignScope(node, context);
                case CallArgument node -> visitCallArgument(node, context);
                case Comment node -> createAndAssignScope(node, context);
                case Commit node -> createAndAssignScope(node, context);
                case CreateCatalog node -> visitCreateCatalog(node, context);
                case CreateMaterializedView node -> visitCreateMaterializedView(node, context);
                case CreateSchema node -> visitCreateSchema(node, context);
                case CreateTable node -> visitCreateTable(node, context);
                case CreateTableAsSelect node -> visitCreateTableAsSelect(node, context);
                case CreateView node -> visitCreateView(node, context);
                case Deallocate node -> createAndAssignScope(node, context);
                case Delete node -> visitDelete(node, context);
                case Deny node -> createAndAssignScope(node, context);
                case DropCatalog node -> createAndAssignScope(node, context);
                case DropColumn node -> createAndAssignScope(node, context);
                case DropDefaultValue node -> createAndAssignScope(node, context);
                case DropMaterializedView node -> createAndAssignScope(node, context);
                case DropNotNullConstraint node -> createAndAssignScope(node, context);
                case DropSchema node -> createAndAssignScope(node, context);
                case DropTable node -> createAndAssignScope(node, context);
                case DropView node -> createAndAssignScope(node, context);
                case Execute node -> createAndAssignScope(node, context);
                case ExecuteImmediate node -> createAndAssignScope(node, context);
                case Explain node -> visitExplain(node, context);
                case ExplainAnalyze node -> visitExplainAnalyze(node, context);
                case Grant node -> createAndAssignScope(node, context);
                case Insert node -> visitInsert(node, context);
                case Join node -> visitJoin(node, context);
                case JsonTable node -> visitJsonTable(node, context);
                case Lateral node -> visitLateral(node, context);
                case MaterializedViewExecute node -> visitMaterializedViewExecute(node, context);
                case Merge node -> visitMerge(node, context);
                case Nearest node -> visitNearest(node, context);
                case PatternRecognitionRelation node -> visitPatternRecognitionRelation(node, context);
                case Pivot node -> visitPivot(node, context);
                case Prepare node -> createAndAssignScope(node, context);
                case Property node -> visitProperty(node, context);
                case Query node -> visitQuery(node, context);
                case QuerySpecification node -> visitQuerySpecification(node, context);
                case RefreshMaterializedView node -> visitRefreshMaterializedView(node, context);
                case RefreshView node -> createAndAssignScope(node, context);
                case RenameColumn node -> createAndAssignScope(node, context);
                case RenameMaterializedView node -> createAndAssignScope(node, context);
                case RenameSchema node -> createAndAssignScope(node, context);
                case RenameTable node -> createAndAssignScope(node, context);
                case RenameView node -> createAndAssignScope(node, context);
                case ResetSession node -> createAndAssignScope(node, context);
                case ResetSessionAuthorization node -> createAndAssignScope(node, context);
                case Revoke node -> createAndAssignScope(node, context);
                case Rollback node -> createAndAssignScope(node, context);
                case SampledRelation node -> visitSampledRelation(node, context);
                case SetAuthorizationStatement node -> createAndAssignScope(node, context);
                case SetColumnType node -> createAndAssignScope(node, context);
                case SetDefaultValue node -> createAndAssignScope(node, context);
                case SetOperation node -> visitSetOperation(node, context);
                case SetProperties node -> createAndAssignScope(node, context);
                case SetSession node -> createAndAssignScope(node, context);
                case SetSessionAuthorization node -> createAndAssignScope(node, context);
                case SetTimeZone node -> createAndAssignScope(node, context);
                case SetCollation node -> visitSetCollation(node, context);
                case StartTransaction node -> createAndAssignScope(node, context);
                case SubqueryExpression node -> process(node.getQuery(), context);
                case Table node -> visitTable(node, context);
                case TableExecute node -> visitTableExecute(node, context);
                case TableFunctionInvocation node -> visitTableFunctionInvocation(node, context);
                case TableSubquery node -> visitTableSubquery(node, context);
                case TruncateTable node -> createAndAssignScope(node, context);
                case Unnest node -> visitUnnest(node, context);
                case Update node -> visitUpdate(node, context);
                case Use node -> throw semanticException(NOT_SUPPORTED, node, "USE statement is not supported");
                case Values node -> visitValues(node, context);
                default -> throw new IllegalStateException("Unsupported node type: " + root.getClass().getName());
            };
        }

        private final boolean isTopLevel;
        private final Optional<Scope> outerQueryScope;
        private final WarningCollector warningCollector;
        private final Optional<UpdateKind> updateKind;

        private Visitor(Optional<Scope> outerQueryScope, WarningCollector warningCollector, Optional<UpdateKind> updateKind, boolean isTopLevel)
        {
            this.outerQueryScope = requireNonNull(outerQueryScope, "outerQueryScope is null");
            this.warningCollector = requireNonNull(warningCollector, "warningCollector is null");
            this.updateKind = requireNonNull(updateKind, "updateKind is null");
            this.isTopLevel = isTopLevel;
        }

        public Scope process(Node node, Optional<Scope> scope)
        {
            Scope returnScope = dispatch(node, scope);
            checkState(returnScope.getOuterQueryParent().equals(outerQueryScope), "result scope should have outer query scope equal with parameter outer query scope");
            scope.ifPresent(value -> checkState(hasScopeAsLocalParent(returnScope, value), "return scope should have context scope as one of its ancestors"));
            return returnScope;
        }

        private Scope process(Node node, Scope scope)
        {
            return process(node, Optional.of(scope));
        }

        private Scope visitInsert(Insert insert, Optional<Scope> scope)
        {
            QualifiedObjectName targetTable = createQualifiedObjectName(session, insert, insert.getTarget());

            if (metadata.isMaterializedView(session, targetTable)) {
                throw semanticException(NOT_SUPPORTED, insert, "Inserting into materialized views is not supported");
            }

            if (metadata.isView(session, targetTable)) {
                throw semanticException(NOT_SUPPORTED, insert, "Inserting into views is not supported");
            }

            analysis.setUpdateType("INSERT");

            // analyze the query that creates the data
            Scope queryScope = analyze(insert.getQuery(), Optional.empty(), false);

            Optional<TableVersion> endVersion = Optional.empty();
            if (insert.getTable().getBranch().isPresent()) {
                String branch = insert.getTable().getBranch().get().getValue();
                if (!metadata.branchExists(session, targetTable, branch)) {
                    throw semanticException(BRANCH_NOT_FOUND, insert, "Branch '%s' does not exist", branch);
                }
                endVersion = Optional.of(toTableVersion(branch));
            }
            // verify the insert destination columns match the query
            RedirectionAwareTableHandle redirection = metadata.getRedirectionAwareTableHandle(session, targetTable, Optional.empty(), endVersion);
            Optional<TableHandle> targetTableHandle = redirection.tableHandle();
            if (targetTableHandle.isEmpty()) {
                throw semanticException(TABLE_NOT_FOUND, insert, "Table '%s' does not exist", targetTable);
            }
            if (redirection.redirectedTableName().isPresent()) {
                if (insert.getTable().getBranch().isPresent()) {
                    throw semanticException(NOT_SUPPORTED, insert, "Inserting into a branch of a redirected table is not supported");
                }
                targetTable = redirection.redirectedTableName().get();
            }
            accessControl.checkCanInsertIntoTable(session.toSecurityContext(), targetTable, insert.getTable().getBranch().map(Identifier::getValue));

            TableSchema tableSchema = metadata.getTableSchema(session, targetTableHandle.get());

            List<ColumnSchema> columns = tableSchema.columns().stream()
                    .filter(column -> !column.isHidden())
                    .collect(toImmutableList());
            List<String> checkConstraints = tableSchema.tableSchema().getCheckConstraints();

            if (!accessControl.getColumnMasks(session.toSecurityContext(), targetTable, columns).isEmpty()) {
                throw semanticException(NOT_SUPPORTED, insert, "Insert into table with column masks is not supported");
            }

            Map<String, ColumnHandle> columnHandles = metadata.getColumnHandles(session, targetTableHandle.get());
            List<Field> tableFields = analyzeTableOutputFields(insert.getTable(), targetTable, tableSchema, columnHandles);
            Scope accessControlScope = Scope.builder()
                    .withRelationType(RelationId.anonymous(), new RelationType(tableFields))
                    .build();
            analyzeFiltersAndMasks(insert.getTable(), targetTable, new RelationType(tableFields), accessControlScope);
            analyzeCheckConstraints(insert.getTable(), targetTable, accessControlScope, checkConstraints);
            analyzeDefaultColumnValues(insert.getTable(), targetTableHandle.get(), columnHandles.values(), queryScope);
            analysis.registerTable(insert.getTable(), targetTableHandle, targetTable, insert.getTable().getBranch().map(Identifier::getValue), session.getIdentity().getUser(), accessControlScope, Optional.empty());

            List<String> tableColumns = columns.stream()
                    .map(ColumnSchema::getName)
                    .collect(toImmutableList());

            // analyze target table layout, table columns should contain all partition columns
            Optional<TableLayout> newTableLayout = metadata.getInsertLayout(session, targetTableHandle.get());
            newTableLayout.ifPresent(layout -> {
                if (!ImmutableSet.copyOf(tableColumns).containsAll(layout.getPartitionColumns())) {
                    throw new TrinoException(NOT_SUPPORTED, "INSERT must write all distribution columns: " + layout.getPartitionColumns());
                }
            });

            List<String> insertColumns;
            if (insert.getColumns().isPresent()) {
                insertColumns = insert.getColumns().get().stream()
                        .map(Identifier::getValue)
                        .map(column -> column.toLowerCase(ENGLISH))
                        .collect(toImmutableList());

                Set<String> columnNames = new HashSet<>();
                for (String insertColumn : insertColumns) {
                    if (!tableColumns.contains(insertColumn)) {
                        throw semanticException(COLUMN_NOT_FOUND, insert, "Insert column name does not exist in target table: %s", insertColumn);
                    }
                    if (!columnNames.add(insertColumn)) {
                        throw semanticException(DUPLICATE_COLUMN_NAME, insert, "Insert column name is specified more than once: %s", insertColumn);
                    }
                }
            }
            else {
                insertColumns = tableColumns;
            }

            analysis.setInsert(new Analysis.Insert(
                    insert.getTable(),
                    targetTableHandle.get(),
                    insertColumns.stream().map(columnHandles::get).collect(toImmutableList()),
                    newTableLayout));

            List<Type> tableTypes = insertColumns.stream()
                    .map(insertColumn -> tableSchema.column(insertColumn).getType())
                    .collect(toImmutableList());

            List<Type> queryTypes = queryScope.getRelationType().getVisibleFields().stream()
                    .map(Field::getType)
                    .collect(toImmutableList());

            if (!typesMatchForInsert(tableTypes, queryTypes)) {
                throw semanticException(
                        TYPE_MISMATCH,
                        insert,
                        "Insert query has mismatched column types: Table: [%s], Query: [%s]",
                        Joiner.on(", ").join(tableTypes),
                        Joiner.on(", ").join(queryTypes));
            }

            Stream<Column> columnStream = Streams.zip(
                    insertColumns.stream(),
                    tableTypes.stream()
                            .map(Type::toString),
                    Column::new);

            analysis.setUpdateTarget(
                    targetTableHandle.get().catalogHandle().getVersion(),
                    targetTable,
                    Optional.empty(),
                    Optional.of(Streams.zip(
                                    columnStream,
                                    queryScope.getRelationType().getVisibleFields().stream(),
                                    (column, field) -> new OutputColumn(column, analysis.getSourceColumns(field)))
                            .collect(toImmutableList())));

            return createAndAssignScope(insert, scope, Field.newUnqualified("rows", BIGINT));
        }

        private Scope visitRefreshMaterializedView(RefreshMaterializedView refreshMaterializedView, Optional<Scope> scope)
        {
            QualifiedObjectName name = createQualifiedObjectName(session, refreshMaterializedView, refreshMaterializedView.getName());
            MaterializedViewDefinition view = metadata.getMaterializedView(session, name)
                    .orElseThrow(() -> semanticException(TABLE_NOT_FOUND, refreshMaterializedView, "Materialized view '%s' does not exist", name));

            accessControl.checkCanRefreshMaterializedView(session.toSecurityContext(), name);
            analysis.setUpdateType("REFRESH MATERIALIZED VIEW");

            CatalogHandle catalogHandle = getRequiredCatalogHandle(metadata, session, refreshMaterializedView, name.catalogName());
            QualifiedName storageName = getMaterializedViewStorageTableName(view)
                    .orElseThrow(() -> semanticException(TABLE_NOT_FOUND, refreshMaterializedView, "Storage Table for materialized view '%s' does not exist", name));

            QualifiedObjectName targetTable = createQualifiedObjectName(session, refreshMaterializedView, storageName);
            checkStorageTableNotRedirected(targetTable);

            // analyze the query that creates the data
            Query query = parseView(view.getOriginalSql(), name, refreshMaterializedView);
            // as at creation, without the SQL-session collation
            Scope queryScope = statementAnalyzerFactory.createStatementAnalyzer(analysis, session.withoutCollation(), warningCollector, CorrelationSupport.ALLOWED)
                    .analyze(query);
            // the stored definition fixed the output collations; a query that no longer produces one
            // is as invalid as at creation
            validateViewColumnCollations(refreshMaterializedView, queryScope.getRelationType());
            // the stored columns' collations are how the view's users compare them, so the refresh
            // fails as reading a stale view does rather than storing other collations; a query with
            // another number of columns is compared over the columns it writes by position
            List<Field> refreshedFields = ImmutableList.copyOf(queryScope.getRelationType().getVisibleFields());
            for (int i = 0; i < Math.min(refreshedFields.size(), view.getColumns().size()); i++) {
                ViewColumn column = view.getColumns().get(i);
                Type type = getViewColumnType(column, name, refreshMaterializedView);
                if (viewColumnCollationsDiffer(refreshedFields.get(i), type)) {
                    throw semanticException(VIEW_IS_STALE, refreshMaterializedView, "Materialized view '%s' is stale: column [%s] of type %s has different collations from type %s stored in view definition", name, column.name(), refreshedFields.get(i).getType(), type);
                }
            }

            // verify the insert destination columns match the query
            TableHandle targetTableHandle = metadata.getTableHandle(session, targetTable)
                    .orElseThrow(() -> semanticException(TABLE_NOT_FOUND, refreshMaterializedView, "Table '%s' does not exist", targetTable));

            analysis.setSkipMaterializedViewRefresh(metadata.getMaterializedViewFreshness(session, name, false).getFreshness() == FRESH);

            TableMetadata tableMetadata = metadata.getTableMetadata(session, targetTableHandle);
            List<String> insertColumns = tableMetadata.columns().stream()
                    .filter(column -> !column.isHidden())
                    .map(ColumnMetadata::getName)
                    .collect(toImmutableList());

            Map<String, ColumnHandle> columnHandles = metadata.getColumnHandles(session, targetTableHandle);

            analysis.setRefreshMaterializedView(new Analysis.RefreshMaterializedViewAnalysis(
                    refreshMaterializedView.getTable(),
                    targetTableHandle,
                    query,
                    insertColumns.stream().map(columnHandles::get).collect(toImmutableList())));

            List<Type> tableTypes = insertColumns.stream()
                    .map(insertColumn -> tableMetadata.column(insertColumn).getType())
                    .collect(toImmutableList());

            Stream<Column> columns = Streams.zip(
                    insertColumns.stream(),
                    tableTypes.stream()
                            .map(Type::toString),
                    Column::new);

            analysis.setUpdateTarget(
                    catalogHandle.getVersion(),
                    name,
                    Optional.empty(),
                    Optional.of(Streams.zip(
                                    columns,
                                    queryScope.getRelationType().getVisibleFields().stream(),
                                    (column, field) -> new OutputColumn(column, analysis.getSourceColumns(field)))
                            .collect(toImmutableList())));

            return createAndAssignScope(refreshMaterializedView, scope, Field.newUnqualified("rows", BIGINT));
        }

        private boolean typesMatchForInsert(List<Type> tableTypes, List<Type> queryTypes)
        {
            if (tableTypes.size() != queryTypes.size()) {
                return false;
            }

            for (int i = 0; i < tableTypes.size(); i++) {
                if (!typeCoercion.isStoreAssignable(queryTypes.get(i), tableTypes.get(i))) {
                    return false;
                }
            }

            return true;
        }

        private Scope visitDelete(Delete node, Optional<Scope> scope)
        {
            Table table = node.getTable();
            QualifiedObjectName originalName = createQualifiedObjectName(session, table, table.getName());
            if (metadata.isMaterializedView(session, originalName)) {
                throw semanticException(NOT_SUPPORTED, node, "Deleting from materialized views is not supported");
            }
            if (metadata.isView(session, originalName)) {
                throw semanticException(NOT_SUPPORTED, node, "Deleting from views is not supported");
            }

            Optional<TableVersion> endVersion = Optional.empty();
            if (table.getBranch().isPresent()) {
                String branch = table.getBranch().get().getValue();
                if (!metadata.branchExists(session, originalName, branch)) {
                    throw semanticException(BRANCH_NOT_FOUND, node, "Branch '%s' does not exist", branch);
                }
                endVersion = Optional.of(toTableVersion(branch));
            }
            RedirectionAwareTableHandle redirection = metadata.getRedirectionAwareTableHandle(session, originalName, Optional.empty(), endVersion);
            QualifiedObjectName tableName;
            if (redirection.redirectedTableName().isPresent()) {
                if (table.getBranch().isPresent()) {
                    throw semanticException(NOT_SUPPORTED, node, "Deleting from a branch of a redirected table is not supported");
                }
                tableName = redirection.redirectedTableName().get();
            }
            else {
                tableName = originalName;
            }
            TableHandle handle = redirection.tableHandle()
                    .orElseThrow(() -> semanticException(TABLE_NOT_FOUND, table, "Table '%s' does not exist", tableName));

            accessControl.checkCanDeleteFromTable(session.toSecurityContext(), tableName, table.getBranch().map(Identifier::getValue));

            TableSchema tableSchema = metadata.getTableSchema(session, handle);
            if (!accessControl.getColumnMasks(session.toSecurityContext(), tableName, tableSchema.tableSchema().getColumns()).isEmpty()) {
                throw semanticException(NOT_SUPPORTED, node, "Delete from table with column mask");
            }

            // Analyzer checks for select permissions but DELETE has a separate permission, so disable access checks
            // TODO: we shouldn't need to create a new analyzer. The access control should be carried in the context object
            StatementAnalyzer analyzer = statementAnalyzerFactory
                    .withSpecializedAccessControl(new AllowAllAccessControl())
                    .createStatementAnalyzer(analysis, session, warningCollector, CorrelationSupport.ALLOWED);

            Scope tableScope = analyzer.analyzeForUpdate(table, scope, UpdateKind.DELETE);
            node.getWhere().ifPresent(where -> analyzeWhere(node, tableScope, where));

            analysis.setUpdateType("DELETE");
            analysis.setUpdateTarget(handle.catalogHandle().getVersion(), tableName, Optional.of(table), Optional.empty());
            Scope accessControlScope = Scope.builder()
                    .withRelationType(RelationId.anonymous(), analysis.getScope(table).getRelationType())
                    .build();
            analyzeFiltersAndMasks(table, tableName, analysis.getScope(table).getRelationType(), accessControlScope);
            analyzeCheckConstraints(table, tableName, accessControlScope, tableSchema.tableSchema().getCheckConstraints());
            analysis.registerTable(table, Optional.of(handle), tableName, node.getTable().getBranch().map(Identifier::getValue), session.getIdentity().getUser(), accessControlScope, Optional.empty());

            createMergeAnalysis(table, handle, tableSchema, tableScope, tableScope, ImmutableList.of(), ImmutableMultimap.of());

            return createAndAssignScope(node, scope, Field.newUnqualified("rows", BIGINT));
        }

        private Scope visitAnalyze(Analyze node, Optional<Scope> scope)
        {
            QualifiedObjectName tableName = createQualifiedObjectName(session, node, node.getTableName());
            if (metadata.isView(session, tableName)) {
                throw semanticException(NOT_SUPPORTED, node, "Analyzing views is not supported");
            }

            TableHandle tableHandle = metadata.getTableHandle(session, tableName)
                    .orElseThrow(() -> semanticException(TABLE_NOT_FOUND, node, "Table '%s' does not exist", tableName));

            analysis.setUpdateType("ANALYZE");
            analysis.setUpdateTarget(tableHandle.catalogHandle().getVersion(), tableName, Optional.empty(), Optional.empty());

            validateProperties(node.getProperties(), scope);
            String catalogName = tableName.catalogName();
            CatalogHandle catalogHandle = getRequiredCatalogHandle(metadata, session, node, catalogName);

            Map<String, Object> analyzeProperties = analyzePropertyManager.getProperties(
                    catalogName,
                    catalogHandle,
                    node.getProperties(),
                    session,
                    plannerContext,
                    accessControl,
                    analysis.getParameters(),
                    true);

            analysis.setAnalyzeMetadata(metadata.getStatisticsCollectionMetadata(session, tableHandle, analyzeProperties));

            // user must have read and insert permission in order to analyze stats of a table
            analysis.addTableColumnReferences(
                    accessControl,
                    session.getIdentity(),
                    ImmutableMultimap.<Analysis.TableAndBranch, String>builder()
                            .putAll(new Analysis.TableAndBranch(tableName, Optional.empty()), metadata.getColumnHandles(session, tableHandle).keySet())
                            .build());
            try {
                accessControl.checkCanInsertIntoTable(session.toSecurityContext(), tableName, Optional.empty());
            }
            catch (AccessDeniedException exception) {
                throw new AccessDeniedException(format("Cannot ANALYZE (missing insert privilege) table %s", tableName), exception);
            }

            return createAndAssignScope(node, scope, Field.newUnqualified("rows", BIGINT));
        }

        private Scope visitCreateTableAsSelect(CreateTableAsSelect node, Optional<Scope> scope)
        {
            // turn this into a query that has a new table writer node on top.
            QualifiedObjectName targetTable = createQualifiedObjectName(session, node, node.getName());

            Optional<TableHandle> targetTableHandle = metadata.getTableHandle(session, targetTable);
            if (targetTableHandle.isPresent() && node.getSaveMode() != REPLACE) {
                if (node.getSaveMode() == IGNORE) {
                    analysis.setCreate(new Analysis.Create(
                            Optional.of(targetTable),
                            Optional.empty(),
                            Optional.empty(),
                            node.isWithData(),
                            true,
                            false));
                    analysis.setUpdateType("CREATE TABLE");
                    analysis.setUpdateTarget(targetTableHandle.get().catalogHandle().getVersion(), targetTable, Optional.empty(), Optional.of(ImmutableList.of()));
                    return createAndAssignScope(node, scope, Field.newUnqualified("rows", BIGINT));
                }
                throw semanticException(TABLE_ALREADY_EXISTS, node, "Destination table '%s' already exists", targetTable);
            }

            validateProperties(node.getProperties(), scope);

            String catalogName = targetTable.catalogName();
            CatalogHandle catalogHandle = getRequiredCatalogHandle(metadata, session, node, catalogName);
            Map<String, Object> properties = tablePropertyManager.getProperties(
                    catalogName,
                    catalogHandle,
                    node.getProperties(),
                    session,
                    plannerContext,
                    accessControl,
                    analysis.getParameters(),
                    true);
            Set<String> specifiedPropertyKeys = node.getProperties().stream()
                    // property names are case-insensitive and normalized to lower case
                    .map(property -> property.getName().getValue().toLowerCase(ENGLISH))
                    .collect(toImmutableSet());
            Map<String, Object> explicitlySetProperties = properties.keySet().stream()
                    .peek(key -> verify(key.equals(key.toLowerCase(ENGLISH)), "Property name '%s' not in lower-case", key))
                    .filter(specifiedPropertyKeys::contains)
                    .collect(toImmutableMap(Function.identity(), properties::get));
            accessControl.checkCanCreateTable(session.toSecurityContext(), targetTable, explicitlySetProperties);

            // analyze the query that creates the table
            Scope queryScope = analyze(node.getQuery(), Optional.empty(), false);

            ImmutableList.Builder<ColumnMetadata> columnsBuilder = ImmutableList.builder();

            // analyze target table columns and column aliases
            ImmutableList.Builder<OutputColumn> outputColumns = ImmutableList.builder();
            if (node.getColumnAliases().isPresent()) {
                validateColumnAliases(node.getColumnAliases().get(), queryScope.getRelationType().getVisibleFieldCount());

                int aliasPosition = 0;
                for (Field field : queryScope.getRelationType().getVisibleFields()) {
                    if (field.getType().equals(UNKNOWN)) {
                        throw semanticException(COLUMN_TYPE_UNKNOWN, node, "Column type is unknown at position %s", queryScope.getRelationType().indexOf(field) + 1);
                    }
                    String columnName = node.getColumnAliases().get().get(aliasPosition).getValue();
                    columnsBuilder.add(new ColumnMetadata(columnName, metadata.getSupportedType(session, catalogHandle, properties, field.getType()).orElse(field.getType())));
                    outputColumns.add(new OutputColumn(new Column(columnName, field.getType().toString()), analysis.getSourceColumns(field)));
                    aliasPosition++;
                }
            }
            else {
                validateColumns(node, queryScope.getRelationType());
                columnsBuilder.addAll(queryScope.getRelationType().getVisibleFields().stream()
                        .map(field -> new ColumnMetadata(field.getName().orElseThrow(), metadata.getSupportedType(session, catalogHandle, properties, field.getType()).orElse(field.getType())))
                        .collect(toImmutableList()));
                queryScope.getRelationType().getVisibleFields().stream()
                        .map(this::createOutputColumn)
                        .forEach(outputColumns::add);
            }

            // create target table metadata
            List<ColumnMetadata> columns = columnsBuilder.build();
            ConnectorTableMetadata tableMetadata = new ConnectorTableMetadata(targetTable.asSchemaTableName(), columns, properties, node.getComment());

            // analyze target table layout
            Optional<TableLayout> newTableLayout = metadata.getNewTableLayout(session, catalogName, tableMetadata);

            Set<String> columnNames = columns.stream()
                    .map(ColumnMetadata::getName)
                    .collect(toImmutableSet());

            if (newTableLayout.isPresent()) {
                TableLayout layout = newTableLayout.get();
                if (!columnNames.containsAll(layout.getPartitionColumns())) {
                    if (layout.getLayout().getPartitioning().isPresent()) {
                        throw new TrinoException(NOT_SUPPORTED, "INSERT must write all distribution columns: " + layout.getPartitionColumns());
                    }
                    // created table does not contain all columns required by preferred layout
                    newTableLayout = Optional.empty();
                }
            }

            analysis.setCreate(new Analysis.Create(
                    Optional.of(targetTable),
                    Optional.of(tableMetadata),
                    newTableLayout,
                    node.isWithData(),
                    false,
                    node.getSaveMode() == REPLACE));

            analysis.setUpdateType("CREATE TABLE");
            analysis.setUpdateTarget(
                    catalogHandle.getVersion(),
                    targetTable,
                    Optional.empty(),
                    Optional.of(outputColumns.build()));

            return createAndAssignScope(node, scope, Field.newUnqualified("rows", BIGINT));
        }

        private Scope visitCreateView(CreateView node, Optional<Scope> scope)
        {
            QualifiedObjectName viewName = createQualifiedObjectName(session, node, node.getName());

            node.getQuery().getFunctions().stream().findFirst().ifPresent(function -> {
                throw semanticException(NOT_SUPPORTED, function, "Views cannot contain inline functions");
            });

            // analyze the query that creates the view; a view's definition does not depend on the
            // SQL-session collation, as reading it does not
            StatementAnalyzer analyzer = statementAnalyzerFactory.createStatementAnalyzer(analysis, session.withoutCollation(), warningCollector, CorrelationSupport.ALLOWED);

            Scope queryScope = analyzer.analyze(node.getQuery());

            accessControl.checkCanCreateView(session.toSecurityContext(), viewName);

            validateColumns(node, queryScope.getRelationType());
            validateViewColumnCollations(node, queryScope.getRelationType());

            CatalogHandle catalogHandle = getRequiredCatalogHandle(metadata, session, node, viewName.catalogName());
            analysis.setUpdateType("CREATE VIEW");
            analysis.setUpdateTarget(
                    catalogHandle.getVersion(),
                    viewName,
                    Optional.empty(),
                    Optional.of(queryScope.getRelationType().getVisibleFields().stream()
                            .map(this::createOutputColumn)
                            .collect(toImmutableList())));

            return createAndAssignScope(node, scope);
        }

        private Scope visitAddColumn(AddColumn node, Optional<Scope> scope)
        {
            ColumnDefinition element = node.getColumn();
            if (element.getName().getParts().size() > 1) {
                if (!element.isNullable()) {
                    throw semanticException(NOT_SUPPORTED, node, "Adding fields with NOT NULL constraint is unsupported");
                }
                if (!element.getProperties().isEmpty()) {
                    throw semanticException(NOT_SUPPORTED, node, "Adding fields with column properties is unsupported");
                }
                if (element.getComment().isPresent()) {
                    throw semanticException(NOT_SUPPORTED, node, "Adding fields with COMMENT is unsupported");
                }
            }
            return createAndAssignScope(node, scope);
        }

        private Scope visitCreateCatalog(CreateCatalog node, Optional<Scope> scope)
        {
            for (Property property : node.getProperties()) {
                if (property.isSetToDefault()) {
                    throw semanticException(INVALID_CATALOG_PROPERTY, property, "Catalog properties do not support DEFAULT value");
                }
            }
            validateProperties(node.getProperties(), scope);
            return createAndAssignScope(node, scope);
        }

        private Scope visitCreateSchema(CreateSchema node, Optional<Scope> scope)
        {
            validateProperties(node.getProperties(), scope);
            return createAndAssignScope(node, scope);
        }

        private Scope visitCreateTable(CreateTable node, Optional<Scope> scope)
        {
            validateProperties(node.getProperties(), scope);
            return createAndAssignScope(node, scope);
        }

        private Scope visitProperty(Property node, Optional<Scope> scope)
        {
            if (node.isSetToDefault()) {
                return createAndAssignScope(node, scope);
            }
            // Property value expressions must be constant
            createConstantAnalyzer(plannerContext, accessControl, session, analysis.getParameters(), WarningCollector.NOOP, analysis.isDescribe())
                    .analyze(node.getNonDefaultValue(), createScope(scope));
            return createAndAssignScope(node, scope);
        }

        private Scope visitCallArgument(CallArgument node, Optional<Scope> scope)
        {
            // CallArgument value expressions must be constant
            createConstantAnalyzer(plannerContext, accessControl, session, analysis.getParameters(), WarningCollector.NOOP, analysis.isDescribe())
                    .analyze(node.getValue(), createScope(scope));
            return createAndAssignScope(node, scope);
        }

        private Scope visitTableExecute(TableExecute node, Optional<Scope> scope)
        {
            Table table = node.getTable();
            QualifiedObjectName originalName = createQualifiedObjectName(session, table, table.getName());
            String procedureName = node.getProcedureName().getCanonicalValue();

            if (metadata.isMaterializedView(session, originalName)) {
                throw semanticException(NOT_SUPPORTED, node, "ALTER TABLE EXECUTE is not supported for materialized views");
            }

            if (metadata.isView(session, originalName)) {
                throw semanticException(NOT_SUPPORTED, node, "ALTER TABLE EXECUTE is not supported for views");
            }

            RedirectionAwareTableHandle redirection = metadata.getRedirectionAwareTableHandle(session, originalName);
            QualifiedObjectName tableName = redirection.redirectedTableName().orElse(originalName);
            TableHandle tableHandle = redirection.tableHandle()
                    .orElseThrow(() -> semanticException(TABLE_NOT_FOUND, table, "Table '%s' does not exist", tableName));

            accessControl.checkCanExecuteTableProcedure(
                    session.toSecurityContext(),
                    tableName,
                    procedureName);

            return analyzeTableExecute(
                    node,
                    new ExecuteTarget.TableExecuteTarget(table, tableName.catalogName(), tableName, tableHandle),
                    procedureName,
                    node.getArguments(),
                    node.getWhere(),
                    scope);
        }

        private Scope visitMaterializedViewExecute(MaterializedViewExecute node, Optional<Scope> scope)
        {
            Table table = node.getTable();
            QualifiedObjectName materializedViewName = createQualifiedObjectName(session, table, node.getName());
            MaterializedViewDefinition materializedViewDefinition = metadata.getMaterializedView(session, materializedViewName)
                    .orElseThrow(() -> semanticException(TABLE_NOT_FOUND, table, "Materialized view '%s' does not exist", materializedViewName));
            String procedureName = node.getProcedureName().getCanonicalValue();

            accessControl.checkCanExecuteTableProcedure(session.toSecurityContext(), materializedViewName, procedureName);

            QualifiedName storageName = getMaterializedViewStorageTableName(materializedViewDefinition)
                    .orElseThrow(() -> semanticException(TABLE_NOT_FOUND, table, "Storage table for materialized view '%s' does not exist", materializedViewName));
            QualifiedObjectName storageTableName = createQualifiedObjectName(session, table, storageName);
            checkStorageTableNotRedirected(storageTableName);
            TableHandle storageTableHandle = metadata.getTableHandle(session, storageTableName)
                    .orElseThrow(() -> semanticException(TABLE_NOT_FOUND, table, "Table '%s' does not exist", storageTableName));

            return analyzeTableExecute(
                    node,
                    new ExecuteTarget.MaterializedViewExecuteTarget(table, storageTableName.catalogName(), materializedViewName, storageTableHandle),
                    procedureName,
                    node.getArguments(),
                    node.getWhere(),
                    scope);
        }

        private Scope analyzeTableExecute(
                Node node,
                ExecuteTarget target,
                String procedureName,
                List<CallArgument> arguments,
                Optional<Expression> where,
                Optional<Scope> scope)
        {
            if (!accessControl.getRowFilters(session.toSecurityContext(), target.authorizationTarget()).isEmpty()) {
                throw semanticException(NOT_SUPPORTED, node, "%s is not supported for %s with row filter", target.updateType(), target.targetNoun());
            }

            TableMetadata tableMetadata = metadata.getTableMetadata(session, target.tableHandle());
            if (!accessControl.getColumnMasks(session.toSecurityContext(), target.authorizationTarget(), tableMetadata.columns().stream().map(ColumnMetadata::getColumnSchema).collect(toImmutableList())).isEmpty()) {
                throw semanticException(NOT_SUPPORTED, node, "%s is not supported for %s with column masks", target.updateType(), target.targetNoun());
            }

            Scope tableScope = switch (target) {
                case ExecuteTarget.MaterializedViewExecuteTarget materializedViewExecuteTarget -> {
                    analysis.addEmptyColumnReferencesForTable(accessControl, session.getIdentity(), materializedViewExecuteTarget.authorizationTarget(), getBranchName(materializedViewExecuteTarget.tableNode()));
                    yield createScopeForMaterializedViewStorageTableExecute(materializedViewExecuteTarget.tableNode(), materializedViewExecuteTarget.authorizationTarget(), scope, materializedViewExecuteTarget.storageTableHandle());
                }
                case ExecuteTarget.TableExecuteTarget tableExecuteTarget -> analyze(tableExecuteTarget.tableNode());
            };

            CatalogHandle catalogHandle = getRequiredCatalogHandle(metadata, session, node, target.catalogName());
            TableProcedureMetadata procedureMetadata = tableProceduresRegistry.resolve(catalogHandle, procedureName);

            // analyze WHERE
            if (!procedureMetadata.getExecutionMode().supportsFilter() && where.isPresent()) {
                throw semanticException(NOT_SUPPORTED, node, "WHERE not supported for procedure %s", procedureName);
            }
            where.ifPresent(whereExpression -> analyzeWhere(node, tableScope, whereExpression));

            // analyze arguments

            List<Property> properties = processTableExecuteArguments(node, arguments, procedureMetadata, scope);
            Map<String, Object> tableProperties = tableProceduresPropertyManager.getProperties(
                    target.catalogName(),
                    catalogHandle,
                    procedureName,
                    properties,
                    session,
                    plannerContext,
                    accessControl,
                    analysis.getParameters());

            TableExecuteHandle executeHandle = switch (target) {
                case ExecuteTarget.MaterializedViewExecuteTarget materializedViewExecuteTarget -> metadata.getTableHandleForMaterializedViewExecute(
                                session,
                                target.tableHandle(),
                                procedureName,
                                tableProperties)
                        .orElseThrow(() -> semanticException(NOT_SUPPORTED, node, "Procedure '%s' cannot be executed on materialized view '%s'", procedureName, materializedViewExecuteTarget.materializedViewName()));
                case ExecuteTarget.TableExecuteTarget tableExecuteTarget -> metadata.getTableHandleForExecute(
                                session,
                                target.tableHandle(),
                                procedureName,
                                tableProperties)
                        .orElseThrow(() -> semanticException(NOT_SUPPORTED, node, "Procedure '%s' cannot be executed on table '%s'", procedureName, tableExecuteTarget.tableName()));
            };

            analysis.setTableExecuteReadsData(procedureMetadata.getExecutionMode().isReadsData());
            analysis.setTableExecuteHandle(executeHandle);
            analysis.setTableExecuteTable(target.tableNode());

            analysis.setUpdateType(target.updateType());
            analysis.setUpdateTarget(executeHandle.catalogHandle().getVersion(), target.authorizationTarget(), Optional.of(target.tableNode()), Optional.empty());

            return createAndAssignScope(node, scope, Field.newUnqualified("metric_name", VARCHAR), Field.newUnqualified("metric_value", BIGINT));
        }

        private List<Property> processTableExecuteArguments(Node node, List<CallArgument> arguments, TableProcedureMetadata procedureMetadata, Optional<Scope> scope)
        {
            Predicate<CallArgument> hasName = argument -> argument.getName().isPresent();
            boolean anyNamed = arguments.stream().anyMatch(hasName);
            boolean allNamed = arguments.stream().allMatch(hasName);
            if (anyNamed && !allNamed) {
                throw semanticException(INVALID_ARGUMENTS, node, "Named and positional arguments cannot be mixed");
            }

            if (!anyNamed && arguments.size() > procedureMetadata.getProperties().size()) {
                throw semanticException(INVALID_ARGUMENTS, node, "Too many positional arguments");
            }

            for (CallArgument argument : arguments) {
                process(argument, scope);
            }

            List<Property> properties = new ArrayList<>();

            if (anyNamed) {
                // all properties named
                Set<String> names = new HashSet<>();
                for (CallArgument argument : arguments) {
                    Identifier name = argument.getName().orElseThrow();
                    if (!names.add(name.getCanonicalValue())) {
                        throw semanticException(DUPLICATE_PROPERTY, argument, "Duplicate named argument: %s", name);
                    }
                    properties.add(new Property(argument.getLocation().orElseThrow(), name, argument.getValue()));
                }
            }
            else {
                // all properties unnamed
                int pos = 0;
                for (CallArgument argument : arguments) {
                    Identifier name = new Identifier(procedureMetadata.getProperties().get(pos).getName());
                    properties.add(new Property(argument.getLocation().orElseThrow(), name, argument.getValue()));
                    pos++;
                }
            }
            return properties;
        }

        private Scope visitCreateMaterializedView(CreateMaterializedView node, Optional<Scope> scope)
        {
            QualifiedObjectName viewName = createQualifiedObjectName(session, node, node.getName());

            if (node.isReplace() && node.isNotExists()) {
                throw semanticException(NOT_SUPPORTED, node, "'CREATE OR REPLACE' and 'IF NOT EXISTS' clauses can not be used together");
            }
            node.getGracePeriod().ifPresent(gracePeriod -> {
                if (gracePeriod.getSign() == IntervalLiteral.Sign.NEGATIVE) {
                    throw semanticException(INVALID_GRACE_PERIOD, gracePeriod, "Grace period cannot be negative");
                }
                analyzeExpression(gracePeriod, Scope.create());
            });

            // analyze the query that creates the view; a view's definition does not depend on the
            // SQL-session collation, as reading it does not
            StatementAnalyzer analyzer = statementAnalyzerFactory.createStatementAnalyzer(analysis, session.withoutCollation(), warningCollector, CorrelationSupport.ALLOWED);

            Scope queryScope = analyzer.analyze(node.getQuery());

            validateColumns(node, queryScope.getRelationType());
            validateViewColumnCollations(node, queryScope.getRelationType());

            CatalogHandle catalogHandle = getRequiredCatalogHandle(metadata, session, node, viewName.catalogName());
            analysis.setUpdateType("CREATE MATERIALIZED VIEW");
            analysis.setUpdateTarget(
                    catalogHandle.getVersion(),
                    viewName,
                    Optional.empty(),
                    Optional.of(
                            queryScope.getRelationType().getVisibleFields().stream()
                                    .map(this::createOutputColumn)
                                    .collect(toImmutableList())));

            return createAndAssignScope(node, scope);
        }

        private void validateProperties(List<Property> properties, Optional<Scope> scope)
        {
            Set<String> propertyNames = new HashSet<>();
            for (Property property : properties) {
                if (!propertyNames.add(property.getName().getValue())) {
                    throw semanticException(DUPLICATE_PROPERTY, property, "Duplicate property: %s", property.getName().getValue());
                }
            }
            for (Property property : properties) {
                process(property, scope);
            }
        }

        private void validateViewColumnCollations(Node node, RelationType descriptor)
        {
            CollationShapes.checkViewColumnCollations(node, descriptor);
        }

        private void validateColumns(Statement node, RelationType descriptor)
        {
            // verify that all column names are specified and unique
            // TODO: collect errors and return them all at once
            Set<String> names = new HashSet<>();
            for (Field field : descriptor.getVisibleFields()) {
                String fieldName = field.getName()
                        .orElseThrow(() -> semanticException(MISSING_COLUMN_NAME, node, "Column name not specified at position %s", descriptor.indexOf(field) + 1));
                if (!names.add(fieldName)) {
                    throw semanticException(DUPLICATE_COLUMN_NAME, node, "Column name '%s' specified more than once", fieldName);
                }
                if (field.getType().equals(UNKNOWN)) {
                    throw semanticException(COLUMN_TYPE_UNKNOWN, node, "Column type is unknown: %s", fieldName);
                }
            }
        }

        private void validateColumnAliases(List<Identifier> columnAliases, int sourceColumnSize)
        {
            validateColumnAliasesCount(columnAliases, sourceColumnSize);
            Set<String> names = new HashSet<>();
            for (Identifier identifier : columnAliases) {
                if (names.contains(identifier.getValue().toLowerCase(ENGLISH))) {
                    throw semanticException(DUPLICATE_COLUMN_NAME, identifier, "Column name '%s' specified more than once", identifier.getValue());
                }
                names.add(identifier.getValue().toLowerCase(ENGLISH));
            }
        }

        private void validateColumnAliasesCount(List<Identifier> columnAliases, int sourceColumnSize)
        {
            if (columnAliases.size() != sourceColumnSize) {
                throw semanticException(
                        MISMATCHED_COLUMN_ALIASES,
                        columnAliases.get(0),
                        "Column alias list has %s entries but relation has %s columns",
                        columnAliases.size(),
                        sourceColumnSize);
            }
        }

        private Scope visitExplain(Explain node, Optional<Scope> scope)
        {
            process(node.getStatement(), scope);
            return createAndAssignScope(node, scope, Field.newUnqualified("Query Plan", VARCHAR));
        }

        private Scope visitExplainAnalyze(ExplainAnalyze node, Optional<Scope> scope)
        {
            process(node.getStatement(), scope);
            return createAndAssignScope(node, scope, Field.newUnqualified("Query Plan", VARCHAR));
        }

        private Scope visitQuery(Query node, Optional<Scope> scope)
        {
            for (FunctionSpecification function : node.getFunctions()) {
                if (function.getName().getPrefix().isPresent()) {
                    throw semanticException(SYNTAX_ERROR, function, "Inline function names cannot be qualified: %s", function.getName());
                }
                function.getRoutineCharacteristics().stream()
                        .filter(SecurityCharacteristic.class::isInstance)
                        .findFirst()
                        .ifPresent(security -> {
                            throw semanticException(NOT_SUPPORTED, security, "Security mode not supported for inline functions");
                        });
                plannerContext.getLanguageFunctionManager().addInlineFunction(session, function, accessControl);
            }

            Scope withScope = analyzeWith(node, scope);
            Scope queryBodyScope = process(node.getQueryBody(), withScope);

            List<Expression> orderByExpressions = ImmutableList.of();
            if (node.getOrderBy().isPresent()) {
                orderByExpressions = analyzeOrderBy(node, getSortItemsFromOrderBy(node.getOrderBy()), queryBodyScope);

                if ((queryBodyScope.getOuterQueryParent().isPresent() || !isTopLevel) && node.getLimit().isEmpty() && node.getOffset().isEmpty()) {
                    // not the root scope and ORDER BY is ineffective
                    analysis.markRedundantOrderBy(node.getOrderBy().get());
                    warningCollector.add(new TrinoWarning(REDUNDANT_ORDER_BY, "ORDER BY in subquery may have no effect"));
                }
            }
            analysis.setOrderByExpressions(node, orderByExpressions);

            if (node.getOffset().isPresent()) {
                analyzeOffset(node.getOffset().get(), queryBodyScope);
            }

            if (node.getLimit().isPresent()) {
                boolean requiresOrderBy = analyzeLimit(node.getLimit().get(), queryBodyScope);
                if (requiresOrderBy && node.getOrderBy().isEmpty()) {
                    throw semanticException(MISSING_ORDER_BY, node.getLimit().get(), "FETCH FIRST WITH TIES clause requires ORDER BY");
                }
            }

            // Input fields == Output fields
            analysis.setSelectExpressions(
                    node,
                    descriptorToFields(queryBodyScope).stream()
                            .map(expression -> new SelectExpression(expression, Optional.empty()))
                            .collect(toImmutableList()));

            Scope queryScope = Scope.builder()
                    .withParent(withScope)
                    .withRelationType(RelationId.of(node), queryBodyScope.getRelationType())
                    .build();

            analysis.setScope(node, queryScope);
            return queryScope;
        }

        private Scope visitUnnest(Unnest node, Optional<Scope> scope)
        {
            ImmutableMap.Builder<NodeRef<Expression>, List<Field>> mappings = ImmutableMap.builder();

            ImmutableList.Builder<Field> outputFields = ImmutableList.builder();
            for (Expression expression : node.getExpressions()) {
                verifyNoAggregateWindowOrGroupingFunctions(session, functionResolver, accessControl, expression, "UNNEST");
                List<Field> expressionOutputs = new ArrayList<>();

                ExpressionAnalysis expressionAnalysis = analyzeExpression(expression, createScope(scope));
                analysis.recordSubqueries(node, expressionAnalysis);
                Type expressionType = expressionAnalysis.getType(expression);
                // each output has the collation shape of the element, field, key, or value it takes
                CollationShape expressionShape = expressionShape(expression, expressionType);
                if (expressionType instanceof ArrayType arrayType) {
                    Type elementType = arrayType.getElementType();
                    CollationShape elementShape = expressionShape instanceof CollationShape.ArrayShape(CollationShape element) ? element : CollationShapes.implicit(elementType);
                    if (elementType instanceof RowType rowType) {
                        List<CollationShape> fieldShapes = elementShape instanceof CollationShape.RowShape(List<CollationShape> fields) && fields.size() == rowType.getFields().size()
                                ? fields
                                : rowType.getFieldTypes().stream().map(CollationShapes::implicit).collect(toImmutableList());
                        for (int i = 0; i < rowType.getFields().size(); i++) {
                            RowType.Field field = rowType.getFields().get(i);
                            expressionOutputs.add(unnestField(field.getName(), field.getType(), fieldShapes.get(i)));
                        }
                    }
                    else {
                        expressionOutputs.add(unnestField(Optional.empty(), elementType, elementShape));
                    }
                }
                else if (expressionType instanceof MapType mapType) {
                    boolean shaped = expressionShape instanceof CollationShape.MapShape;
                    expressionOutputs.add(unnestField(Optional.empty(), mapType.getKeyType(), shaped ? ((CollationShape.MapShape) expressionShape).key() : CollationShapes.implicit(mapType.getKeyType())));
                    expressionOutputs.add(unnestField(Optional.empty(), mapType.getValueType(), shaped ? ((CollationShape.MapShape) expressionShape).value() : CollationShapes.implicit(mapType.getValueType())));
                }
                else {
                    throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Cannot unnest type: " + expressionType);
                }

                outputFields.addAll(expressionOutputs);
                mappings.put(NodeRef.of(expression), expressionOutputs);
                expressionOutputs.forEach(field -> analysis.addSourceColumns(field, analysis.getExpressionSourceColumns(expression)));
            }

            Optional<Field> ordinalityField = Optional.empty();
            if (node.isWithOrdinality()) {
                ordinalityField = Optional.of(Field.newUnqualified(Optional.empty(), BIGINT));
            }

            ordinalityField.ifPresent(outputFields::add);

            analysis.setUnnest(node, new UnnestAnalysis(mappings.buildOrThrow(), ordinalityField));

            return createAndAssignScope(node, scope, outputFields.build());
        }

        private static Field unnestField(Optional<String> name, Type type, CollationShape shape)
        {
            return Field.newUnqualified(name, type)
                    .rebuild()
                    .collation(fieldCollation(Optional.of(shape), type))
                    .build();
        }

        private Scope visitLateral(Lateral node, Optional<Scope> scope)
        {
            StatementAnalyzer analyzer = statementAnalyzerFactory.createStatementAnalyzer(analysis, session, warningCollector, CorrelationSupport.ALLOWED);
            Scope queryScope = analyzer.analyze(node.getQuery(), scope.orElseThrow());
            return createAndAssignScope(node, scope, queryScope.getRelationType());
        }

        private Scope visitNearest(Nearest node, Optional<Scope> scope)
        {
            if (scope.isEmpty()) {
                throw semanticException(NOT_SUPPORTED, node, "NEAREST is only supported on the right side of CROSS JOIN, INNER JOIN, LEFT JOIN, or an implicit join");
            }

            Scope leftScope = scope.orElseThrow();
            if (leftScope.getRelationType().getAllFieldCount() == 0) {
                throw semanticException(NOT_SUPPORTED, node, "NEAREST is only supported on the right side of CROSS JOIN, INNER JOIN, LEFT JOIN, or an implicit join");
            }

            // NEAREST is treated as a lateral relation by visitJoin(), but in the current implementation only the
            // top-level WHERE and MATCH clauses may correlate with the left side of the join.
            // The inner FROM relation is analyzed against the query boundary so it behaves like an
            // uncorrelated relation body.
            //
            // TODO: If NEAREST is extended to allow correlation inside FROM <relation>, analyze the
            // FROM relation against Optional.of(leftScope) instead, similar to LATERAL.
            Scope sourceScope = process(node.getRelation(), Optional.of(leftScope.getQueryBoundaryScope()));

            // Re-wrap the analyzed FROM relation in a scope whose parent is the left side of the
            // join. This allows WHERE and MATCH to reference both the FROM relation fields and
            // the left-side fields while keeping the inner FROM relation itself uncorrelated.
            Scope nearestScope = createAndAssignScope(node, scope, sourceScope.getRelationType());

            node.getWhere().ifPresent(where -> {
                verifyNoAggregateWindowOrGroupingFunctions(session, functionResolver, accessControl, where, "NEAREST WHERE clause");
                ExpressionAnalysis whereAnalysis = analyzeExpression(where, nearestScope, CorrelationSupport.ALLOWED);
                Type whereType = whereAnalysis.getType(where);
                if (!whereType.equals(BOOLEAN)) {
                    if (!whereType.equals(UNKNOWN)) {
                        throw semanticException(TYPE_MISMATCH, where, "NEAREST WHERE clause must evaluate to a boolean: actual type %s", whereType);
                    }
                    analysis.addCoercion(where, BOOLEAN);
                }
                verifyNoCorrelatedSubqueries(where, leftScope, sourceScope, "NEAREST WHERE clause");
                analysis.recordSubqueries(node, whereAnalysis);
            });

            verifyNoAggregateWindowOrGroupingFunctions(session, functionResolver, accessControl, node.getMatch(), "NEAREST MATCH clause");
            ExpressionAnalysis matchAnalysis = analyzeExpression(node.getMatch(), nearestScope, CorrelationSupport.ALLOWED);
            Type matchType = matchAnalysis.getType(node.getMatch());
            if (!matchType.equals(BOOLEAN)) {
                if (!matchType.equals(UNKNOWN)) {
                    throw semanticException(TYPE_MISMATCH, node.getMatch(), "NEAREST MATCH clause must evaluate to a boolean: actual type %s", matchType);
                }
                analysis.addCoercion(node.getMatch(), BOOLEAN);
            }
            verifyNoCorrelatedSubqueries(node.getMatch(), leftScope, sourceScope, "NEAREST MATCH clause");
            analysis.recordSubqueries(node, matchAnalysis);
            analysis.setNearest(node, analyzeNearestMatch(node, nearestScope, leftScope));

            return nearestScope;
        }

        private Scope visitTableFunctionInvocation(TableFunctionInvocation node, Optional<Scope> scope)
        {
            TableFunctionMetadata tableFunctionMetadata = resolveTableFunction(node)
                    .orElseThrow(() -> semanticException(FUNCTION_NOT_FOUND, node, "Table function '%s' not registered", node.getName()));

            ConnectorTableFunction function = tableFunctionMetadata.function();
            CatalogHandle catalogHandle = tableFunctionMetadata.catalogHandle();

            Node errorLocation = node;
            if (!node.getArguments().isEmpty()) {
                errorLocation = node.getArguments().getFirst();
            }

            ArgumentsAnalysis argumentsAnalysis = analyzeArguments(function.getArguments(), node.getArguments(), scope, errorLocation);

            ConnectorTransactionHandle transactionHandle = transactionManager.getConnectorTransaction(session.getRequiredTransactionId(), catalogHandle);
            TableFunctionAnalysis functionAnalysis = function.analyze(
                    session.toConnectorSession(catalogHandle),
                    transactionHandle,
                    argumentsAnalysis.getPassedArguments(),
                    new InjectedConnectorAccessControl(accessControl, session.toSecurityContext(), catalogHandle.getCatalogName().toString()));

            List<List<String>> copartitioningLists = analyzeCopartitioning(node.getCopartitioning(), argumentsAnalysis.getTableArgumentAnalyses());

            // determine the result relation type per SQL standard ISO/IEC 9075-2, 4.33 SQL-invoked routines, p. 123, 413, 414
            ReturnTypeSpecification returnTypeSpecification = function.getReturnTypeSpecification();
            if (returnTypeSpecification == GENERIC_TABLE || !argumentsAnalysis.getTableArgumentAnalyses().isEmpty()) {
                analysis.addPolymorphicTableFunction(node);
            }
            Optional<Descriptor> analyzedProperColumnsDescriptor = functionAnalysis.getReturnedType();
            Descriptor properColumnsDescriptor;
            if (returnTypeSpecification == ONLY_PASS_THROUGH) {
                if (analysis.isAliased(node)) {
                    // According to SQL standard ISO/IEC 9075-2, 7.6 <table reference>, p. 409,
                    // table alias is prohibited for a table function with ONLY PASS THROUGH returned type.
                    throw semanticException(INVALID_TABLE_FUNCTION_INVOCATION, node, "Alias specified for table function with ONLY PASS THROUGH return type");
                }
                if (analyzedProperColumnsDescriptor.isPresent()) {
                    // If a table function has ONLY PASS THROUGH returned type, it does not produce any proper columns,
                    // so the function's analyze() method should not return the proper columns descriptor.
                    throw semanticException(AMBIGUOUS_RETURN_TYPE, node, "Returned relation type for table function %s is ambiguous", node.getName());
                }
                if (function.getArguments().stream()
                        .filter(TableArgumentSpecification.class::isInstance)
                        .map(TableArgumentSpecification.class::cast)
                        .noneMatch(TableArgumentSpecification::isPassThroughColumns)) {
                    // According to SQL standard ISO/IEC 9075-2, 10.4 <routine invocation>, p. 764,
                    // if there is no generic table parameter that specifies PASS THROUGH, then number of proper columns shall be positive.
                    // For GENERIC_TABLE and DescribedTable returned types, this is enforced by the Descriptor constructor, which requires positive number of fields.
                    // Here we enforce it for the remaining returned type specification: ONLY_PASS_THROUGH.
                    throw new TrinoException(FUNCTION_IMPLEMENTATION_ERROR, "A table function with ONLY_PASS_THROUGH return type must have a table argument with pass-through columns.");
                }
                properColumnsDescriptor = null;
            }
            else if (returnTypeSpecification == GENERIC_TABLE) {
                // According to SQL standard ISO/IEC 9075-2, 7.6 <table reference>, p. 409,
                // table alias is mandatory for a polymorphic table function invocation which produces proper columns.
                // We don't enforce this requirement.
                properColumnsDescriptor = analyzedProperColumnsDescriptor
                        .orElseThrow(() -> semanticException(MISSING_RETURN_TYPE, node, "Cannot determine returned relation type for table function %s", node.getName()));
            }
            else { // returned type is statically declared at function declaration
                // According to SQL standard ISO/IEC 9075-2, 7.6 <table reference>, p. 409,
                // table alias is mandatory for a polymorphic table function invocation which produces proper columns.
                // We don't enforce this requirement.
                if (analyzedProperColumnsDescriptor.isPresent()) {
                    // If a table function has statically declared returned type, it is returned in TableFunctionMetadata
                    // so the function's analyze() method should not return the proper columns descriptor.
                    throw semanticException(AMBIGUOUS_RETURN_TYPE, node, "Returned relation type for table function %s is ambiguous", node.getName());
                }
                properColumnsDescriptor = ((DescribedTable) returnTypeSpecification).getDescriptor();
            }

            // validate the required input columns
            Map<String, List<Integer>> requiredColumns = functionAnalysis.getRequiredColumns();
            Map<String, TableArgumentAnalysis> tableArgumentsByName = argumentsAnalysis.getTableArgumentAnalyses().stream()
                    .collect(toImmutableMap(TableArgumentAnalysis::getArgumentName, Function.identity()));
            Set<String> allInputs = ImmutableSet.copyOf(tableArgumentsByName.keySet());
            requiredColumns.forEach((name, columns) -> {
                if (!allInputs.contains(name)) {
                    throw new TrinoException(FUNCTION_IMPLEMENTATION_ERROR, format("Table function %s specifies required columns from table argument %s which cannot be found", node.getName(), name));
                }
                if (columns.isEmpty()) {
                    throw new TrinoException(FUNCTION_IMPLEMENTATION_ERROR, format("Table function %s specifies empty list of required columns from table argument %s", node.getName(), name));
                }
                // the scope is recorded, because table arguments are already analyzed
                Scope inputScope = analysis.getScope(tableArgumentsByName.get(name).getRelation());
                columns.stream()
                        .filter(column -> column < 0 || column >= inputScope.getRelationType().getVisibleFieldCount())
                        .findFirst()
                        .ifPresent(column -> {
                            throw new TrinoException(FUNCTION_IMPLEMENTATION_ERROR, format("Invalid index: %s of required column from table argument %s", column, name));
                        });
                // record the required columns for access control
                columns.stream()
                        .map(inputScope.getRelationType()::getFieldByIndex)
                        .forEach(this::recordColumnAccess);
            });
            Set<String> requiredInputs = ImmutableSet.copyOf(requiredColumns.keySet());
            allInputs.stream()
                    .filter(input -> !requiredInputs.contains(input))
                    .findFirst()
                    .ifPresent(input -> {
                        throw new TrinoException(FUNCTION_IMPLEMENTATION_ERROR, format("Table function %s does not specify required input columns from table argument %s", node.getName(), input));
                    });

            // The result relation type of a table function consists of:
            // 1. columns created by the table function, called the proper columns.
            // 2. passed columns from input tables:
            // - for tables with the "pass through columns" option, these are all columns of the table,
            // - for tables without the "pass through columns" option, these are the partitioning columns of the table, if any.
            ImmutableList.Builder<Field> fields = ImmutableList.builder();

            // proper columns first
            if (properColumnsDescriptor != null) {
                List<Field> declaredFields = properColumnsDescriptor.getFields().stream()
                        // per spec, field names are mandatory. We support anonymous fields.
                        .map(field -> Field.newUnqualified(field.getName(), field.getType().orElseThrow(() -> new IllegalStateException("missing returned type for proper field"))))
                        .collect(toImmutableList());
                List<Field> properFields = declaredFields;
                if (functionAnalysis.getHandle() instanceof ExcludeColumnsFunctionHandle) {
                    // the proper columns of exclude_columns are its retained input columns, so they
                    // keep their collation derivations, as a projection of them does
                    // the retained indexes are of the input's visible columns
                    List<Field> inputFields = ImmutableList.copyOf(analysis.getScope(getOnlyElement(tableArgumentsByName.values()).getRelation()).getRelationType().getVisibleFields());
                    List<Integer> retained = getOnlyElement(requiredColumns.values());
                    properFields = IntStream.range(0, declaredFields.size())
                            .mapToObj(i -> declaredFields.get(i).rebuild()
                                    .collation(inputFields.get(retained.get(i)).getCollation())
                                    .build())
                            .collect(toImmutableList());
                }
                fields.addAll(properFields);
            }

            // next, columns derived from table arguments, in order of argument declarations
            List<String> tableArgumentNames = function.getArguments().stream()
                    .filter(argumentSpecification -> argumentSpecification instanceof TableArgumentSpecification)
                    .map(ArgumentSpecification::getName)
                    .collect(toImmutableList());

            // table arguments in order of argument declarations
            ImmutableList.Builder<TableArgumentAnalysis> orderedTableArguments = ImmutableList.builder();

            for (String name : tableArgumentNames) {
                TableArgumentAnalysis argument = tableArgumentsByName.get(name);
                orderedTableArguments.add(argument);
                Scope argumentScope = analysis.getScope(argument.getRelation());
                if (argument.isPassThroughColumns()) {
                    argumentScope.getRelationType().getAllFields()
                            .forEach(fields::add);
                }
                else if (argument.getPartitionBy().isPresent()) {
                    argument.getPartitionBy().get().stream()
                            .map(expression -> validateAndGetInputField(expression, argumentScope))
                            .forEach(fields::add);
                }
            }

            analysis.setTableFunctionAnalysis(node, new TableFunctionInvocationAnalysis(
                    catalogHandle,
                    function.getName(),
                    argumentsAnalysis.getPassedArguments(),
                    orderedTableArguments.build(),
                    functionAnalysis.getRequiredColumns(),
                    copartitioningLists,
                    properColumnsDescriptor == null ? 0 : properColumnsDescriptor.getFields().size(),
                    functionAnalysis.getHandle(),
                    transactionHandle));

            return createAndAssignScope(node, scope, fields.build());
        }

        private Optional<TableFunctionMetadata> resolveTableFunction(TableFunctionInvocation node)
        {
            boolean unauthorized = false;
            for (CatalogSchemaFunctionName name : toPath(session, node.getName(), accessControl)) {
                CatalogHandle catalogHandle = getRequiredCatalogHandle(metadata, session, node, name.catalogName());
                Optional<ConnectorTableFunction> resolved = tableFunctionRegistry.resolve(catalogHandle, name.schemaFunctionName());
                if (resolved.isPresent()) {
                    if (isBuiltinFunctionName(name) || accessControl.canExecuteFunction(SecurityContext.of(session), new QualifiedObjectName(name.catalogName(), name.schemaName(), name.functionName()))) {
                        return Optional.of(new TableFunctionMetadata(catalogHandle, resolved.get()));
                    }
                    unauthorized = true;
                }
            }
            if (unauthorized) {
                denyExecuteFunction(node.getName().toString());
            }
            return Optional.empty();
        }

        private ArgumentsAnalysis analyzeArguments(List<ArgumentSpecification> argumentSpecifications, List<TableFunctionArgument> arguments, Optional<Scope> scope, Node errorLocation)
        {
            if (argumentSpecifications.size() < arguments.size()) {
                throw semanticException(INVALID_ARGUMENTS, errorLocation, "Too many arguments. Expected at most %s arguments, got %s arguments", argumentSpecifications.size(), arguments.size());
            }

            if (argumentSpecifications.isEmpty()) {
                return new ArgumentsAnalysis(ImmutableMap.of(), ImmutableList.of());
            }

            boolean argumentsPassedByName = !arguments.isEmpty() && arguments.stream().allMatch(argument -> argument.getName().isPresent());
            boolean argumentsPassedByPosition = arguments.stream().allMatch(argument -> argument.getName().isEmpty());
            if (!argumentsPassedByName && !argumentsPassedByPosition) {
                throw semanticException(INVALID_ARGUMENTS, errorLocation, "All arguments must be passed by name or all must be passed positionally");
            }

            ImmutableMap.Builder<String, Argument> passedArguments = ImmutableMap.builder();
            ImmutableList.Builder<TableArgumentAnalysis> tableArgumentAnalyses = ImmutableList.builder();
            if (argumentsPassedByName) {
                Map<String, ArgumentSpecification> argumentSpecificationsByName = new HashMap<>();
                for (ArgumentSpecification argumentSpecification : argumentSpecifications) {
                    if (argumentSpecificationsByName.put(argumentSpecification.getName(), argumentSpecification) != null) {
                        // this should never happen, because the argument names are validated at function registration time
                        throw new IllegalStateException("Duplicate argument specification for name: " + argumentSpecification.getName());
                    }
                }
                Set<String> uniqueArgumentNames = new HashSet<>();
                for (TableFunctionArgument argument : arguments) {
                    String argumentName = argument.getName().orElseThrow().getCanonicalValue();
                    if (!uniqueArgumentNames.add(argumentName)) {
                        throw semanticException(INVALID_FUNCTION_ARGUMENT, argument, "Duplicate argument name: %s", argumentName);
                    }
                    ArgumentSpecification argumentSpecification = argumentSpecificationsByName.remove(argumentName);
                    if (argumentSpecification == null) {
                        throw semanticException(INVALID_FUNCTION_ARGUMENT, argument, "Unexpected argument name: %s", argumentName);
                    }
                    ArgumentAnalysis argumentAnalysis = analyzeArgument(argumentSpecification, argument, scope);
                    passedArguments.put(argumentSpecification.getName(), argumentAnalysis.getArgument());
                    argumentAnalysis.getTableArgumentAnalysis().ifPresent(tableArgumentAnalyses::add);
                }
                // apply defaults for not specified arguments
                for (Entry<String, ArgumentSpecification> entry : argumentSpecificationsByName.entrySet()) {
                    ArgumentSpecification argumentSpecification = entry.getValue();
                    passedArguments.put(argumentSpecification.getName(), analyzeDefault(argumentSpecification, errorLocation));
                }
            }
            else {
                for (int i = 0; i < arguments.size(); i++) {
                    TableFunctionArgument argument = arguments.get(i);
                    ArgumentSpecification argumentSpecification = argumentSpecifications.get(i); // TODO args passed positionally - can one only pass some prefix of args?
                    ArgumentAnalysis argumentAnalysis = analyzeArgument(argumentSpecification, argument, scope);
                    passedArguments.put(argumentSpecification.getName(), argumentAnalysis.getArgument());
                    argumentAnalysis.getTableArgumentAnalysis().ifPresent(tableArgumentAnalyses::add);
                }
                // apply defaults for not specified arguments
                for (int i = arguments.size(); i < argumentSpecifications.size(); i++) {
                    ArgumentSpecification argumentSpecification = argumentSpecifications.get(i);
                    passedArguments.put(argumentSpecification.getName(), analyzeDefault(argumentSpecification, errorLocation));
                }
            }

            return new ArgumentsAnalysis(passedArguments.buildOrThrow(), tableArgumentAnalyses.build());
        }

        private ArgumentAnalysis analyzeArgument(ArgumentSpecification argumentSpecification, TableFunctionArgument argument, Optional<Scope> scope)
        {
            String actualType = switch (argument.getValue()) {
                case TableFunctionTableArgument _ -> "table";
                case TableFunctionDescriptorArgument _ -> "descriptor";
                case Expression _ -> "expression";
                default -> throw semanticException(INVALID_FUNCTION_ARGUMENT, argument, "Unexpected table function argument type: %s", argument.getClass().getSimpleName());
            };

            if (argumentSpecification instanceof TableArgumentSpecification tableArgumentSpecification) {
                if (!(argument.getValue() instanceof TableFunctionTableArgument)) {
                    if (argument.getValue() instanceof FunctionCall) {
                        // probably an attempt to pass a table function call, which is not supported, and was parsed as a function call
                        throw semanticException(NOT_SUPPORTED, argument, "Invalid table argument %s. Table functions are not allowed as table function arguments", argumentSpecification.getName());
                    }
                    throw semanticException(INVALID_FUNCTION_ARGUMENT, argument, "Invalid argument %s. Expected table, got %s", argumentSpecification.getName(), actualType);
                }
                return analyzeTableArgument(argument, tableArgumentSpecification, scope);
            }
            if (argumentSpecification instanceof DescriptorArgumentSpecification) {
                if (!(argument.getValue() instanceof TableFunctionDescriptorArgument tableFunctionDescriptorArgument)) {
                    if (argument.getValue() instanceof FunctionCall && ((FunctionCall) argument.getValue()).getName().hasSuffix(QualifiedName.of("descriptor"))) { // function name is always compared case-insensitive
                        // malformed descriptor which parsed as a function call
                        throw semanticException(INVALID_FUNCTION_ARGUMENT, argument, "Invalid descriptor argument %s. Descriptors should be formatted as 'DESCRIPTOR(name [type], ...)'", argumentSpecification.getName());
                    }
                    throw semanticException(INVALID_FUNCTION_ARGUMENT, argument, "Invalid argument %s. Expected descriptor, got %s", argumentSpecification.getName(), actualType);
                }
                return analyzeDescriptorArgument(tableFunctionDescriptorArgument);
            }
            if (argumentSpecification instanceof ScalarArgumentSpecification scalarArgumentSpecification) {
                if (!(argument.getValue() instanceof Expression expression)) {
                    throw semanticException(INVALID_FUNCTION_ARGUMENT, argument, "Invalid argument %s. Expected expression, got %s", argumentSpecification.getName(), actualType);
                }
                // 'descriptor' as a function name is not allowed in this context
                if (expression instanceof FunctionCall functionCall && functionCall.getName().hasSuffix(QualifiedName.of("descriptor"))) { // function name is always compared case-insensitive
                    throw semanticException(INVALID_FUNCTION_ARGUMENT, argument, "'descriptor' function is not allowed as a table function argument");
                }
                return analyzeScalarArgument(expression, scalarArgumentSpecification.getType());
            }

            throw new IllegalStateException("Unexpected argument specification: " + argumentSpecification.getClass().getSimpleName());
        }

        private ArgumentAnalysis analyzeTableArgument(TableFunctionArgument argument, TableArgumentSpecification argumentSpecification, Optional<Scope> scope)
        {
            TableFunctionTableArgument tableArgument = (TableFunctionTableArgument) argument.getValue();

            TableArgument.Builder argumentBuilder = TableArgument.builder();
            TableArgumentAnalysis.Builder analysisBuilder = TableArgumentAnalysis.builder();
            analysisBuilder.withArgumentName(argumentSpecification.getName());

            // process the relation
            Relation relation = tableArgument.getTable();
            analysisBuilder.withRelation(relation);
            Scope argumentScope = process(relation, scope);
            QualifiedName relationName = analysis.getRelationName(relation);
            if (relationName != null) {
                analysisBuilder.withName(relationName);
            }

            argumentBuilder.rowType(RowType.from(argumentScope.getRelationType().getVisibleFields().stream()
                    .map(field -> new RowType.Field(field.getName(), field.getType()))
                    .collect(toImmutableList())));

            // analyze PARTITION BY
            if (tableArgument.getPartitionBy().isPresent()) {
                if (argumentSpecification.isRowSemantics()) {
                    throw semanticException(INVALID_FUNCTION_ARGUMENT, argument, "Invalid argument %s. Partitioning specified for table argument with row semantics", argumentSpecification.getName());
                }
                List<Expression> partitionBy = tableArgument.getPartitionBy().get();
                analysisBuilder.withPartitionBy(partitionBy);
                partitionBy.forEach(partitioningColumn -> {
                    validateAndGetInputField(partitioningColumn, argumentScope);
                    Type type = analyzeExpression(partitioningColumn, argumentScope).getType(partitioningColumn);
                    requireCollation(partitioningColumn);
                    rejectTableFunctionKeyUnderSessionCollation(partitioningColumn, type, "PARTITION BY");
                    if (!type.isComparable()) {
                        throw semanticException(TYPE_MISMATCH, partitioningColumn, "%s is not comparable, and therefore cannot be used in PARTITION BY", type);
                    }
                });
                argumentBuilder.partitionBy(partitionBy.stream()
                        .map(expression -> switch (expression) {
                            case Identifier identifier -> identifier.getValue();
                            case DereferenceExpression dereferenceExpression -> dereferenceExpression.toString();
                            default -> throw new IllegalStateException("Unexpected partitionBy expression: " + expression);
                        })
                        .collect(toImmutableList()));
            }

            // analyze ORDER BY
            if (tableArgument.getOrderBy().isPresent()) {
                if (argumentSpecification.isRowSemantics()) {
                    throw semanticException(INVALID_FUNCTION_ARGUMENT, argument, "Invalid argument %s. Ordering specified for table argument with row semantics", argumentSpecification.getName());
                }
                OrderBy orderBy = tableArgument.getOrderBy().get();
                analysisBuilder.withOrderBy(orderBy);
                orderBy.getSortItems().stream()
                        .map(SortItem::getSortKey)
                        .forEach(orderingColumn -> {
                            validateAndGetInputField(orderingColumn, argumentScope);
                            Type type = analyzeExpression(orderingColumn, argumentScope).getType(orderingColumn);
                            requireCollation(orderingColumn);
                            rejectTableFunctionKeyUnderSessionCollation(orderingColumn, type, "ORDER BY");
                            if (!type.isOrderable()) {
                                throw semanticException(TYPE_MISMATCH, orderingColumn, "%s is not orderable, and therefore cannot be used in ORDER BY", type);
                            }
                        });
                argumentBuilder.orderBy(orderBy.getSortItems().stream()
                        .map(SortItem::getSortKey)
                        .map(expression -> switch (expression) {
                            case Identifier identifier -> identifier.getValue();
                            case DereferenceExpression dereferenceExpression -> dereferenceExpression.toString();
                            default -> throw new IllegalStateException("Unexpected orderBy expression: " + expression);
                        })
                        .collect(toImmutableList()));
            }

            // analyze the PRUNE/KEEP WHEN EMPTY property
            boolean pruneWhenEmpty = argumentSpecification.isPruneWhenEmpty();
            if (tableArgument.getEmptyTableTreatment().isPresent()) {
                if (argumentSpecification.isRowSemantics()) {
                    throw semanticException(INVALID_FUNCTION_ARGUMENT, tableArgument.getEmptyTableTreatment().get(), "Invalid argument %s. Empty behavior specified for table argument with row semantics", argumentSpecification.getName());
                }
                pruneWhenEmpty = tableArgument.getEmptyTableTreatment().get().getTreatment() == EmptyTableTreatment.Treatment.PRUNE;
            }
            analysisBuilder.withPruneWhenEmpty(pruneWhenEmpty);

            // record remaining properties
            analysisBuilder.withRowSemantics(argumentSpecification.isRowSemantics());
            analysisBuilder.withPassThroughColumns(argumentSpecification.isPassThroughColumns());

            return new ArgumentAnalysis(argumentBuilder.build(), Optional.of(analysisBuilder.build()));
        }

        private ArgumentAnalysis analyzeDescriptorArgument(TableFunctionDescriptorArgument argument)
        {
            return new ArgumentAnalysis(
                    argument.getDescriptor()
                            .map(descriptor -> DescriptorArgument.builder()
                                    .descriptor(new Descriptor(descriptor.getFields().stream()
                                            .map(field -> new Descriptor.Field(
                                                    field.getName().getCanonicalValue(),
                                                    field.getType().map(type -> {
                                                        try {
                                                            return plannerContext.getTypeManager().getType(toTypeDescriptor(type));
                                                        }
                                                        catch (TypeNotFoundException e) {
                                                            throw semanticException(TYPE_MISMATCH, type, "Unknown type: %s", type);
                                                        }
                                                    })))
                                            .collect(toImmutableList())))
                                    .build())
                            .orElse(NULL_DESCRIPTOR),
                    Optional.empty());
        }

        private ArgumentAnalysis analyzeScalarArgument(Expression expression, Type type)
        {
            // inline parameters
            Expression inlined = ExpressionTreeRewriter.rewriteWith(new ExpressionRewriter<>()
            {
                @Override
                public Expression rewriteParameter(Parameter node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
                {
                    if (analysis.isDescribe()) {
                        // We cannot handle DESCRIBE when a table function argument involves a parameter.
                        // In DESCRIBE, the parameter values are not known. We cannot pass a dummy value for a parameter.
                        // The value of a table function argument can affect the returned relation type. The returned
                        // relation type can affect the assumed types for other parameters in the query.
                        throw semanticException(NOT_SUPPORTED, node, "DESCRIBE is not supported if a table function uses parameters");
                    }
                    return analysis.getParameters().get(NodeRef.of(node));
                }
            }, expression);
            // currently, only constant arguments are supported
            Object constantValue = evaluateConstant(inlined, type, analysis.getParameters(), plannerContext, session, accessControl);
            return new ArgumentAnalysis(
                    ScalarArgument.builder()
                            .type(type)
                            .value(constantValue)
                            .build(),
                    Optional.empty());
        }

        private Argument analyzeDefault(ArgumentSpecification argumentSpecification, Node errorLocation)
        {
            if (argumentSpecification.isRequired()) {
                throw semanticException(MISSING_ARGUMENT, errorLocation, "Missing argument: %s", argumentSpecification.getName());
            }

            checkArgument(!(argumentSpecification instanceof TableArgumentSpecification), "invalid table argument specification: default set");

            if (argumentSpecification instanceof DescriptorArgumentSpecification) {
                return DescriptorArgument.builder()
                        .descriptor((Descriptor) argumentSpecification.getDefaultValue())
                        .build();
            }
            if (argumentSpecification instanceof ScalarArgumentSpecification scalarArgumentSpecification) {
                return ScalarArgument.builder()
                        .type(scalarArgumentSpecification.getType())
                        .value(argumentSpecification.getDefaultValue())
                        .build();
            }

            throw new IllegalStateException("Unexpected argument specification: " + argumentSpecification.getClass().getSimpleName());
        }

        private List<List<String>> analyzeCopartitioning(List<List<QualifiedName>> copartitioning, List<TableArgumentAnalysis> tableArgumentAnalyses)
        {
            // map table arguments by relation names. usa a multimap, because multiple arguments can have the same value, e.g. input_1 => tpch.tiny.orders, input_2 => tpch.tiny.orders
            ImmutableMultimap.Builder<QualifiedName, TableArgumentAnalysis> unqualifiedInputsBuilder = ImmutableMultimap.builder();
            ImmutableMultimap.Builder<QualifiedName, TableArgumentAnalysis> qualifiedInputsBuilder = ImmutableMultimap.builder();
            tableArgumentAnalyses.stream()
                    .filter(argument -> argument.getName().isPresent())
                    .forEach(argument -> {
                        QualifiedName name = argument.getName().get();
                        if (name.getParts().size() == 1) {
                            unqualifiedInputsBuilder.put(name, argument);
                        }
                        else if (name.getParts().size() == 3) {
                            qualifiedInputsBuilder.put(name, argument);
                        }
                        else {
                            throw new IllegalStateException("relation name should be unqualified or fully qualified");
                        }
                    });
            Multimap<QualifiedName, TableArgumentAnalysis> unqualifiedInputs = unqualifiedInputsBuilder.build();
            Multimap<QualifiedName, TableArgumentAnalysis> qualifiedInputs = qualifiedInputsBuilder.build();

            ImmutableList.Builder<List<String>> copartitionBuilder = ImmutableList.builder();
            Set<String> referencedArguments = new HashSet<>();
            for (List<QualifiedName> nameList : copartitioning) {
                ImmutableList.Builder<TableArgumentAnalysis> copartitionListBuilder = ImmutableList.builder();

                // resolve copartition tables as references to table arguments
                for (QualifiedName name : nameList) {
                    Collection<TableArgumentAnalysis> candidates = ImmutableList.of();
                    if (name.getParts().size() == 1) {
                        // try to match unqualified name. it might be a reference to a CTE or an aliased relation
                        candidates = unqualifiedInputs.get(name);
                    }
                    if (candidates.isEmpty()) {
                        // qualify the name using current schema and catalog
                        QualifiedObjectName fullyQualifiedName = createQualifiedObjectName(session, name.getOriginalParts().get(0), name);
                        candidates = qualifiedInputs.get(QualifiedName.of(fullyQualifiedName.catalogName(), fullyQualifiedName.schemaName(), fullyQualifiedName.objectName()));
                    }
                    if (candidates.isEmpty()) {
                        throw semanticException(INVALID_COPARTITIONING, name.getOriginalParts().get(0), "No table argument found for name: %s", name);
                    }
                    if (candidates.size() > 1) {
                        throw semanticException(INVALID_COPARTITIONING, name.getOriginalParts().get(0), "Ambiguous reference: multiple table arguments found for name: %s", name);
                    }
                    TableArgumentAnalysis argument = getOnlyElement(candidates);
                    if (!referencedArguments.add(argument.getArgumentName())) {
                        // multiple references to argument in COPARTITION clause are implicitly prohibited by
                        // ISO/IEC TR REPORT 19075-7, p.33, Feature B203, “More than one copartition specification”
                        throw semanticException(INVALID_COPARTITIONING, name.getOriginalParts().get(0), "Multiple references to table argument: %s in COPARTITION clause", name);
                    }
                    copartitionListBuilder.add(argument);
                }
                List<TableArgumentAnalysis> copartitionList = copartitionListBuilder.build();

                // analyze partitioning columns
                copartitionList.stream()
                        .filter(argument -> argument.getPartitionBy().isEmpty())
                        .findFirst().ifPresent(unpartitioned -> {
                            throw semanticException(INVALID_COPARTITIONING, unpartitioned.getRelation(), "Table %s referenced in COPARTITION clause is not partitioned", unpartitioned.getName().orElseThrow());
                        });
                // TODO make sure that copartitioned tables cannot have empty partitioning lists.
                //  ISO/IEC TR REPORT 19075-7, 4.5 Partitioning and ordering, p.25 is not clear: "With copartitioning, the copartitioned table arguments must have the same number of partitioning columns,
                //  and corresponding partitioning columns must be comparable. The DBMS effectively performs a full outer equijoin on the copartitioning columns"
                copartitionList.stream()
                        .filter(argument -> argument.getPartitionBy().orElseThrow().isEmpty())
                        .findFirst().ifPresent(partitionedOnEmpty -> {
                            // table is partitioned but no partitioning columns are specified (single partition)
                            throw semanticException(INVALID_COPARTITIONING, partitionedOnEmpty.getRelation(), "No partitioning columns specified for table %s referenced in COPARTITION clause", partitionedOnEmpty.getName().orElseThrow());
                        });
                List<List<Expression>> partitioningColumns = copartitionList.stream()
                        .map(TableArgumentAnalysis::getPartitionBy)
                        .map(Optional::orElseThrow)
                        .collect(toImmutableList());
                if (partitioningColumns.stream()
                        .map(List::size)
                        .distinct()
                        .count() > 1) {
                    throw semanticException(INVALID_COPARTITIONING, nameList.get(0).getOriginalParts().get(0), "Numbers of partitioning columns in copartitioned tables do not match");
                }

                // coerce corresponding copartition columns to common supertype
                for (int index = 0; index < partitioningColumns.get(0).size(); index++) {
                    Type commonSuperType = analysis.getType(partitioningColumns.get(0).get(index));
                    // find common supertype
                    for (List<Expression> columnList : partitioningColumns) {
                        Optional<Type> superType = typeCoercion.getCommonSuperType(commonSuperType, analysis.getType(columnList.get(index)));
                        if (superType.isEmpty() && collationsDiffer(commonSuperType, analysis.getType(columnList.get(index)))) {
                            // copartitioning compares the columns' strings, which have no common collation
                            throw semanticException(NOT_SUPPORTED, nameList.get(0).getOriginalParts().get(0), "Partitioning columns of different collations in copartitioned tables are not supported");
                        }
                        if (superType.isEmpty()) {
                            throw semanticException(TYPE_MISMATCH, nameList.get(0).getOriginalParts().get(0), "Partitioning columns in copartitioned tables have incompatible types");
                        }
                        commonSuperType = superType.get();
                    }
                    for (List<Expression> columnList : partitioningColumns) {
                        Expression column = columnList.get(index);
                        Type type = analysis.getType(column);
                        if (!type.equals(commonSuperType)) {
                            if (!typeCoercion.canCoerce(type, commonSuperType)) {
                                throw semanticException(TYPE_MISMATCH, column, "Cannot coerce column of type %s to common supertype: %s", type.getDisplayName(), commonSuperType.getDisplayName());
                            }
                            analysis.addCoercion(column, commonSuperType);
                        }
                    }
                }

                // record the resolved copartition arguments by argument names
                copartitionBuilder.add(copartitionList.stream()
                        .map(TableArgumentAnalysis::getArgumentName)
                        .collect(toImmutableList()));
            }

            return copartitionBuilder.build();
        }

        private Optional<QualifiedName> getMaterializedViewStorageTableName(MaterializedViewDefinition viewDefinition)
        {
            if (viewDefinition.getStorageTable().isEmpty()) {
                return Optional.empty();
            }
            CatalogSchemaTableName catalogSchemaTableName = viewDefinition.getStorageTable().get();
            SchemaTableName schemaTableName = catalogSchemaTableName.getSchemaTableName();
            return Optional.of(QualifiedName.of(ImmutableList.of(
                    new Identifier(catalogSchemaTableName.getCatalogName(), true),
                    new Identifier(schemaTableName.getSchemaName(), true),
                    new Identifier(schemaTableName.getTableName(), true))));
        }

        private Scope visitTable(Table table, Optional<Scope> scope)
        {
            if (table.getName().getPrefix().isEmpty()) {
                // is this a recursive reference in expandable WITH query? If so, there's base scope recorded.
                // This must be checked first, as the recursive query is not yet in scope while its step relation
                // is analyzed, and the name could otherwise resolve to a WITH query of an enclosing query.
                Optional<Scope> expandableBaseScope = analysis.getExpandableBaseScope(table);
                if (expandableBaseScope.isPresent()) {
                    Scope baseScope = expandableBaseScope.get();
                    // adjust local and outer parent scopes accordingly to the local context of the recursive reference
                    Scope resultScope = scopeBuilder(scope)
                            .withRelationType(baseScope.getRelationId(), baseScope.getRelationType())
                            .build();
                    analysis.setScope(table, resultScope);
                    analysis.setRelationName(table, table.getName());
                    return resultScope;
                }
                // is this a reference to a WITH query?
                Optional<WithQuery> withQuery = createScope(scope).getNamedQuery(table.getName().getSuffix());
                if (withQuery.isPresent()) {
                    analysis.setRelationName(table, table.getName());
                    return createScopeForCommonTableExpression(table, scope, withQuery.get());
                }
            }

            QualifiedObjectName name = createQualifiedObjectName(session, table, table.getName());
            analysis.setRelationName(table, QualifiedName.of(name.catalogName(), name.schemaName(), name.objectName()));

            Optional<MaterializedViewDefinition> optionalMaterializedView = metadata.getMaterializedView(session, name);
            if (optionalMaterializedView.isPresent()) {
                MaterializedViewDefinition materializedViewDefinition = optionalMaterializedView.get();
                analysis.addEmptyColumnReferencesForTable(accessControl, session.getIdentity(), name, getBranchName(table));
                boolean versioned = table.getQueryPeriod().isPresent();
                // Versioned reads always use the storage table, as freshness relates only to its current snapshot
                if (versioned || isMaterializedViewSufficientlyFresh(session, name, materializedViewDefinition)) {
                    // If materialized view is sufficiently fresh with respect to its grace period, answer the query using the storage table
                    QualifiedName storageName = getMaterializedViewStorageTableName(materializedViewDefinition)
                            .orElseThrow(() -> semanticException(INVALID_VIEW, table, "Materialized view '%s' does not have storage table name", name));
                    QualifiedObjectName storageTableName = createQualifiedObjectName(session, table, storageName);
                    checkStorageTableNotRedirected(storageTableName);
                    Optional<TableVersion> startVersion = Optional.empty();
                    Optional<TableVersion> endVersion = Optional.empty();
                    if (versioned) {
                        startVersion = extractTableVersion(table, table.getQueryPeriod().get().getStart(), scope);
                        endVersion = extractTableVersion(table, table.getQueryPeriod().get().getEnd(), scope);
                    }
                    TableHandle tableHandle = metadata.getTableHandle(session, storageTableName, startVersion, endVersion)
                            .orElseThrow(() -> semanticException(INVALID_VIEW, table, "Storage table '%s' does not exist", storageTableName));
                    return createScopeForMaterializedView(table, name, scope, materializedViewDefinition, Optional.of(tableHandle));
                }
                else if (shouldFailWhenStale(materializedViewDefinition)) {
                    throw semanticException(VIEW_IS_STALE, table, "Materialized view '%s' is stale", name);
                }
                // This is a stale materialized view and should be expanded like a logical view
                return createScopeForMaterializedView(table, name, scope, materializedViewDefinition, Optional.empty());
            }

            RedirectionAwareView viewRedirection = metadata.getRedirectionAwareView(session, name);
            Optional<ViewDefinition> optionalView = viewRedirection.viewDefinition();
            if (optionalView.isPresent()) {
                if (table.getQueryPeriod().isPresent() && !isBranchVersionReference(table)) {
                    throw semanticException(NOT_SUPPORTED, table, "Views do not support versioning");
                }

                QualifiedObjectName targetViewName = viewRedirection.redirectedTableName().orElse(name);
                analysis.addEmptyColumnReferencesForTable(accessControl, session.getIdentity(), targetViewName, getBranchName(table));
                return createScopeForView(table, targetViewName, scope, optionalView.get());
            }

            // This can only be a table
            RedirectionAwareTableHandle redirection = getTableHandle(table, name, scope);
            Optional<TableHandle> tableHandle = redirection.tableHandle();
            QualifiedObjectName targetTableName;
            if (redirection.redirectedTableName().isPresent()) {
                if (getBranchName(table).isPresent()) {
                    throw semanticException(NOT_SUPPORTED, table, "Table redirection is not supported for branch tables");
                }
                targetTableName = redirection.redirectedTableName().get();
            }
            else {
                targetTableName = name;
            }
            analysis.addEmptyColumnReferencesForTable(accessControl, session.getIdentity(), targetTableName, getBranchName(table));

            if (tableHandle.isEmpty()) {
                getRequiredCatalogHandle(metadata, session, table, targetTableName.catalogName());
                if (!metadata.schemaExists(session, new CatalogSchemaName(targetTableName.catalogName(), targetTableName.schemaName()))) {
                    throw semanticException(SCHEMA_NOT_FOUND, table, "Schema '%s' does not exist", targetTableName.schemaName());
                }
                throw semanticException(TABLE_NOT_FOUND, table, "Table '%s' does not exist", targetTableName);
            }
            TableSchema tableSchema = metadata.getTableSchema(session, tableHandle.get());
            Map<String, ColumnHandle> columnHandles = metadata.getColumnHandles(session, tableHandle.get());

            ImmutableList.Builder<Field> fields = ImmutableList.builder();
            fields.addAll(analyzeTableOutputFields(table, targetTableName, tableSchema, columnHandles));

            boolean addRowIdColumn = updateKind.isPresent();

            if (addRowIdColumn) {
                // Add the row id field
                ColumnHandle rowIdColumnHandle = metadata.getMergeRowIdColumnHandle(session, tableHandle.get());
                Type type = metadata.getColumnMetadata(session, tableHandle.get(), rowIdColumnHandle).getType();
                Field field = Field.newUnqualified(Optional.empty(), type);
                fields.add(field);
                analysis.setColumn(field, rowIdColumnHandle);
            }

            List<Field> outputFields = fields.build();

            Scope accessControlScope = Scope.builder()
                    .withRelationType(RelationId.anonymous(), new RelationType(outputFields))
                    .build();
            analyzeFiltersAndMasks(table, targetTableName, new RelationType(outputFields), accessControlScope);
            analysis.registerTable(table, tableHandle, targetTableName, getBranchName(table), session.getIdentity().getUser(), accessControlScope, Optional.empty());

            Scope tableScope = createAndAssignScope(table, scope, outputFields);

            if (addRowIdColumn) {
                FieldReference reference = new FieldReference(outputFields.size() - 1);
                analyzeExpression(reference, tableScope);
                analysis.setRowIdField(table, reference);
            }

            return tableScope;
        }

        private boolean isMaterializedViewSufficientlyFresh(Session session, QualifiedObjectName name, MaterializedViewDefinition materializedViewDefinition)
        {
            boolean gracePeriodZero = materializedViewDefinition.getGracePeriod()
                    .map(Duration::isZero)
                    .orElse(false);

            // Do not allow connectors to optimize freshness checks when the grace period is zero,
            // so that this special case is handled in the analyzer rather than duplicating the logic across all connectors.
            boolean considerGracePeriod = !gracePeriodZero;
            MaterializedViewFreshness materializedViewFreshness = metadata.getMaterializedViewFreshness(session, name, considerGracePeriod);
            MaterializedViewFreshness.Freshness freshness = materializedViewFreshness.getFreshness();

            if (freshness == FRESH || freshness == FRESH_WITHIN_GRACE_PERIOD) {
                return true;
            }
            Optional<Instant> lastKnownFreshTime = materializedViewFreshness.getLastKnownFreshTime();
            if (lastKnownFreshTime.isEmpty()) {
                // E.g. never refreshed, or connector not updated to report fresh time
                return false;
            }
            if (materializedViewDefinition.getGracePeriod().isEmpty()) {
                // Unlimited grace period
                return true;
            }
            if (gracePeriodZero) {
                // Consider 0 as a special value meaning "do not accept any staleness". This makes 0 more reliable, and more likely what user wanted,
                // regardless of lastKnownFreshTime, query time or rounding.
                return false;
            }

            Duration gracePeriod = materializedViewDefinition.getGracePeriod().get();
            // Can be negative
            Duration staleness = Duration.between(lastKnownFreshTime.get(), session.getStart());
            return staleness.compareTo(gracePeriod) <= 0;
        }

        private static boolean shouldFailWhenStale(MaterializedViewDefinition materializedViewDefinition)
        {
            WhenStaleBehavior whenStale = materializedViewDefinition.getWhenStaleBehavior();
            return switch (whenStale) {
                case WhenStaleBehavior.INLINE -> false;
                case WhenStaleBehavior.FAIL -> true;
            };
        }

        private void checkStorageTableNotRedirected(QualifiedObjectName source)
        {
            metadata.getRedirectionAwareTableHandle(session, source).redirectedTableName().ifPresent(name -> {
                throw new TrinoException(NOT_SUPPORTED, format("Redirection of materialized view storage table '%s' to '%s' is not supported", source, name));
            });
        }

        private void analyzeFiltersAndMasks(Table table, QualifiedObjectName name, RelationType relationType, Scope accessControlScope)
        {
            ImmutableList.Builder<Field> fieldBuilder = ImmutableList.builder();
            ImmutableList.Builder<ColumnSchema> columnSchemaBuilder = ImmutableList.builder();
            for (int index = 0; index < relationType.getAllFieldCount(); index++) {
                Field field = relationType.getFieldByIndex(index);
                field.getName().ifPresent(fieldName -> {
                    fieldBuilder.add(field);
                    columnSchemaBuilder.add(ColumnSchema.builder()
                            .setName(fieldName)
                            .setType(field.getType())
                            .setHidden(field.isHidden())
                            .build());
                });
            }
            List<Field> fields = fieldBuilder.build();
            List<ColumnSchema> columnSchemas = columnSchemaBuilder.build();

            Map<ColumnSchema, ViewExpression> masks = accessControl.getColumnMasks(session.toSecurityContext(), name, columnSchemas);

            for (Field field : fields) {
                ColumnSchema columnSchema = ColumnSchema.builder()
                        .setName(field.getName().orElseThrow())
                        .setType(field.getType())
                        .setHidden(field.isHidden())
                        .build();
                Optional.ofNullable(masks.get(columnSchema)).ifPresent(mask -> {
                    if (checkCanSelectFromColumn(name, getBranchName(table), columnSchema.getName())) {
                        analyzeColumnMask(session.getIdentity().getUser(), table, name, field, accessControlScope, mask);
                    }
                });
            }

            accessControl.getRowFilters(session.toSecurityContext(), name)
                    .forEach(filter -> analyzeRowFilter(session.getIdentity().getUser(), table, name, accessControlScope, filter));
        }

        private void analyzeCheckConstraints(Table table, QualifiedObjectName name, Scope accessControlScope, List<String> constraints)
        {
            for (String constraint : constraints) {
                ViewExpression expression = ViewExpression.builder()
                        .catalog(name.catalogName())
                        .schema(name.schemaName())
                        .expression(constraint)
                        .build();
                analyzeCheckConstraint(table, name, accessControlScope, expression);
            }
        }

        private void analyzeDefaultColumnValues(Table table, TableHandle tableHandle, Collection<ColumnHandle> tableFields, Scope scope)
        {
            for (ColumnHandle columnHandle : tableFields) {
                ColumnMetadata columnMetadata = metadata.getColumnMetadata(session, tableHandle, columnHandle);
                columnMetadata.getDefaultValue().ifPresent(defaultValue -> {
                    Expression expression;
                    try {
                        expression = sqlParser.createExpression(defaultValue);
                    }
                    catch (ParsingException e) {
                        throw new TrinoException(INVALID_DEFAULT_COLUMN_VALUE, extractLocation(table), format("Invalid default column value for '%s.%s': %s", table.getName(), columnMetadata.getName(), e.getErrorMessage()), e);
                    }

                    if (!(expression instanceof Literal)) {
                        throw new TrinoException(NOT_SUPPORTED, extractLocation(table), format("Default column value supports only literals '%s.%s': %s", table.getName(), columnMetadata.getName(), expression), null);
                    }
                    analyzeExpression(expression, scope);
                    analysis.addDefaultColumnValue(table, columnHandle, expression);
                });
            }
        }

        private boolean checkCanSelectFromColumn(QualifiedObjectName name, Optional<String> branch, String column)
        {
            try {
                accessControl.checkCanSelectFromColumns(session.toSecurityContext(), name, branch, ImmutableSet.of(column));
                return true;
            }
            catch (AccessDeniedException e) {
                return false;
            }
        }

        private Scope createScopeForCommonTableExpression(Table table, Optional<Scope> scope, WithQuery withQuery)
        {
            Query query = withQuery.getQuery();
            analysis.registerNamedQuery(table, query);

            // re-alias the fields with the name assigned to the query in the WITH declaration
            RelationType queryDescriptor = analysis.getOutputDescriptor(query);

            List<Field> fields;
            Optional<List<Identifier>> columnNames = withQuery.getColumnNames();
            if (columnNames.isPresent()) {
                // if columns are explicitly aliased -> WITH cte(alias1, alias2 ...)
                checkState(columnNames.get().size() == queryDescriptor.getVisibleFieldCount(), "mismatched aliases");
                ImmutableList.Builder<Field> fieldBuilder = ImmutableList.builder();
                Iterator<Identifier> aliases = columnNames.get().iterator();
                for (int i = 0; i < queryDescriptor.getAllFieldCount(); i++) {
                    Field inputField = queryDescriptor.getFieldByIndex(i);
                    if (!inputField.isHidden()) {
                        Field field = Field.newQualified(
                                        QualifiedName.of(table.getName().getSuffix()),
                                        Optional.of(aliases.next().getValue()),
                                        inputField.getType(),
                                        false,
                                        inputField.getOriginTable(),
                                        inputField.getOriginBranch(),
                                        inputField.getOriginColumnName(),
                                        inputField.isAliased())
                                .rebuild()
                                .collation(inputField.getCollation())
                                .build();
                        fieldBuilder.add(field);
                        analysis.addSourceColumns(field, analysis.getSourceColumns(inputField));
                    }
                }
                fields = fieldBuilder.build();
            }
            else {
                ImmutableList.Builder<Field> fieldBuilder = ImmutableList.builder();
                for (int i = 0; i < queryDescriptor.getAllFieldCount(); i++) {
                    Field inputField = queryDescriptor.getFieldByIndex(i);
                    if (!inputField.isHidden()) {
                        Field field = Field.newQualified(
                                        QualifiedName.of(table.getName().getSuffix()),
                                        inputField.getName(),
                                        inputField.getType(),
                                        false,
                                        inputField.getOriginTable(),
                                        inputField.getOriginBranch(),
                                        inputField.getOriginColumnName(),
                                        inputField.isAliased())
                                .rebuild()
                                .collation(inputField.getCollation())
                                .build();
                        fieldBuilder.add(field);
                        analysis.addSourceColumns(field, analysis.getSourceColumns(inputField));
                    }
                }
                fields = fieldBuilder.build();
            }

            return createAndAssignScope(table, scope, fields);
        }

        private Scope createScopeForMaterializedView(Table table, QualifiedObjectName name, Optional<Scope> scope, MaterializedViewDefinition view, Optional<TableHandle> freshStorageTable)
        {
            return createScopeForView(
                    table,
                    name,
                    scope,
                    view.getOriginalSql(),
                    view.getCatalog(),
                    view.getSchema(),
                    view.getRunAsIdentity(),
                    view.getPath(),
                    view.getColumns(),
                    freshStorageTable,
                    true);
        }

        private Scope createScopeForMaterializedViewStorageTableExecute(Table table, QualifiedObjectName viewName, Optional<Scope> scope, TableHandle storageTable)
        {
            TableSchema tableSchema = metadata.getTableSchema(session, storageTable);
            Map<String, ColumnHandle> columnHandles = metadata.getColumnHandles(session, storageTable);
            List<Field> outputFields = analyzeTableOutputFields(table, viewName, tableSchema, columnHandles);

            Scope accessControlScope = Scope.builder()
                    .withRelationType(RelationId.anonymous(), new RelationType(outputFields))
                    .build();
            analyzeFiltersAndMasks(table, viewName, new RelationType(outputFields), accessControlScope);
            analysis.registerTable(table, Optional.of(storageTable), viewName, getBranchName(table), session.getIdentity().getUser(), accessControlScope, Optional.empty());

            return createAndAssignScope(table, scope, outputFields);
        }

        private Scope createScopeForView(Table table, QualifiedObjectName name, Optional<Scope> scope, ViewDefinition view)
        {
            return createScopeForView(
                    table,
                    name,
                    scope,
                    view.getOriginalSql(),
                    view.getCatalog(),
                    view.getSchema(),
                    view.getRunAsIdentity(),
                    view.getPath(),
                    view.getColumns(),
                    Optional.empty(),
                    false);
        }

        private Scope createScopeForView(
                Table table,
                QualifiedObjectName name,
                Optional<Scope> scope,
                String originalSql,
                Optional<String> catalog,
                Optional<String> schema,
                Optional<Identity> owner,
                List<CatalogSchemaName> path,
                List<ViewColumn> columns,
                Optional<TableHandle> freshStorageTable,
                boolean isMaterializedView)
        {
            Statement statement = analysis.getStatement();
            if (statement instanceof CreateView viewStatement) {
                QualifiedObjectName viewNameFromStatement = createQualifiedObjectName(session, viewStatement, viewStatement.getName());
                if (viewStatement.isReplace() && viewNameFromStatement.equals(name)) {
                    throw semanticException(VIEW_IS_RECURSIVE, table, "Statement would create a recursive view");
                }
            }
            if (statement instanceof CreateMaterializedView viewStatement) {
                QualifiedObjectName viewNameFromStatement = createQualifiedObjectName(session, viewStatement, viewStatement.getName());
                if (viewStatement.isReplace() && viewNameFromStatement.equals(name)) {
                    throw semanticException(VIEW_IS_RECURSIVE, table, "Statement would create a recursive materialized view");
                }
            }
            if (analysis.hasTableInView(table)) {
                throw semanticException(VIEW_IS_RECURSIVE, table, "View is recursive");
            }

            // Derive the type of the view from the stored definition, not from the analysis of the underlying query.
            // This is needed in case the underlying table(s) changed and the query in the view now produces types that
            // are implicitly coercible to the declared view types.
            List<Field> viewFields = columns.stream()
                    .map(column -> Field.newQualified(
                            table.getName(),
                            Optional.of(column.name()),
                            getViewColumnType(column, name, table),
                            false,
                            Optional.of(name),
                            getBranchName(table),
                            Optional.of(column.name()),
                            false))
                    .collect(toImmutableList());

            if (freshStorageTable.isPresent()) {
                List<Field> storageTableFields = analyzeStorageTable(table, viewFields, freshStorageTable.get());
                analysis.setMaterializedViewStorageTableFields(table, storageTableFields);
            }
            else {
                Query query = parseView(originalSql, name, table);

                if (!query.getFunctions().isEmpty()) {
                    throw semanticException(NOT_SUPPORTED, table, "View contains inline function: %s", name);
                }

                analysis.registerTableForView(table, name, isMaterializedView);
                RelationType descriptor = analyzeView(query, name, catalog, schema, owner, path, table);
                analysis.unregisterTableForView();

                checkViewStaleness(columns, descriptor.getVisibleFields(), name, table)
                        .ifPresent(explanation -> { throw semanticException(VIEW_IS_STALE, table, "View '%s' is stale or in invalid state: %s", name, explanation); });

                analysis.registerNamedQuery(table, query);
            }

            Scope accessControlScope = Scope.builder()
                    .withRelationType(RelationId.anonymous(), new RelationType(viewFields))
                    .build();
            analyzeFiltersAndMasks(table, name, new RelationType(viewFields), accessControlScope);
            analysis.registerTable(table, freshStorageTable, name, getBranchName(table), session.getIdentity().getUser(), accessControlScope, Optional.of(originalSql));
            viewFields.forEach(field -> analysis.addSourceColumns(field, ImmutableSet.of(new SourceColumn(name, field.getName().orElseThrow()))));
            return createAndAssignScope(table, scope, viewFields);
        }

        private List<Field> analyzeStorageTable(Table table, List<Field> viewFields, TableHandle storageTable)
        {
            TableSchema tableSchema = metadata.getTableSchema(session, storageTable);
            Map<String, ColumnHandle> columnHandles = metadata.getColumnHandles(session, storageTable);
            QualifiedObjectName tableName = createQualifiedObjectName(session, table, table.getName());
            checkStorageTableNotRedirected(tableName);
            List<Field> tableFields = analyzeTableOutputFields(table, tableName, tableSchema, columnHandles)
                    .stream()
                    .filter(field -> !field.isHidden())
                    .collect(toImmutableList());

            // make sure storage table fields match view fields
            if (tableFields.size() != viewFields.size()) {
                throw semanticException(
                        INVALID_VIEW,
                        table,
                        "storage table column count (%s) does not match column count derived from the materialized view query analysis (%s)",
                        tableFields.size(),
                        viewFields.size());
            }

            for (int index = 0; index < tableFields.size(); index++) {
                Field tableField = tableFields.get(index);
                Field viewField = viewFields.get(index);

                if (tableField.getName().isEmpty()) {
                    throw semanticException(
                            INVALID_VIEW,
                            table,
                            "a column of type %s projected from query view at position %s has no name",
                            tableField.getType(),
                            index);
                }

                String tableFieldName = tableField.getName().orElseThrow();
                String viewFieldName = viewField.getName().orElseThrow();
                if (!viewFieldName.equalsIgnoreCase(tableFieldName)) {
                    throw semanticException(
                            INVALID_VIEW,
                            table,
                            "column [%s] of type %s projected from storage table at position %s has a different name from column [%s] of type %s stored in materialized view definition",
                            tableFieldName,
                            tableField.getType(),
                            index,
                            viewFieldName,
                            viewField.getType());
                }

                if (!tableField.getType().equals(viewField.getType())) {
                    try {
                        metadata.getCoercion(charVarcharCoercion, viewField.getType(), tableField.getType());
                    }
                    catch (TrinoException e) {
                        throw semanticException(
                                INVALID_VIEW,
                                table,
                                "cannot cast column [%s] of type %s projected from storage table at position %s into column [%s] of type %s stored in view definition",
                                tableFieldName,
                                tableField.getType(),
                                index,
                                viewFieldName,
                                viewField.getType());
                    }
                }
            }

            return tableFields;
        }

        private List<Field> analyzeTableOutputFields(Table table, QualifiedObjectName tableName, TableSchema tableSchema, Map<String, ColumnHandle> columnHandles)
        {
            // TODO: discover columns lazily based on where they are needed (to support connectors that can't enumerate all tables)
            ImmutableList.Builder<Field> fields = ImmutableList.builder();
            for (ColumnSchema column : tableSchema.columns()) {
                Field field = Field.newQualified(
                        table.getName(),
                        Optional.of(column.getName()),
                        column.getType(),
                        column.isHidden(),
                        Optional.of(tableName),
                        getBranchName(table),
                        Optional.of(column.getName()),
                        false);
                fields.add(field);
                ColumnHandle columnHandle = columnHandles.get(column.getName());
                checkArgument(columnHandle != null, "Unknown field %s", field);
                analysis.setColumn(field, columnHandle);
                analysis.addSourceColumns(field, ImmutableSet.of(new SourceColumn(tableName, column.getName())));
            }
            return fields.build();
        }

        private Scope visitPatternRecognitionRelation(PatternRecognitionRelation relation, Optional<Scope> scope)
        {
            Scope inputScope = process(relation.getInput(), scope);

            // MATCH_RECOGNIZE cannot be applied to a polymorphic table function (SQL standard ISO/IEC 9075-2, 7.6 <table reference>, p. 409)
            validateNoNestedTableFunction(relation.getInput(), "row pattern matching");

            // check that input table column names are not ambiguous
            // Note: This check is not compliant with SQL identifier semantics. Quoted identifiers should have different comparison rules than unquoted identifiers.
            // However, field names do not contain the information about quotation, and so every comparison is case-insensitive. For example, if there are fields named
            // 'a' and 'A' (quoted), they should be considered non-ambiguous. However, their names will be compared case-insensitive and will cause failure as ambiguous.
            Set<String> inputNames = new HashSet<>();
            for (Field field : inputScope.getRelationType().getAllFields()) {
                field.getName().ifPresent(name -> {
                    if (!inputNames.add(name.toUpperCase(ENGLISH))) {
                        throw semanticException(AMBIGUOUS_NAME, relation.getInput(), "ambiguous column: %s in row pattern input relation", name);
                    }
                });
            }

            // analyze PARTITION BY
            for (Expression expression : relation.getPartitionBy()) {
                // The PARTITION BY clause is a list of columns of the row pattern input table.
                validateAndGetInputField(expression, inputScope);
                Type type = analyzeExpression(expression, inputScope).getType(expression);
                // a partitioning column is grouped (ISO/IEC 9075-2 7.7), so it needs a collation
                requireCollation(expression);
                recordKeyComparisonType(expression);
                if (!type.isComparable()) {
                    throw semanticException(TYPE_MISMATCH, expression, "%s is not comparable, and therefore cannot be used in PARTITION BY", type);
                }
            }

            // analyze ORDER BY
            for (SortItem sortItem : getSortItemsFromOrderBy(relation.getOrderBy())) {
                // The ORDER BY clause is a list of columns of the row pattern input table.
                Expression expression = sortItem.getSortKey();
                validateAndGetInputField(expression, inputScope);
                Type type = analyzeExpression(expression, inputScope).getType(sortItem.getSortKey());
                requireCollation(expression);
                recordKeyComparisonType(expression);
                if (!type.isOrderable()) {
                    throw semanticException(TYPE_MISMATCH, sortItem, "%s is not orderable, and therefore cannot be used in ORDER BY", type);
                }
            }

            // analyze pattern recognition clauses
            PatternRecognitionAnalysis patternRecognitionAnalysis = PatternRecognitionAnalyzer.analyze(
                    relation.getSubsets(),
                    relation.getVariableDefinitions(),
                    relation.getMeasures(),
                    relation.getPattern(),
                    relation.getAfterMatchSkipTo());

            relation.getAfterMatchSkipTo()
                    .flatMap(SkipTo::getIdentifier)
                    .ifPresent(label -> analysis.addResolvedLabel(label, label.getCanonicalValue()));

            for (SubsetDefinition subset : relation.getSubsets()) {
                analysis.addResolvedLabel(subset.getName(), subset.getName().getCanonicalValue());
                analysis.addSubsetLabels(
                        subset,
                        subset.getIdentifiers().stream()
                                .map(Identifier::getCanonicalValue)
                                .collect(Collectors.toSet()));
            }

            analysis.setUndefinedLabels(relation.getPattern(), patternRecognitionAnalysis.undefinedLabels());
            analysis.setRanges(patternRecognitionAnalysis.ranges());

            PatternRecognitionAnalyzer.validateNoPatternSearchMode(relation.getPatternSearchMode());
            PatternRecognitionAnalyzer.validatePatternExclusions(relation.getRowsPerMatch(), relation.getPattern());

            // Notes on potential name ambiguity between pattern labels and other identifiers:
            // Labels are allowed in expressions of MEASURES and DEFINE clauses. In those expressions, qualifying column names with table name is not allowed.
            // Theoretically, user might define pattern label "T" where input table name was "T". Then a dereference "T.column" would refer to:
            // - input table's column, if it was in PARTITION BY or ORDER BY clause,
            // - subset of rows matched with label "T", if it was in MEASURES or DEFINE clause.
            // There could be a check to catch such non-intuitive situation and produce a warning.
            // Similarly, it is possible to define pattern label with the same name as some input column. However, this causes no ambiguity, as labels can only
            // appear as column name's prefix, and column names in pattern recognition context cannot be dereferenced.

            // analyze expressions in MEASURES and DEFINE (with set of all labels passed as context)
            for (VariableDefinition variableDefinition : relation.getVariableDefinitions()) {
                Expression expression = variableDefinition.getExpression();
                ExpressionAnalysis expressionAnalysis = analyzePatternRecognitionExpression(expression, inputScope, patternRecognitionAnalysis.allLabels());
                analysis.recordSubqueries(relation, expressionAnalysis);
                analysis.addResolvedLabel(variableDefinition.getName(), variableDefinition.getName().getCanonicalValue());
                Type type = expressionAnalysis.getType(expression);
                if (!type.equals(BOOLEAN)) {
                    throw semanticException(TYPE_MISMATCH, expression, "Expression defining a label must be boolean (actual type: %s)", type);
                }
            }
            ImmutableMap.Builder<NodeRef<Node>, Type> measureTypesBuilder = ImmutableMap.builder();
            for (MeasureDefinition measureDefinition : relation.getMeasures()) {
                Expression expression = measureDefinition.getExpression();
                ExpressionAnalysis expressionAnalysis = analyzePatternRecognitionExpression(expression, inputScope, patternRecognitionAnalysis.allLabels());
                analysis.recordSubqueries(relation, expressionAnalysis);
                analysis.addResolvedLabel(measureDefinition.getName(), measureDefinition.getName().getCanonicalValue());
                measureTypesBuilder.put(NodeRef.of(expression), expressionAnalysis.getType(expression));
            }
            Map<NodeRef<Node>, Type> measureTypes = measureTypesBuilder.buildOrThrow();

            // create output scope
            // ONE ROW PER MATCH: PARTITION BY columns, then MEASURES columns in order of declaration
            // ALL ROWS PER MATCH: PARTITION BY columns, ORDER BY columns, MEASURES columns, then any remaining input table columns in order of declaration
            // Note: row pattern input table name should not be exposed on output
            PatternRecognitionRelation.RowsPerMatch rowsPerMatch = relation.getRowsPerMatch().orElse(ONE);
            boolean oneRowPerMatch = rowsPerMatch == PatternRecognitionRelation.RowsPerMatch.ONE ||
                    rowsPerMatch == PatternRecognitionRelation.RowsPerMatch.WINDOW;

            ImmutableSet.Builder<Field> inputFieldsOnOutputBuilder = ImmutableSet.builder();
            ImmutableList.Builder<Field> outputFieldsBuilder = ImmutableList.builder();

            for (Expression expression : relation.getPartitionBy()) {
                Field inputField = validateAndGetInputField(expression, inputScope);
                outputFieldsBuilder.add(unqualifiedVisible(inputField));
                inputFieldsOnOutputBuilder.add(inputField);
            }
            if (!oneRowPerMatch) {
                for (SortItem sortItem : getSortItemsFromOrderBy(relation.getOrderBy())) {
                    Field inputField = validateAndGetInputField(sortItem.getSortKey(), inputScope);
                    outputFieldsBuilder.add(unqualifiedVisible(inputField));
                    inputFieldsOnOutputBuilder.add(inputField); // might have duplicates (ORDER BY a ASC, a DESC)
                }
            }
            for (MeasureDefinition measureDefinition : relation.getMeasures()) {
                // a measure keeps its expression's derivations, as a select item does
                outputFieldsBuilder.add(Field.newUnqualified(
                                measureDefinition.getName().getValue(),
                                measureTypes.get(NodeRef.of(measureDefinition.getExpression())))
                        .rebuild()
                        .collation(analysis.getFieldCollation(measureDefinition.getExpression()))
                        .build());
            }
            if (!oneRowPerMatch) {
                Set<Field> inputFieldsOnOutput = inputFieldsOnOutputBuilder.build();
                for (Field inputField : inputScope.getRelationType().getAllFields()) {
                    if (!inputFieldsOnOutput.contains(inputField)) {
                        outputFieldsBuilder.add(unqualified(inputField));
                    }
                }
            }
            // pattern recognition output must have at least 1 column
            List<Field> outputFields = outputFieldsBuilder.build();
            if (outputFields.isEmpty()) {
                throw semanticException(TABLE_HAS_NO_COLUMNS, relation, "pattern recognition output table has no columns");
            }

            return createAndAssignScope(relation, scope, outputFields);
        }

        private Field validateAndGetInputField(Expression expression, Scope inputScope)
        {
            QualifiedName qualifiedName;
            if (expression instanceof Identifier identifier) {
                qualifiedName = QualifiedName.of(ImmutableList.of(identifier));
            }
            else if (expression instanceof DereferenceExpression dereferenceExpression) {
                qualifiedName = getQualifiedName(dereferenceExpression);
            }
            else {
                throw semanticException(INVALID_COLUMN_REFERENCE, expression, "Expected column reference. Actual: %s", expression);
            }
            Optional<ResolvedField> field = inputScope.tryResolveField(expression, qualifiedName);
            if (field.isEmpty() || !field.get().isLocal()) {
                throw semanticException(COLUMN_NOT_FOUND, expression, "Column %s is not present in the input relation", expression);
            }

            return field.get().getField();
        }

        private Field unqualifiedVisible(Field field)
        {
            return field.rebuild()
                    .relationAlias(Optional.empty())
                    .hidden(false)
                    .build();
        }

        private Field unqualified(Field field)
        {
            return field.rebuild()
                    .relationAlias(Optional.empty())
                    .build();
        }

        private ExpressionAnalysis analyzePatternRecognitionExpression(Expression expression, Scope scope, Set<String> labels)
        {
            List<Expression> nestedWindowExpressions = extractWindowExpressions(ImmutableList.of(expression));
            if (!nestedWindowExpressions.isEmpty()) {
                throw semanticException(NESTED_WINDOW, nestedWindowExpressions.getFirst(), "Cannot nest window functions or row pattern measures inside pattern recognition expressions");
            }

            return ExpressionAnalyzer.analyzePatternRecognitionExpression(
                    session,
                    plannerContext,
                    statementAnalyzerFactory,
                    accessControl,
                    scope,
                    analysis,
                    expression,
                    warningCollector,
                    labels);
        }

        private Scope visitAliasedRelation(AliasedRelation relation, Optional<Scope> scope)
        {
            analysis.setRelationName(relation, QualifiedName.of(ImmutableList.of(relation.getAlias())));
            analysis.addAliased(relation.getRelation());
            Scope relationScope = process(relation.getRelation(), scope);
            RelationType relationType = relationScope.getRelationType();

            // special-handle table function invocation
            if (relation.getRelation() instanceof TableFunctionInvocation function) {
                return createAndAssignScope(relation, scope, aliasTableFunctionInvocation(relation, relationType, function));
            }

            // todo this check should be inside of TupleDescriptor.withAlias, but the exception needs the node object
            if (relation.getColumnNames() != null) {
                int totalColumns = relationType.getVisibleFieldCount();
                if (totalColumns != relation.getColumnNames().size()) {
                    throw semanticException(MISMATCHED_COLUMN_ALIASES, relation, "Column alias list has %s entries but '%s' has %s columns available", relation.getColumnNames().size(), relation.getAlias(), totalColumns);
                }
            }

            List<String> aliases = null;
            Collection<Field> inputFields = relationType.getAllFields();
            if (relation.getColumnNames() != null) {
                aliases = relation.getColumnNames().stream()
                        .map(Identifier::getValue)
                        .collect(Collectors.toList());
                // hidden fields are not exposed when there are column aliases
                inputFields = relationType.getVisibleFields();
            }

            RelationType descriptor = relationType.withAlias(relation.getAlias().getValue(), aliases);

            checkArgument(inputFields.size() == descriptor.getAllFieldCount(),
                    "Expected %s fields, got %s",
                    descriptor.getAllFieldCount(),
                    inputFields.size());

            Streams.forEachPair(
                    descriptor.getAllFields().stream(),
                    inputFields.stream(),
                    (newField, field) -> analysis.addSourceColumns(newField, analysis.getSourceColumns(field)));

            return createAndAssignScope(relation, scope, descriptor);
        }

        // As described by the SQL standard ISO/IEC 9075-2, 7.6 <table reference>, p. 409
        private RelationType aliasTableFunctionInvocation(AliasedRelation relation, RelationType relationType, TableFunctionInvocation function)
        {
            TableFunctionInvocationAnalysis tableFunctionAnalysis = analysis.getTableFunctionAnalysis(function);
            int properColumnsCount = tableFunctionAnalysis.getProperColumnsCount();

            // check that relation alias is different from range variables of all table arguments
            tableFunctionAnalysis.getTableArgumentAnalyses().stream()
                    .map(TableArgumentAnalysis::getName)
                    .filter(Optional::isPresent)
                    .map(Optional::get)
                    .filter(name -> name.hasSuffix(QualifiedName.of(ImmutableList.of(relation.getAlias()))))
                    .findFirst()
                    .ifPresent(name -> {
                        throw semanticException(DUPLICATE_RANGE_VARIABLE, relation.getAlias(), "Relation alias: %s is a duplicate of input table name: %s", relation.getAlias(), name);
                    });

            // build the new relation type. the alias must be applied to the proper columns only,
            // and it must not shadow the range variables exposed by the table arguments
            ImmutableList.Builder<Field> fieldsBuilder = ImmutableList.builder();
            // first, put the table function's proper columns with alias
            if (relation.getColumnNames() != null) {
                // check that number of column aliases matches number of table function's proper columns
                if (properColumnsCount != relation.getColumnNames().size()) {
                    throw semanticException(MISMATCHED_COLUMN_ALIASES, relation, "Column alias list has %s entries but table function has %s proper columns", relation.getColumnNames().size(), properColumnsCount);
                }
                for (int i = 0; i < properColumnsCount; i++) {
                    // proper columns are not hidden, so we don't need to skip hidden fields
                    Field field = relationType.getFieldByIndex(i);
                    fieldsBuilder.add(Field.newQualified(
                            QualifiedName.of(ImmutableList.of(relation.getAlias())),
                            Optional.of(relation.getColumnNames().get(i).getCanonicalValue()), // although the canonical name is recorded, fields are resolved case-insensitive
                            field.getType(),
                            field.isHidden(),
                            field.getOriginTable(),
                            field.getOriginBranch(),
                            field.getOriginColumnName(),
                            field.isAliased()));
                }
            }
            else {
                for (int i = 0; i < properColumnsCount; i++) {
                    Field field = relationType.getFieldByIndex(i);
                    fieldsBuilder.add(Field.newQualified(
                            QualifiedName.of(ImmutableList.of(relation.getAlias())),
                            field.getName(),
                            field.getType(),
                            field.isHidden(),
                            field.getOriginTable(),
                            field.getOriginBranch(),
                            field.getOriginColumnName(),
                            field.isAliased()));
                }
            }

            // append remaining fields. They are not being aliased, so hidden fields are included
            for (int i = properColumnsCount; i < relationType.getAllFieldCount(); i++) {
                fieldsBuilder.add(relationType.getFieldByIndex(i));
            }

            List<Field> fields = fieldsBuilder.build();

            // check that there are no duplicate names within the table function's proper columns
            Set<String> names = new HashSet<>();
            fields.subList(0, properColumnsCount).stream()
                    .map(Field::getName)
                    .filter(Optional::isPresent)
                    .map(Optional::get)
                    // field names are resolved case-insensitive
                    .map(name -> name.toLowerCase(ENGLISH))
                    .forEach(name -> {
                        if (!names.add(name)) {
                            throw semanticException(DUPLICATE_COLUMN_NAME, relation.getRelation(), "Duplicate name of table function proper column: %s", name);
                        }
                    });

            return new RelationType(fields);
        }

        private Scope visitSampledRelation(SampledRelation relation, Optional<Scope> scope)
        {
            Expression samplePercentage = relation.getSamplePercentage();
            if (!NamesExtractor.extractNames(samplePercentage, analysis.getColumnReferences()).isEmpty()) {
                throw semanticException(EXPRESSION_NOT_CONSTANT, samplePercentage, "Sample percentage cannot contain column references");
            }

            Map<NodeRef<Expression>, Type> expressionTypes = ExpressionAnalyzer.analyzeExpressions(
                            session,
                            plannerContext,
                            statementAnalyzerFactory,
                            accessControl,
                            ImmutableList.of(samplePercentage),
                            analysis.getParameters(),
                            WarningCollector.NOOP,
                            analysis.getQueryType())
                    .getExpressionTypes();

            Type samplePercentageType = expressionTypes.get(NodeRef.of(samplePercentage));
            if (!typeCoercion.canCoerce(samplePercentageType, DOUBLE)) {
                throw semanticException(TYPE_MISMATCH, samplePercentage, "Sample percentage should be a numeric expression");
            }

            if (samplePercentageType == UNKNOWN) {
                throw semanticException(INVALID_ARGUMENTS, samplePercentage, "Sample percentage cannot be NULL");
            }

            Object samplePercentageObject = evaluateConstant(samplePercentage, samplePercentageType, analysis.getParameters(), plannerContext, session, accessControl);
            if (samplePercentageObject == null) {
                throw semanticException(INVALID_ARGUMENTS, samplePercentage, "Sample percentage cannot be NULL");
            }

            double samplePercentageValue = (double) coerce(samplePercentageType, samplePercentageObject, DOUBLE);
            if (samplePercentageValue < 0.0) {
                throw semanticException(NUMERIC_VALUE_OUT_OF_RANGE, samplePercentage, "Sample percentage must be greater than or equal to 0");
            }
            if ((samplePercentageValue > 100.0)) {
                throw semanticException(NUMERIC_VALUE_OUT_OF_RANGE, samplePercentage, "Sample percentage must be less than or equal to 100");
            }

            analysis.setSampleRatio(relation, samplePercentageValue / 100);
            Scope relationScope = process(relation.getRelation(), scope);

            // TABLESAMPLE cannot be applied to a polymorphic table function (SQL standard ISO/IEC 9075-2, 7.6 <table reference>, p. 409)
            // Note: the below method finds a table function immediately nested in SampledRelation, or aliased.
            // Potentially, a table function could be also nested with intervening PatternRecognitionRelation.
            // Such case is handled in visitPatternRecognitionRelation().
            validateNoNestedTableFunction(relation.getRelation(), "sample");

            return createAndAssignScope(relation, scope, relationScope.getRelationType());
        }

        private Scope visitPivot(Pivot relation, Optional<Scope> scope)
        {
            validatePivotShape(relation);

            // Analyze the input relation in the surrounding scope.
            Scope inputScope = process(relation.getInput(), scope);

            // Resolve pivot columns against the input scope. The grammar restricts the FOR
            // clause to qualifiedName, so a pivot column is a plain column reference: no
            // aggregates, window functions, or subqueries can appear here.
            for (Expression pivotColumn : relation.getPivotColumns()) {
                analyzeExpression(pivotColumn, inputScope);
            }

            // Resolve and validate IN values. A value identifies one output column, so it must be
            // constant: it cannot vary from input row to input row. The value must also be
            // comparable with the corresponding pivot column, i.e. the two types must share a
            // common supertype that itself supports equality. The comparison is built at planning
            // time at that supertype, matching plain '=' semantics.
            for (PivotValueGroup valueGroup : relation.getValueGroups()) {
                for (int i = 0; i < relation.getPivotColumns().size(); i++) {
                    Expression value = valueGroup.getValues().get(i);
                    analyzePivotValue(value, inputScope);
                    Expression pivotColumn = relation.getPivotColumns().get(i);
                    Type pivotColumnType = analysis.getType(pivotColumn);
                    Type valueType = analysis.getType(value);
                    // the value is compared with the column, under the collation determined from the two
                    CollationShape columnShape = expressionShape(pivotColumn, pivotColumnType);
                    CollationShape valueShape = expressionShape(value, valueType);
                    rejectCharUnderSessionCollation(value, ImmutableList.of(columnShape, valueShape), ImmutableList.of(pivotColumnType, valueType));
                    if (!isTrivialComparison(columnShape, pivotColumnType) || !isTrivialComparison(valueShape, valueType)) {
                        CollationShape determined;
                        try {
                            determined = CollationSemantics.determineShapes(ImmutableList.of(columnShape, valueShape), session.getCollation());
                        }
                        catch (CollationSemantics.CollationConflictException e) {
                            throw semanticException(COLLATION_MISMATCH, value, "Collations %s of pivot column and value conflict; use COLLATE to choose a collation", e.collations());
                        }
                        // the column is shared by every value group, each of which compares it under
                        // its own collation, so the column is relabeled per comparison, not coerced
                        Type relabeledColumn = CollationShapes.applyTo(pivotColumnType, determined, plannerContext.getTypeManager());
                        if (relabeledColumn != pivotColumnType) {
                            analysis.addPivotColumnComparisonType(value, relabeledColumn);
                            pivotColumnType = relabeledColumn;
                        }
                        Type relabeledValue = CollationShapes.applyTo(valueType, determined, plannerContext.getTypeManager());
                        if (relabeledValue != valueType) {
                            analysis.addCoercion(value, relabeledValue);
                            valueType = relabeledValue;
                        }
                    }
                    Optional<Type> commonSuperType = typeCoercion.getCommonSuperType(valueType, pivotColumnType);
                    if (commonSuperType.isEmpty() || !commonSuperType.get().isComparable()) {
                        throw semanticException(
                                TYPE_MISMATCH,
                                value,
                                "Pivot value of type %s is not comparable with pivot column type %s",
                                valueType,
                                pivotColumnType);
                    }
                }
            }

            // Resolve GROUP BY expressions against the input scope. PIVOT does not have a SELECT
            // list, so ordinal references and AUTO grouping are not meaningful here.
            GroupingSetAnalysis groupingSetAnalysis;
            boolean distinctGroupingSets;
            if (relation.getGroupBy().isPresent()) {
                groupingSetAnalysis = analyzeGroupingElements(relation, relation.getGroupBy().get(), inputScope, ImmutableList.of());
                distinctGroupingSets = relation.getGroupBy().get().isDistinct();
            }
            else {
                groupingSetAnalysis = new GroupingSetAnalysis(ImmutableList.of(), ImmutableList.of(), ImmutableList.of(), ImmutableList.of(), ImmutableList.of());
                analysis.setGroupingSets(relation, groupingSetAnalysis);
                distinctGroupingSets = false;
            }
            List<Expression> groupingExpressions = groupingSetAnalysis.getOriginalExpressions();

            // Analyze each aggregation slot expression (as written by the user) in the input scope.
            // A slot is an expression over aggregates: it must contain at least one aggregate, since
            // it is the aggregate that the pivot value scoping applies to. Window functions and
            // grouping operations are not aggregates and have no meaning in a slot.
            ImmutableList.Builder<Expression> slotExpressionsBuilder = ImmutableList.builder();
            for (PivotAggregation aggregation : relation.getAggregations()) {
                Expression slotExpression = aggregation.getExpression();
                verifyPivotSlotShape(slotExpression);
                analysis.recordSubqueries(relation, analyzeExpression(slotExpression, inputScope));
                slotExpressionsBuilder.add(slotExpression);
            }
            List<Expression> slotExpressions = slotExpressionsBuilder.build();

            // Verify that non-aggregate parts of slot expressions only reference grouping columns.
            AggregationAnalyzer.verifySourceAggregations(
                    groupingExpressions,
                    inputScope,
                    slotExpressions,
                    session,
                    plannerContext,
                    accessControl,
                    analysis);

            // Collect the aggregate function calls inside the slot expressions for the planner.
            List<FunctionCall> aggregates = extractAggregateFunctions(slotExpressions, session, functionResolver, accessControl);

            // Compute output column metadata. The order matches the planner's iteration:
            // for each value group, for each aggregation slot.
            // Output column names need not be unique, matching a SELECT list: two value groups or
            // aggregations may produce the same name. Referencing such a name later is ambiguous,
            // but selecting all columns is not.
            ImmutableList.Builder<PivotOutputColumn> outputColumns = ImmutableList.builder();
            for (PivotValueGroup valueGroup : relation.getValueGroups()) {
                for (PivotAggregation aggregation : relation.getAggregations()) {
                    String columnName = pivotColumnName(valueGroup, aggregation);
                    outputColumns.add(new PivotOutputColumn(columnName, analysis.getType(aggregation.getExpression())));
                }
            }
            List<PivotOutputColumn> pivotOutputColumns = outputColumns.build();

            // Build output Field list: grouping expressions, then pivot output columns.
            ImmutableList.Builder<Field> outputFields = ImmutableList.builder();
            // the columns keep their expressions' derivations, as select items do
            for (Expression groupingExpression : groupingExpressions) {
                outputFields.add(Field.newUnqualified(deriveColumnName(groupingExpression), analysis.getType(groupingExpression))
                        .rebuild()
                        .collation(analysis.getFieldCollation(groupingExpression))
                        .build());
            }
            int column = 0;
            for (PivotValueGroup _ : relation.getValueGroups()) {
                for (PivotAggregation aggregation : relation.getAggregations()) {
                    PivotOutputColumn outputColumn = pivotOutputColumns.get(column++);
                    outputFields.add(Field.newUnqualified(outputColumn.name(), outputColumn.type())
                            .rebuild()
                            .collation(analysis.getFieldCollation(aggregation.getExpression()))
                            .build());
                }
            }

            analysis.registerPivotAnalysis(
                    relation,
                    new PivotAnalysis(groupingSetAnalysis, distinctGroupingSets, pivotOutputColumns, aggregates));

            return createAndAssignScope(relation, scope, outputFields.build());
        }

        private void validatePivotShape(Pivot relation)
        {
            int pivotColumnArity = relation.getPivotColumns().size();
            for (PivotValueGroup valueGroup : relation.getValueGroups()) {
                if (valueGroup.getValues().size() != pivotColumnArity) {
                    throw semanticException(
                            INVALID_ARGUMENTS,
                            valueGroup,
                            "Number of pivot values (%s) does not match number of pivot columns (%s)",
                            valueGroup.getValues().size(),
                            pivotColumnArity);
                }
            }

            if (relation.getAggregations().size() > 1) {
                for (PivotAggregation aggregation : relation.getAggregations()) {
                    if (aggregation.getAlias().isEmpty()) {
                        throw semanticException(
                                MISSING_COLUMN_ALIASES,
                                aggregation,
                                "PIVOT with multiple aggregations requires an alias on each aggregation");
                    }
                }
            }
        }

        // the shape of an analyzed expression's strings: its recorded derivations, or the implicit ones of its type
        private CollationShape expressionShape(Expression expression, Type type)
        {
            return analysis.getFieldCollation(expression)
                    .orElseGet(() -> CollationShapes.implicit(type));
        }

        private void analyzePivotValue(Expression value, Scope inputScope)
        {
            verifyNoAggregateWindowOrGroupingFunctions(session, functionResolver, accessControl, value, "PIVOT IN clause");

            // An IN value names one output column, so it must be constant: the same value for every
            // input row. As ExpressionAnalyzer.createConstantAnalyzer defines constant, that rules
            // out subqueries, column references, and non-deterministic functions.
            List<SubqueryExpression> subqueries = extractExpressions(ImmutableList.of(value), SubqueryExpression.class);
            if (!subqueries.isEmpty()) {
                throw semanticException(
                        EXPRESSION_NOT_CONSTANT,
                        subqueries.getFirst(),
                        "PIVOT IN clause must be constant and cannot contain a subquery");
            }

            analyzeExpression(value, inputScope);

            // Reject genuine column references, which analysis marks with lambda and dereference
            // scoping applied — so a lambda argument that shadows an input column is not one.
            List<Expression> columnReferences = extractExpressions(ImmutableList.of(value), Expression.class).stream()
                    .filter(analysis::isColumnReference)
                    .collect(toImmutableList());
            if (!columnReferences.isEmpty()) {
                throw semanticException(
                        EXPRESSION_NOT_CONSTANT,
                        columnReferences.getFirst(),
                        "PIVOT IN clause must be constant and cannot reference a column: %s",
                        columnReferences.getFirst());
            }

            if (!isDeterministic(value, this::getResolvedFunction)) {
                throw semanticException(
                        EXPRESSION_NOT_CONSTANT,
                        value,
                        "PIVOT IN clause must be constant and cannot be non-deterministic: %s",
                        value);
            }
        }

        private void verifyPivotSlotShape(Expression slotExpression)
        {
            List<Expression> windowExpressions = extractWindowExpressions(ImmutableList.of(slotExpression), session, functionResolver, accessControl);
            if (!windowExpressions.isEmpty()) {
                throw semanticException(
                        NESTED_WINDOW,
                        windowExpressions.getFirst(),
                        "PIVOT expression cannot contain window functions or row pattern measures: %s",
                        windowExpressions.getFirst());
            }

            List<GroupingOperation> groupingOperations = extractExpressions(ImmutableList.of(slotExpression), GroupingOperation.class);
            if (!groupingOperations.isEmpty()) {
                throw semanticException(
                        NOT_SUPPORTED,
                        groupingOperations.getFirst(),
                        "PIVOT expression cannot contain grouping operations: %s",
                        groupingOperations.getFirst());
            }

            List<FunctionCall> aggregates = extractAggregateFunctions(ImmutableList.of(slotExpression), session, functionResolver, accessControl);
            if (aggregates.isEmpty()) {
                throw semanticException(
                        EXPRESSION_NOT_AGGREGATE,
                        slotExpression,
                        "PIVOT expression must contain an aggregate function: %s",
                        slotExpression);
            }

            // A subquery outside the aggregate calls would have to be planned per value group,
            // which PIVOT does not do yet. A subquery anywhere inside an aggregate call — its
            // arguments, FILTER, or ORDER BY — is fine: it is planned once, with the other
            // aggregation inputs.
            Set<NodeRef<SubqueryExpression>> aggregateSubqueries = extractExpressions(aggregates, SubqueryExpression.class).stream()
                    .map(NodeRef::of)
                    .collect(toImmutableSet());
            extractExpressions(ImmutableList.of(slotExpression), SubqueryExpression.class).stream()
                    .filter(subquery -> !aggregateSubqueries.contains(NodeRef.of(subquery)))
                    .findFirst()
                    .ifPresent(subquery -> {
                        throw semanticException(
                                NOT_SUPPORTED,
                                subquery,
                                "PIVOT expression cannot contain a subquery outside an aggregate function: %s",
                                subquery);
                    });
        }

        private static String pivotColumnName(PivotValueGroup valueGroup, PivotAggregation aggregation)
        {
            String valueName = valueGroup.getAlias()
                    .map(Identifier::getCanonicalValue)
                    .orElseGet(() -> valueGroup.getValues().stream()
                            .map(ExpressionFormatter::formatExpression)
                            .collect(Collectors.joining("_")));
            String aggregationName = aggregation.getAlias().map(Identifier::getCanonicalValue).orElse("");
            return aggregationName.isEmpty() ? valueName : valueName + "_" + aggregationName;
        }

        private static Optional<String> deriveColumnName(Expression expression)
        {
            if (expression instanceof Identifier identifier) {
                return Optional.of(identifier.getCanonicalValue());
            }
            if (expression instanceof DereferenceExpression dereference) {
                return Optional.of(dereference.getField().orElseThrow().getCanonicalValue());
            }
            return Optional.empty();
        }

        // this method should run after the `base` relation is processed, so that it is
        // determined whether the table function is polymorphic
        private void validateNoNestedTableFunction(Relation base, String context)
        {
            TableFunctionInvocation tableFunctionInvocation = null;
            if (base instanceof TableFunctionInvocation invocation) {
                tableFunctionInvocation = invocation;
            }
            else if (base instanceof AliasedRelation aliasedRelation &&
                    aliasedRelation.getRelation() instanceof TableFunctionInvocation invocation) {
                tableFunctionInvocation = invocation;
            }
            if (tableFunctionInvocation != null && analysis.isPolymorphicTableFunction(tableFunctionInvocation)) {
                throw semanticException(INVALID_TABLE_FUNCTION_INVOCATION, base, "Cannot apply %s to polymorphic table function invocation", context);
            }
        }

        private Scope visitTableSubquery(TableSubquery node, Optional<Scope> scope)
        {
            StatementAnalyzer analyzer = statementAnalyzerFactory.createStatementAnalyzer(analysis, session, warningCollector, CorrelationSupport.ALLOWED);
            Scope queryScope = analyzer.analyze(node.getQuery(), scope.orElseThrow());
            return createAndAssignScope(node, scope, queryScope.getRelationType());
        }

        private Scope visitQuerySpecification(QuerySpecification node, Optional<Scope> scope)
        {
            // TODO: extract candidate names from SELECT, WHERE, HAVING, GROUP BY and ORDER BY expressions
            // to pass down to analyzeFrom

            Scope sourceScope = analyzeFrom(node, scope);

            analyzeWindowDefinitions(node, sourceScope);
            resolveFunctionCallAndMeasureWindows(node);

            node.getWhere().ifPresent(where -> analyzeWhere(node, sourceScope, where));

            List<Expression> outputExpressions = analyzeSelect(node, sourceScope);
            GroupingSetAnalysis groupByAnalysis = analyzeGroupBy(node, sourceScope, outputExpressions);
            analyzeHaving(node, sourceScope);

            Scope outputScope = computeAndAssignOutputScope(node, scope, sourceScope);

            List<Expression> orderByExpressions = ImmutableList.of();
            Optional<Scope> orderByScope = Optional.empty();
            if (node.getOrderBy().isPresent()) {
                OrderBy orderBy = node.getOrderBy().get();
                orderByScope = Optional.of(computeAndAssignOrderByScope(orderBy, sourceScope, outputScope));

                orderByExpressions = analyzeOrderBy(node, orderBy.getSortItems(), orderByScope.get());

                if ((sourceScope.getOuterQueryParent().isPresent() || !isTopLevel) && node.getLimit().isEmpty() && node.getOffset().isEmpty()) {
                    // not the root scope and ORDER BY is ineffective
                    analysis.markRedundantOrderBy(orderBy);
                    warningCollector.add(new TrinoWarning(REDUNDANT_ORDER_BY, "ORDER BY in subquery may have no effect"));
                }
            }
            analysis.setOrderByExpressions(node, orderByExpressions);

            if (node.getOffset().isPresent()) {
                analyzeOffset(node.getOffset().get(), outputScope);
            }

            if (node.getLimit().isPresent()) {
                boolean requiresOrderBy = analyzeLimit(node.getLimit().get(), outputScope);
                if (requiresOrderBy && node.getOrderBy().isEmpty()) {
                    throw semanticException(MISSING_ORDER_BY, node.getLimit().get(), "FETCH FIRST WITH TIES clause requires ORDER BY");
                }
            }

            List<Expression> sourceExpressions = new ArrayList<>();
            analysis.getSelectExpressions(node).stream()
                    .map(SelectExpression::getExpression)
                    .forEach(sourceExpressions::add);
            node.getHaving().ifPresent(sourceExpressions::add);
            for (WindowDefinition windowDefinition : node.getWindows()) {
                WindowSpecification window = windowDefinition.getWindow();
                sourceExpressions.addAll(window.getPartitionBy());
                getSortItemsFromOrderBy(window.getOrderBy()).stream()
                        .map(SortItem::getSortKey)
                        .forEach(sourceExpressions::add);
                if (window.getFrame().isPresent()) {
                    WindowFrame frame = window.getFrame().get();
                    frame.getStart().getValue()
                            .ifPresent(sourceExpressions::add);
                    frame.getEnd()
                            .flatMap(FrameBound::getValue)
                            .ifPresent(sourceExpressions::add);
                    frame.getMeasures().stream()
                            .map(MeasureDefinition::getExpression)
                            .forEach(sourceExpressions::add);
                    frame.getVariableDefinitions().stream()
                            .map(VariableDefinition::getExpression)
                            .forEach(sourceExpressions::add);
                }
            }

            analyzeGroupingOperations(node, sourceExpressions, orderByExpressions);
            analyzeAggregations(node, sourceScope, orderByScope, groupByAnalysis, sourceExpressions, orderByExpressions);
            analyzeWindowFunctionsAndMeasures(node, outputExpressions, orderByExpressions);

            if (analysis.isAggregation(node) && node.getOrderBy().isPresent()) {
                ImmutableList.Builder<Expression> aggregates = ImmutableList.<Expression>builder()
                        .addAll(groupByAnalysis.getOriginalExpressions())
                        .addAll(extractAggregateFunctions(orderByExpressions, session, functionResolver, accessControl))
                        .addAll(extractExpressions(orderByExpressions, GroupingOperation.class));

                analysis.setOrderByAggregates(node.getOrderBy().get(), aggregates.build());
            }

            if (node.getOrderBy().isPresent() && node.getSelect().isDistinct()) {
                verifySelectDistinct(node, orderByExpressions, outputExpressions, sourceScope, orderByScope.orElseThrow());
            }

            return outputScope;
        }

        private Scope visitSetOperation(SetOperation node, Optional<Scope> scope)
        {
            checkState(node.getRelations().size() >= 2);

            List<Relation> relations = node.getRelations();

            List<RelationType> childrenTypes = new ArrayList<>();
            if (node.getCorresponding().isPresent()) {
                checkState(relations.size() == 2, "CORRESPONDING requires 2 relations");

                Corresponding corresponding = node.getCorresponding().get();
                if (!corresponding.getColumns().isEmpty()) {
                    throw semanticException(NOT_SUPPORTED, node, "CORRESPONDING with columns is unsupported");
                }

                RelationType leftRelation = process(relations.getFirst(), scope).getRelationType().withOnlyVisibleFields();
                RelationType rightRelation = process(relations.getLast(), scope).getRelationType().withOnlyVisibleFields();

                Map<String, Integer> leftFieldsByName = buildNameToIndex(node, leftRelation);
                Map<String, Integer> rightFieldsByName = buildNameToIndex(node, rightRelation);

                List<String> correspondingColumns = leftFieldsByName.keySet().stream()
                        .filter(rightFieldsByName::containsKey)
                        .collect(toImmutableList());

                if (correspondingColumns.isEmpty()) {
                    throw semanticException(MISMATCHED_COLUMN_ALIASES, node, "No corresponding columns");
                }

                ImmutableList.Builder<Integer> leftColumnIndexes = ImmutableList.builderWithExpectedSize(correspondingColumns.size());
                ImmutableList.Builder<Integer> rightColumnIndexes = ImmutableList.builderWithExpectedSize(correspondingColumns.size());
                ImmutableList.Builder<Field> leftRequiredFields = ImmutableList.builderWithExpectedSize(correspondingColumns.size());
                ImmutableList.Builder<Field> rightRequiredFields = ImmutableList.builderWithExpectedSize(correspondingColumns.size());
                for (String correspondingColumn : correspondingColumns) {
                    int leftFieldIndex = leftFieldsByName.get(correspondingColumn);
                    int rightFieldIndex = rightFieldsByName.get(correspondingColumn);
                    leftColumnIndexes.add(leftFieldIndex);
                    rightColumnIndexes.add(rightFieldIndex);
                    leftRequiredFields.add(leftRelation.getFieldByIndex(leftFieldIndex));
                    rightRequiredFields.add(rightRelation.getFieldByIndex(rightFieldIndex));
                }

                analysis.setCorrespondingAnalysis(node.getRelations().getFirst(), new CorrespondingAnalysis(leftColumnIndexes.build(), leftRequiredFields.build()));
                analysis.setCorrespondingAnalysis(node.getRelations().getLast(), new CorrespondingAnalysis(rightColumnIndexes.build(), rightRequiredFields.build()));

                childrenTypes.add(new RelationType(leftRequiredFields.build()).withOnlyVisibleFields());
                childrenTypes.add(new RelationType(rightRequiredFields.build()).withOnlyVisibleFields());
            }
            else {
                childrenTypes.add(process(relations.getFirst(), scope).getRelationType().withOnlyVisibleFields());
                childrenTypes.add(process(relations.getLast(), scope).getRelationType().withOnlyVisibleFields());
            }

            String setOperationName = node.getClass().getSimpleName().toUpperCase(ENGLISH);
            List<Optional<CollationShape>> outputCollations = combineFieldCollations(node, childrenTypes);
            Type[] outputFieldTypes = childrenTypes.get(0).getVisibleFields().stream()
                    .map(Field::getType)
                    .toArray(Type[]::new);
            for (int i = 0; i < outputFieldTypes.length && i < outputCollations.size(); i++) {
                outputFieldTypes[i] = withCollation(outputFieldTypes[i], outputCollations.get(i));
            }
            for (RelationType relationType : childrenTypes) {
                int outputFieldSize = outputFieldTypes.length;
                int descFieldSize = relationType.getVisibleFields().size();
                if (outputFieldSize != descFieldSize) {
                    throw semanticException(
                            TYPE_MISMATCH,
                            node,
                            "%s query has different number of fields: %d, %d",
                            setOperationName,
                            outputFieldSize,
                            descFieldSize);
                }
                for (int i = 0; i < descFieldSize; i++) {
                    Type descFieldType = withCollation(relationType.getFieldByIndex(i).getType(), outputCollations.get(i));
                    Optional<Type> commonSuperType = typeCoercion.getCommonSuperType(outputFieldTypes[i], descFieldType);
                    if (commonSuperType.isEmpty()) {
                        throw semanticException(
                                TYPE_MISMATCH,
                                node,
                                "column %d in %s query has incompatible types: %s, %s",
                                i + 1,
                                setOperationName,
                                outputFieldTypes[i].getDisplayName(),
                                descFieldType.getDisplayName());
                    }
                    outputFieldTypes[i] = commonSuperType.get();
                }
            }

            if ((node instanceof Intersect || node instanceof Except || (node instanceof Union && node.isDistinct())) && session.getCollation().isPresent()) {
                // the columns are compared under the SQL-session collation, which takes precedence
                // over their implicit and coercible collations (ISO/IEC 9075-2 9.15 SR 4), while the
                // output columns keep their combined collations
                List<Type> comparisonTypes = new ArrayList<>();
                for (int i = 0; i < outputFieldTypes.length; i++) {
                    List<CollationShape> operands = new ArrayList<>();
                    List<Type> operandTypes = new ArrayList<>();
                    for (RelationType relationType : childrenTypes) {
                        Field field = relationType.getFieldByIndex(i);
                        operands.add(field.getCollation().orElseGet(() -> CollationShapes.implicit(field.getType())));
                        operandTypes.add(field.getType());
                    }
                    rejectCharUnderSessionCollation(node, operands, operandTypes);
                    CollationShape determined;
                    try {
                        determined = CollationSemantics.determineShapes(operands, session.getCollation());
                    }
                    catch (CollationSemantics.CollationConflictException e) {
                        throw semanticException(
                                COLLATION_MISMATCH,
                                node,
                                "Collations %s of column %d conflict in %s%s; use COLLATE to choose a collation",
                                e.collations(),
                                i + 1,
                                setOperationName,
                                node instanceof Union ? " DISTINCT" : "");
                    }
                    comparisonTypes.add(CollationShapes.applyTo(outputFieldTypes[i], determined, plannerContext.getTypeManager()));
                }
                if (!comparisonTypes.equals(ImmutableList.copyOf(outputFieldTypes))) {
                    analysis.setSetOperationComparisonTypes(node, comparisonTypes);
                }
            }
            else if (node instanceof Intersect || node instanceof Except || (node instanceof Union && node.isDistinct())) {
                for (int i = 0; i < outputCollations.size(); i++) {
                    Optional<Collated> none = outputCollations.get(i).flatMap(CollationShape::firstNone);
                    if (none.isPresent()) {
                        throw semanticException(
                                COLLATION_MISMATCH,
                                node,
                                "Collations %s of column %d conflict in %s%s; use COLLATE to choose a collation",
                                none.get().conflicting(),
                                i + 1,
                                setOperationName,
                                node instanceof Union ? " DISTINCT" : "");
                    }
                }
            }
            if (node instanceof Intersect || node instanceof Except || (node instanceof Union && node.isDistinct())) {
                for (Type type : outputFieldTypes) {
                    if (!type.isComparable()) {
                        throw semanticException(
                                TYPE_MISMATCH,
                                node,
                                "Type %s is not comparable and therefore cannot be used in %s%s",
                                type,
                                setOperationName,
                                node instanceof Union ? " DISTINCT" : "");
                    }
                }
            }

            Field[] outputDescriptorFields = new Field[outputFieldTypes.length];
            RelationType firstDescriptor = childrenTypes.getFirst();
            for (int i = 0; i < outputFieldTypes.length; i++) {
                Field oldField = firstDescriptor.getFieldByIndex(i);
                outputDescriptorFields[i] = oldField.rebuild()
                        .type(outputFieldTypes[i])
                        .collation(fieldCollation(outputCollations.get(i), outputFieldTypes[i]))
                        .build();

                int index = i; // Variable used in Lambda should be final
                analysis.addSourceColumns(
                        outputDescriptorFields[index],
                        childrenTypes.stream()
                                .map(relationType -> relationType.getFieldByIndex(index))
                                .flatMap(field -> analysis.getSourceColumns(field).stream())
                                .collect(toImmutableSet()));
            }

            for (int i = 0; i < relations.size(); i++) {
                Relation relation = relations.get(i);
                RelationType relationType = childrenTypes.get(i);
                for (int j = 0; j < relationType.getVisibleFields().size(); j++) {
                    Type outputFieldType = outputFieldTypes[j];
                    Type descFieldType = relationType.getFieldByIndex(j).getType();
                    if (!outputFieldType.equals(descFieldType)) {
                        analysis.addRelationCoercion(relation, outputFieldTypes);
                        break;
                    }
                }
            }
            return createAndAssignScope(node, scope, outputDescriptorFields);
        }

        /// Combines the collations of the strings in corresponding columns of relations, per the
        /// result of data type combinations. A field without a recorded shape has the implicit
        /// collations of its type. Empty for columns whose strings need no relabeling.
        private List<Optional<CollationShape>> combineFieldCollations(Node node, List<RelationType> relations)
        {
            int columns = relations.getFirst().getVisibleFields().size();
            if (relations.stream().anyMatch(relation -> relation.getVisibleFields().size() != columns)) {
                // mismatched widths are reported by the caller
                return nCopies(columns, Optional.empty());
            }
            ImmutableList.Builder<Optional<CollationShape>> collations = ImmutableList.builder();
            for (int i = 0; i < columns; i++) {
                List<CollationShape> operands = new ArrayList<>();
                List<Type> types = new ArrayList<>();
                for (RelationType relation : relations) {
                    Field field = relation.getFieldByIndex(i);
                    operands.add(field.getCollation().orElseGet(() -> CollationShapes.implicit(field.getType())));
                    types.add(field.getType());
                }
                collations.add(combineColumn(node, operands, types));
            }
            return collations.build();
        }

        private Optional<CollationShape> combineColumn(Node node, List<CollationShape> operands, List<Type> types)
        {
            boolean trivial = true;
            for (int i = 0; i < operands.size(); i++) {
                trivial &= CollationShapes.isTrivial(operands.get(i), types.get(i)) && !hasCoercibleString(operands.get(i));
            }
            if (trivial) {
                return Optional.empty();
            }
            try {
                CollationShape combined = CollationSemantics.combineShapes(operands);
                return combined == CollationShape.Opaque.OPAQUE ? Optional.empty() : Optional.of(combined);
            }
            catch (CollationSemantics.CollationConflictException e) {
                throw semanticException(COLLATION_MISMATCH, node, "Explicit collations %s conflict", e.collations());
            }
        }

        private static boolean hasCoercibleString(CollationShape shape)
        {
            return switch (shape) {
                case CollationShape.Leaf(Collated collated) -> collated.derivation() == Derivation.COERCIBLE;
                case CollationShape.ArrayShape(CollationShape element) -> hasCoercibleString(element);
                case CollationShape.MapShape(CollationShape key, CollationShape value) -> hasCoercibleString(key) || hasCoercibleString(value);
                case CollationShape.RowShape(List<CollationShape> fields) -> fields.stream().anyMatch(Visitor::hasCoercibleString);
                case CollationShape.Opaque _ -> false;
            };
        }

        private Type withCollation(Type type, Optional<CollationShape> shape)
        {
            return shape.map(value -> CollationShapes.applyTo(type, value, plannerContext.getTypeManager())).orElse(type);
        }

        // the shape a relation field records: the combined derivations of its strings, including an
        // explicit one, which a reference to the column makes implicit; a field whose strings all
        // have the implicit collations of its type records nothing
        private static Optional<CollationShape> fieldCollation(Optional<CollationShape> shape, Type type)
        {
            return shape.filter(value -> !value.equals(CollationShapes.implicit(type)));
        }

        private static Map<String, Integer> buildNameToIndex(SetOperation node, RelationType relationType)
        {
            Map<String, Integer> nameToIndex = new LinkedHashMap<>();
            for (int i = 0; i < relationType.getAllFieldCount(); i++) {
                Field field = relationType.getFieldByIndex(i);
                String name = field.getName()
                        .orElseThrow(() -> semanticException(MISSING_COLUMN_NAME, node, "Anonymous columns are not allowed in set operations with CORRESPONDING"))
                        // TODO https://github.com/trinodb/trino/issues/17 Add support for case sensitive identifiers
                        .toLowerCase(ENGLISH);
                if (nameToIndex.put(name, i) != null) {
                    throw semanticException(AMBIGUOUS_NAME, node, "Duplicate columns found when using CORRESPONDING in set operations: %s", name);
                }
            }
            return ImmutableMap.copyOf(nameToIndex);
        }

        private Scope visitJoin(Join node, Optional<Scope> scope)
        {
            JoinCriteria criteria = node.getCriteria().orElse(null);
            if (criteria instanceof NaturalJoin) {
                throw semanticException(NOT_SUPPORTED, node, "Natural join not supported");
            }

            Scope left = process(node.getLeft(), scope);
            Scope right = process(node.getRight(), isLateralRelation(node.getRight()) ? Optional.of(left) : scope);

            if (isLateralRelation(node.getRight())) {
                if (node.getType() == RIGHT || node.getType() == FULL) {
                    Stream<Expression> leftScopeReferences = getReferencesToScope(node.getRight(), analysis, left);
                    leftScopeReferences.findFirst().ifPresent(reference -> {
                        throw semanticException(INVALID_COLUMN_REFERENCE, reference, "LATERAL reference not allowed in %s JOIN", node.getType().name());
                    });
                }
                if (isUnnestRelation(node.getRight())) {
                    if (criteria != null && !isJoinOnTrue(criteria)) {
                        throw semanticException(
                                NOT_SUPPORTED,
                                getJoinErrorLocation(node, criteria),
                                "%s JOIN involving UNNEST is only supported with condition ON TRUE",
                                node.getType().name());
                    }
                }
                else if (isJsonTable(node.getRight())) {
                    if (criteria != null && !isJoinOnTrue(criteria)) {
                        throw semanticException(
                                NOT_SUPPORTED,
                                getJoinErrorLocation(node, criteria),
                                "%s JOIN involving JSON_TABLE is only supported with condition ON TRUE",
                                node.getType().name());
                    }
                }
                else if (isNearestRelation(node.getRight())) {
                    if (criteria instanceof JoinUsing) {
                        throw semanticException(NOT_SUPPORTED, node, "JOIN USING involving NEAREST is not supported");
                    }
                    if ((node.getType() == Join.Type.INNER || node.getType() == LEFT) && !isJoinOnTrue(criteria)) {
                        throw semanticException(
                                NOT_SUPPORTED,
                                getJoinErrorLocation(node, criteria),
                                "%s JOIN involving NEAREST is only supported with condition ON TRUE",
                                node.getType().name());
                    }
                    if (node.getType() != Join.Type.CROSS && node.getType() != Join.Type.IMPLICIT && node.getType() != Join.Type.INNER && node.getType() != LEFT) {
                        throw semanticException(NOT_SUPPORTED, node, "%s JOIN involving NEAREST is not supported", node.getType().name());
                    }
                }
                else if (node.getType() == FULL) {
                    if (!isJoinOnTrue(criteria)) {
                        throw semanticException(
                                NOT_SUPPORTED,
                                getJoinErrorLocation(node, criteria),
                                "FULL JOIN involving LATERAL relation is only supported with condition ON TRUE");
                    }
                }
            }

            if (criteria instanceof JoinUsing joinUsing) {
                return analyzeJoinUsing(node, joinUsing.getColumns(), scope, left, right);
            }

            Scope output = createAndAssignScope(node, scope, left.getRelationType().joinWith(right.getRelationType()));

            if (node.getType() == Join.Type.CROSS || node.getType() == Join.Type.IMPLICIT) {
                return output;
            }
            if (criteria instanceof JoinOn joinOn) {
                Expression expression = joinOn.getExpression();
                verifyNoAggregateWindowOrGroupingFunctions(session, functionResolver, accessControl, expression, "JOIN clause");

                // Need to register coercions in case when join criteria requires coercion (e.g. join on char(1) = char(2))
                // Correlations are only currently support in the join criteria for INNER joins
                ExpressionAnalysis expressionAnalysis = analyzeExpression(expression, output, node.getType() == INNER ? CorrelationSupport.ALLOWED : CorrelationSupport.DISALLOWED);
                Type clauseType = expressionAnalysis.getType(expression);
                if (!clauseType.equals(BOOLEAN)) {
                    if (!clauseType.equals(UNKNOWN)) {
                        throw semanticException(TYPE_MISMATCH, expression, "JOIN ON clause must evaluate to a boolean: actual type %s", clauseType);
                    }
                    // coerce expression to boolean
                    analysis.addCoercion(expression, BOOLEAN);
                }

                analysis.recordSubqueries(node, expressionAnalysis);
                analysis.setJoinCriteria(node, expression);
            }
            else {
                throw new UnsupportedOperationException("Unsupported join criteria: " + criteria.getClass().getName());
            }

            return output;
        }

        private Scope visitUpdate(Update update, Optional<Scope> scope)
        {
            Table table = update.getTable();
            QualifiedObjectName originalName = createQualifiedObjectName(session, table, table.getName());
            if (metadata.isMaterializedView(session, originalName)) {
                throw semanticException(NOT_SUPPORTED, update, "Updating materialized views is not supported");
            }
            if (metadata.isView(session, originalName)) {
                throw semanticException(NOT_SUPPORTED, update, "Updating views is not supported");
            }

            analysis.setUpdateType("UPDATE");

            Optional<TableVersion> endVersion = Optional.empty();
            if (update.getTable().getBranch().isPresent()) {
                String branch = update.getTable().getBranch().get().getValue();
                if (!metadata.branchExists(session, originalName, branch)) {
                    throw semanticException(BRANCH_NOT_FOUND, update, "Branch '%s' does not exist", branch);
                }
                endVersion = Optional.of(toTableVersion(branch));
            }
            RedirectionAwareTableHandle redirection = metadata.getRedirectionAwareTableHandle(session, originalName, Optional.empty(), endVersion);
            QualifiedObjectName tableName;
            if (redirection.redirectedTableName().isPresent()) {
                if (update.getTable().getBranch().isPresent()) {
                    throw semanticException(NOT_SUPPORTED, update, "Updating a branch of a redirected table is not supported");
                }
                tableName = redirection.redirectedTableName().get();
            }
            else {
                tableName = originalName;
            }
            TableHandle handle = redirection.tableHandle()
                    .orElseThrow(() -> semanticException(TABLE_NOT_FOUND, table, "Table '%s' does not exist", tableName));

            TableSchema tableSchema = metadata.getTableSchema(session, handle);

            List<ColumnSchema> allColumns = tableSchema.columns();
            Map<String, ColumnSchema> columns = allColumns.stream()
                    .collect(toImmutableMap(ColumnSchema::getName, Function.identity()));

            for (UpdateAssignment assignment : update.getAssignments()) {
                String columnName = assignment.getName().getValue().toLowerCase(ENGLISH);
                if (!columns.containsKey(columnName)) {
                    throw semanticException(COLUMN_NOT_FOUND, assignment.getName(), "The UPDATE SET target column %s doesn't exist", columnName);
                }
            }

            Set<String> assignmentTargets = update.getAssignments().stream()
                    .map(assignment -> assignment.getName().getValue().toLowerCase(ENGLISH))
                    .collect(toImmutableSet());
            accessControl.checkCanUpdateTableColumns(session.toSecurityContext(), tableName, update.getTable().getBranch().map(Identifier::getValue), assignmentTargets);

            if (!accessControl.getRowFilters(session.toSecurityContext(), tableName).isEmpty()) {
                throw semanticException(NOT_SUPPORTED, update, "Updating a table with a row filter is not supported");
            }

            // TODO: how to deal with connectors that need to see the pre-image of rows to perform the update without
            //       flowing that data through the masking logic
            if (!accessControl.getColumnMasks(session.toSecurityContext(), tableName, tableSchema.columns()).isEmpty()) {
                throw semanticException(NOT_SUPPORTED, update, "Updating a table with column masks is not supported");
            }

            List<ColumnSchema> updatedColumnSchemas = allColumns.stream()
                    .filter(column -> assignmentTargets.contains(column.getName()))
                    .collect(toImmutableList());

            Map<String, ColumnHandle> allColumnHandles = metadata.getColumnHandles(session, handle);
            List<ColumnHandle> updatedColumnHandles = updatedColumnSchemas.stream()
                    .map(columnSchema -> allColumnHandles.get(columnSchema.getName()))
                    .collect(toImmutableList());

            // Analyzer checks for select permissions but UPDATE has a separate permission, so disable access checks
            StatementAnalyzer analyzer = statementAnalyzerFactory
                    .withSpecializedAccessControl(new AllowAllAccessControl())
                    .createStatementAnalyzer(analysis, session, warningCollector, CorrelationSupport.ALLOWED);

            Scope tableScope = analyzer.analyzeForUpdate(table, scope, UpdateKind.UPDATE);
            update.getWhere().ifPresent(where -> analyzeWhere(update, tableScope, where));
            analyzeCheckConstraints(table, tableName, tableScope, tableSchema.tableSchema().getCheckConstraints());
            analysis.registerTable(table, redirection.tableHandle(), tableName, update.getTable().getBranch().map(Identifier::getValue), session.getIdentity().getUser(), tableScope, Optional.empty());

            ImmutableList.Builder<ExpressionAnalysis> analysesBuilder = ImmutableList.builder();
            ImmutableList.Builder<Type> expressionTypesBuilder = ImmutableList.builder();
            ImmutableMap.Builder<String, Set<SourceColumn>> sourceColumnsByColumnNameBuilder = ImmutableMap.builder();
            for (UpdateAssignment assignment : update.getAssignments()) {
                String targetColumnName = assignment.getName().getValue().toLowerCase(ENGLISH);
                Expression expression = assignment.getValue();
                ExpressionAnalysis expressionAnalysis = analyzeExpression(expression, tableScope);
                analysesBuilder.add(expressionAnalysis);
                expressionTypesBuilder.add(expressionAnalysis.getType(expression));

                Set<SourceColumn> sourceColumns = expressionAnalysis.getSubqueries().stream()
                        .map(query -> analyze(query.getNode(), tableScope))
                        .flatMap(subqueryScope -> subqueryScope.getRelationType().getVisibleFields().stream())
                        .flatMap(field -> analysis.getSourceColumns(field).stream())
                        .collect(toImmutableSet());
                sourceColumnsByColumnNameBuilder.put(targetColumnName, sourceColumns);
            }
            List<ExpressionAnalysis> analyses = analysesBuilder.build();
            List<Type> expressionTypes = expressionTypesBuilder.build();
            Map<String, Set<SourceColumn>> sourceColumnsByColumnName = sourceColumnsByColumnNameBuilder.buildOrThrow();

            List<Type> tableTypes = update.getAssignments().stream()
                    .map(assignment -> requireNonNull(columns.get(assignment.getName().getValue().toLowerCase(ENGLISH))))
                    .map(ColumnSchema::getType)
                    .collect(toImmutableList());

            if (!typesMatchForInsert(tableTypes, expressionTypes)) {
                throw semanticException(
                        TYPE_MISMATCH,
                        update,
                        "UPDATE table column types don't match SET expressions: Table: [%s], Expressions: [%s]",
                        Joiner.on(", ").join(tableTypes),
                        Joiner.on(", ").join(expressionTypes));
            }

            for (int index = 0; index < expressionTypes.size(); index++) {
                Expression expression = update.getAssignments().get(index).getValue();
                Type expressionType = expressionTypes.get(index);
                Type targetType = tableTypes.get(index);
                if (!targetType.equals(expressionType)) {
                    analysis.addCoercion(expression, targetType);
                }
                analysis.recordSubqueries(update, analyses.get(index));
            }

            analysis.setUpdateTarget(
                    handle.catalogHandle().getVersion(),
                    tableName,
                    Optional.of(table),
                    Optional.of(updatedColumnSchemas.stream()
                            .map(column -> new OutputColumn(
                                    new Column(column.getName(), column.getType().toString()),
                                    sourceColumnsByColumnName.getOrDefault(column.getName(), ImmutableSet.of())))
                            .collect(toImmutableList())));

            ImmutableMultimap.Builder<Integer, ColumnHandle> updateCaseColumnsBuilder = ImmutableMultimap.builder();
            // Update only have one update case number which default is 0
            updatedColumnHandles.forEach(columnHandle -> updateCaseColumnsBuilder.put(0, columnHandle));
            createMergeAnalysis(table, handle, tableSchema, tableScope, tableScope, ImmutableList.of(updatedColumnHandles), updateCaseColumnsBuilder.build());

            return createAndAssignScope(update, scope, Field.newUnqualified("rows", BIGINT));
        }

        private Scope visitMerge(Merge merge, Optional<Scope> scope)
        {
            Relation relation = merge.getTarget();
            Table table = getMergeTargetTable(relation);
            QualifiedObjectName originalTableName = createQualifiedObjectName(session, table, table.getName());
            if (metadata.isMaterializedView(session, originalTableName)) {
                throw semanticException(NOT_SUPPORTED, merge, "Merging into materialized views is not supported");
            }
            if (metadata.isView(session, originalTableName)) {
                throw semanticException(NOT_SUPPORTED, merge, "Merging into views is not supported");
            }

            Optional<TableVersion> endVersion = Optional.empty();
            if (table.getBranch().isPresent()) {
                String branch = table.getBranch().get().getValue();
                if (!metadata.branchExists(session, originalTableName, branch)) {
                    throw semanticException(BRANCH_NOT_FOUND, merge, "Branch '%s' does not exist", branch);
                }
                endVersion = Optional.of(toTableVersion(branch));
            }

            analysis.setUpdateType("MERGE");

            RedirectionAwareTableHandle redirection = metadata.getRedirectionAwareTableHandle(session, originalTableName, Optional.empty(), endVersion);
            QualifiedObjectName tableName;
            if (redirection.redirectedTableName().isPresent()) {
                if (table.getBranch().isPresent()) {
                    throw semanticException(NOT_SUPPORTED, merge, "Merging into a branch of a redirected table is not supported");
                }
                tableName = redirection.redirectedTableName().get();
            }
            else {
                tableName = originalTableName;
            }
            TableHandle targetTableHandle = redirection.tableHandle()
                    .orElseThrow(() -> semanticException(TABLE_NOT_FOUND, table, "Table '%s' does not exist", tableName));

            StatementAnalyzer analyzer = statementAnalyzerFactory
                    .withSpecializedAccessControl(new AllowAllAccessControl())
                    .createStatementAnalyzer(analysis, session, warningCollector, CorrelationSupport.ALLOWED);

            TableSchema tableSchema = metadata.getTableSchema(session, targetTableHandle);

            List<ColumnSchema> dataColumnSchemas = tableSchema.columns().stream()
                    .filter(column -> !column.isHidden())
                    .collect(toImmutableList());

            Optional<String> mergeBranch = table.getBranch().map(Identifier::getValue);
            merge.getMergeCases().stream()
                    .filter(mergeCase -> mergeCase instanceof MergeInsert)
                    .findFirst()
                    .ifPresent(_ -> accessControl.checkCanInsertIntoTable(session.toSecurityContext(), tableName, mergeBranch));

            merge.getMergeCases().stream()
                    .filter(mergeCase -> mergeCase instanceof MergeDelete)
                    .findFirst()
                    .ifPresent(_ -> accessControl.checkCanDeleteFromTable(session.toSecurityContext(), tableName, mergeBranch));

            Set<String> allUpdateColumnNames = new HashSet<>();
            for (int caseCounter = 0; caseCounter < merge.getMergeCases().size(); caseCounter++) {
                MergeCase operation = merge.getMergeCases().get(caseCounter);
                List<String> caseColumnNames = lowercaseIdentifierList(operation.getSetColumns());
                if (operation instanceof MergeUpdate) {
                    allUpdateColumnNames.addAll(caseColumnNames);
                }
            }
            if (!allUpdateColumnNames.isEmpty()) {
                accessControl.checkCanUpdateTableColumns(session.toSecurityContext(), tableName, mergeBranch, allUpdateColumnNames);
            }

            if (!accessControl.getRowFilters(session.toSecurityContext(), tableName).isEmpty()) {
                throw semanticException(NOT_SUPPORTED, merge, "Cannot merge into a table with row filters");
            }
            Scope mergeScope = createScope(scope);
            Scope targetTableScope = analyzer.analyzeForUpdate(relation, Optional.of(mergeScope), UpdateKind.MERGE);
            Scope sourceTableScope = process(merge.getSource(), mergeScope);
            Scope joinScope = createAndAssignScope(merge, Optional.of(mergeScope), targetTableScope.getRelationType().joinWith(sourceTableScope.getRelationType()));
            analyzeCheckConstraints(table, tableName, targetTableScope, tableSchema.tableSchema().getCheckConstraints());
            analysis.registerTable(table, redirection.tableHandle(), tableName, table.getBranch().map(Identifier::getValue), session.getIdentity().getUser(), targetTableScope, Optional.empty());

            if (!accessControl.getColumnMasks(session.toSecurityContext(), tableName, tableSchema.columns()).isEmpty()) {
                throw semanticException(NOT_SUPPORTED, merge, "Cannot merge into a table with column masks");
            }

            Map<String, ColumnHandle> allColumnHandles = metadata.getColumnHandles(session, targetTableHandle);
            analyzeDefaultColumnValues(table, targetTableHandle, allColumnHandles.values(), targetTableScope);

            Map<String, Type> dataColumnTypes = dataColumnSchemas.stream().collect(toImmutableMap(ColumnSchema::getName, ColumnSchema::getType));

            // Analyze all expressions in the Merge node

            Expression mergePredicate = merge.getPredicate();
            ExpressionAnalysis predicateAnalysis = analyzeExpression(mergePredicate, joinScope, CorrelationSupport.DISALLOWED);
            Type mergePredicateType = predicateAnalysis.getType(mergePredicate);
            if (!typeCoercion.canCoerce(mergePredicateType, BOOLEAN)) {
                throw semanticException(TYPE_MISMATCH, mergePredicate, "The MERGE predicate must evaluate to a boolean: actual type %s", mergePredicateType);
            }
            if (!mergePredicateType.equals(BOOLEAN)) {
                analysis.addCoercion(mergePredicate, BOOLEAN);
            }
            analysis.recordSubqueries(merge, predicateAnalysis);

            for (int caseCounter = 0; caseCounter < merge.getMergeCases().size(); caseCounter++) {
                MergeCase operation = merge.getMergeCases().get(caseCounter);
                List<String> caseColumnNames = lowercaseIdentifierList(operation.getSetColumns());
                if (operation instanceof MergeUpdate) {
                    allUpdateColumnNames.addAll(caseColumnNames);
                }
                else if (operation instanceof MergeInsert && caseColumnNames.isEmpty()) {
                    caseColumnNames = dataColumnSchemas.stream().map(ColumnSchema::getName).collect(toImmutableList());
                }
                int columnCount = caseColumnNames.size();
                List<Expression> setExpressions = operation.getSetExpressions();
                checkArgument(columnCount == setExpressions.size(), "Number of merge columns (%s) isn't equal to number of expressions (%s)", columnCount, setExpressions.size());
                Set<String> columnNameSet = new HashSet<>(columnCount);
                caseColumnNames.forEach(mergeColumn -> {
                    if (!dataColumnTypes.containsKey(mergeColumn)) {
                        throw semanticException(COLUMN_NOT_FOUND, merge, "Merge column name does not exist in target table: %s", mergeColumn);
                    }
                    if (!columnNameSet.add(mergeColumn)) {
                        throw semanticException(DUPLICATE_COLUMN_NAME, merge, "Merge column name is specified more than once: %s", mergeColumn);
                    }
                });

                if (operation.getExpression().isPresent()) {
                    Expression predicate = operation.getExpression().get();
                    analysis.recordSubqueries(merge, analyzeExpression(predicate, joinScope));
                    Type predicateType = analysis.getType(predicate);

                    if (!predicateType.equals(BOOLEAN)) {
                        if (!typeCoercion.canCoerce(predicateType, BOOLEAN)) {
                            throw semanticException(TYPE_MISMATCH, predicate, "WHERE clause predicate must evaluate to a boolean: actual type %s", predicateType);
                        }
                        // Coerce the predicate to boolean
                        analysis.addCoercion(predicate, BOOLEAN);
                    }
                }

                ImmutableList.Builder<Type> setColumnTypesBuilder = ImmutableList.builder();
                ImmutableList.Builder<Type> setExpressionTypesBuilder = ImmutableList.builder();
                for (int index = 0; index < caseColumnNames.size(); index++) {
                    String columnName = caseColumnNames.get(index);
                    Expression expression = setExpressions.get(index);
                    ExpressionAnalysis expressionAnalysis = analyzeExpression(expression, joinScope);
                    analysis.recordSubqueries(merge, expressionAnalysis);
                    Type targetType = requireNonNull(dataColumnTypes.get(columnName));
                    setColumnTypesBuilder.add(targetType);
                    setExpressionTypesBuilder.add(expressionAnalysis.getType(expression));
                }
                List<Type> setColumnTypes = setColumnTypesBuilder.build();
                List<Type> setExpressionTypes = setExpressionTypesBuilder.build();
                if (!typesMatchForInsert(setColumnTypes, setExpressionTypes)) {
                    throw semanticException(
                            TYPE_MISMATCH,
                            operation,
                            "MERGE table column types don't match for MERGE case %s, SET expressions: Table: [%s], Expressions: [%s]",
                            caseCounter,
                            Joiner.on(", ").join(setColumnTypes),
                            Joiner.on(", ").join(setExpressionTypes));
                }
                for (int index = 0; index < caseColumnNames.size(); index++) {
                    Expression expression = operation.getSetExpressions().get(index);
                    Type targetType = dataColumnTypes.get(caseColumnNames.get(index));
                    Type expressionType = setExpressionTypes.get(index);
                    if (!targetType.equals(expressionType)) {
                        analysis.addCoercion(expression, targetType);
                    }
                }
            }

            List<OutputColumn> updatedColumns = allColumnHandles.keySet().stream()
                    .filter(allUpdateColumnNames::contains)
                    .map(columnHandle -> new OutputColumn(new Column(columnHandle, dataColumnTypes.get(columnHandle).toString()), ImmutableSet.of()))
                    .collect(toImmutableList());

            analysis.setUpdateTarget(targetTableHandle.catalogHandle().getVersion(), tableName, Optional.of(table), Optional.of(updatedColumns));
            List<List<ColumnHandle>> mergeCaseColumnHandles = buildCaseColumnLists(merge, dataColumnSchemas, allColumnHandles);

            checkArgument(
                    mergeCaseColumnHandles.size() == merge.getMergeCases().size(),
                    "Unexpected mergeCaseColumnHandles size: %s with merge cases size: %s",
                    mergeCaseColumnHandles.size(),
                    merge.getMergeCases().size());
            ImmutableMultimap.Builder<Integer, ColumnHandle> updateCaseColumnHandles = ImmutableMultimap.builder();
            for (int caseCounter = 0; caseCounter < merge.getMergeCases().size(); caseCounter++) {
                MergeCase mergeCase = merge.getMergeCases().get(caseCounter);
                if (mergeCase instanceof MergeUpdate) {
                    for (ColumnHandle columnHandle : mergeCaseColumnHandles.get(caseCounter)) {
                        updateCaseColumnHandles.put(caseCounter, columnHandle);
                    }
                }
            }

            createMergeAnalysis(table, targetTableHandle, tableSchema, targetTableScope, joinScope, mergeCaseColumnHandles, updateCaseColumnHandles.build());

            return createAndAssignScope(merge, Optional.empty(), Field.newUnqualified("rows", BIGINT));
        }

        private void createMergeAnalysis(
                Table table,
                TableHandle handle,
                TableSchema tableSchema,
                Scope tableScope,
                Scope joinScope,
                List<List<ColumnHandle>> mergeCaseColumns,
                Multimap<Integer, ColumnHandle> updateCaseColumns)
        {
            Optional<PartitioningHandle> updateLayout = metadata.getUpdateLayout(session, handle);
            Map<String, ColumnHandle> allColumnHandles = metadata.getColumnHandles(session, handle);
            ImmutableMap.Builder<ColumnHandle, Integer> columnHandleFieldNumbersBuilder = ImmutableMap.builder();
            Map<String, Integer> fieldIndexes = new HashMap<>();
            RelationType relationType = tableScope.getRelationType();
            for (Field field : relationType.getAllFields()) {
                // Only the rowId column handle will have no name, and we want to skip that column
                field.getName().ifPresent(name -> {
                    int fieldIndex = relationType.indexOf(field);
                    ColumnHandle columnHandle = allColumnHandles.get(name);
                    verify(handle != null, "allColumnHandles does not contain the named handle: %s", name);
                    columnHandleFieldNumbersBuilder.put(columnHandle, fieldIndex);
                    fieldIndexes.put(name, fieldIndex);
                });
            }
            Map<ColumnHandle, Integer> columnHandleFieldNumbers = columnHandleFieldNumbersBuilder.buildOrThrow();

            List<ColumnSchema> dataColumnSchemas = tableSchema.columns().stream()
                    .filter(column -> !column.isHidden())
                    .collect(toImmutableList());
            Optional<TableLayout> insertLayout = metadata.getInsertLayout(session, handle);

            ImmutableList.Builder<ColumnHandle> dataColumnHandlesBuilder = ImmutableList.builder();
            ImmutableList.Builder<ColumnHandle> redistributionColumnHandlesBuilder = ImmutableList.builder();
            Set<String> partitioningColumnNames = ImmutableSet.copyOf(insertLayout.map(TableLayout::getPartitionColumns).orElse(ImmutableList.of()));
            for (ColumnSchema columnSchema : dataColumnSchemas) {
                String name = columnSchema.getName();
                ColumnHandle columnHandle = allColumnHandles.get(name);
                dataColumnHandlesBuilder.add(columnHandle);
                if (partitioningColumnNames.contains(name)) {
                    redistributionColumnHandlesBuilder.add(columnHandle);
                }
            }
            List<ColumnHandle> dataColumnHandles = dataColumnHandlesBuilder.build();
            List<ColumnHandle> redistributionColumnHandles = redistributionColumnHandlesBuilder.build();

            List<Integer> insertPartitioningArgumentIndexes = partitioningColumnNames.stream()
                    .map(partitioningColumnName -> {
                        Integer value = fieldIndexes.get(partitioningColumnName);
                        // This shouldn't happen, as the connector should only return partitioning columns that are present in the
                        // table schema, but validation is performed here to avoid NPEs in case of a bug in the connector
                        if (value == null) {
                            throw new TrinoException(GENERIC_INTERNAL_ERROR, format(
                                    "Unable to determine field index for partitioning column '%s' (available columns: [%s])",
                                    partitioningColumnName,
                                    fieldIndexes.keySet().stream().map(key -> format("'%s'", key)).collect(Collectors.joining(", "))));
                        }
                        return value;
                    })
                    .collect(toImmutableList());

            Map<ColumnHandle, Expression> allDefaultColumnValues = analysis.getDefaultColumnValues(table);
            ImmutableSet.Builder<ColumnHandle> nonNullableColumnHandles = ImmutableSet.builder();
            ImmutableMap.Builder<ColumnHandle, Expression> defaultColumnValues = ImmutableMap.builder();
            for (ColumnMetadata column : metadata.getTableMetadata(session, handle).columns()) {
                ColumnHandle columnHandle = allColumnHandles.get(column.getName());
                if (column.getDefaultValue().isPresent() && allDefaultColumnValues.containsKey(columnHandle)) {
                    defaultColumnValues.put(columnHandle, allDefaultColumnValues.get(columnHandle));
                }
                if (!column.isNullable()) {
                    nonNullableColumnHandles.add(columnHandle);
                }
            }

            // create the RowType that holds all column values
            List<RowType.Field> fields = new ArrayList<>();
            for (ColumnSchema schema : dataColumnSchemas) {
                fields.add(RowType.field(schema.getType()));
            }
            fields.add(new RowType.Field(Optional.empty(), BOOLEAN)); // present
            fields.add(new RowType.Field(Optional.empty(), TINYINT)); // operation_number
            fields.add(new RowType.Field(Optional.empty(), INTEGER)); // case_number
            RowType mergeRowType = RowType.from(fields);

            analysis.setMergeAnalysis(new MergeAnalysis(
                    table,
                    dataColumnSchemas,
                    dataColumnHandles,
                    redistributionColumnHandles,
                    mergeCaseColumns,
                    updateCaseColumns,
                    defaultColumnValues.buildOrThrow(),
                    nonNullableColumnHandles.build(),
                    columnHandleFieldNumbers,
                    mergeRowType,
                    insertPartitioningArgumentIndexes,
                    insertLayout,
                    updateLayout,
                    tableScope,
                    joinScope));
        }

        private static Table getMergeTargetTable(Relation relation)
        {
            if (relation instanceof Table table) {
                return table;
            }
            checkArgument(relation instanceof AliasedRelation, "relation is neither a Table nor an AliasedRelation");
            return (Table) ((AliasedRelation) relation).getRelation();
        }

        private List<List<ColumnHandle>> buildCaseColumnLists(Merge merge, List<ColumnSchema> columnSchemas, Map<String, ColumnHandle> allColumnHandles)
        {
            ImmutableList.Builder<List<ColumnHandle>> mergeCaseColumnsListsBuilder = ImmutableList.builder();
            for (int caseCounter = 0; caseCounter < merge.getMergeCases().size(); caseCounter++) {
                MergeCase operation = merge.getMergeCases().get(caseCounter);
                List<String> mergeColumnNames;
                if (operation instanceof MergeInsert && operation.getSetColumns().isEmpty()) {
                    mergeColumnNames = columnSchemas.stream().map(ColumnSchema::getName).collect(toImmutableList());
                }
                else {
                    mergeColumnNames = lowercaseIdentifierList(operation.getSetColumns());
                }
                mergeCaseColumnsListsBuilder.add(
                        mergeColumnNames.stream()
                                .map(name -> requireNonNull(allColumnHandles.get(name), "No column found for name"))
                                .collect(toImmutableList()));
            }
            return mergeCaseColumnsListsBuilder.build();
        }

        private List<String> lowercaseIdentifierList(Collection<Identifier> identifiers)
        {
            return identifiers.stream()
                    .map(identifier -> identifier.getValue().toLowerCase(ENGLISH))
                    .collect(toImmutableList());
        }

        private Scope analyzeJoinUsing(Join node, List<Identifier> columns, Optional<Scope> scope, Scope left, Scope right)
        {
            List<Field> joinFields = new ArrayList<>();

            List<Integer> leftJoinFields = new ArrayList<>();
            List<Integer> rightJoinFields = new ArrayList<>();

            Set<Identifier> seen = new HashSet<>();
            for (Identifier column : columns) {
                if (!seen.add(column)) {
                    throw semanticException(DUPLICATE_COLUMN_NAME, column, "Column '%s' appears multiple times in USING clause", column.getValue());
                }

                ResolvedField leftField = left.tryResolveField(column)
                        .orElseThrow(() -> semanticException(COLUMN_NOT_FOUND, column, "Column '%s' is missing from left side of join", column.getValue()));
                ResolvedField rightField = right.tryResolveField(column)
                        .orElseThrow(() -> semanticException(COLUMN_NOT_FOUND, column, "Column '%s' is missing from right side of join", column.getValue()));

                // the key columns are compared, so their strings are compared under the determined collations
                Type leftType = leftField.getType();
                Type rightType = rightField.getType();
                // the key columns are references, so a literal column is implicit
                CollationShape leftShape = leftField.getField().getCollation().map(CollationShape::asReference).orElseGet(() -> CollationShapes.implicit(leftField.getType()));
                CollationShape rightShape = rightField.getField().getCollation().map(CollationShape::asReference).orElseGet(() -> CollationShapes.implicit(rightField.getType()));
                rejectCharUnderSessionCollation(column, ImmutableList.of(leftShape, rightShape), ImmutableList.of(leftType, rightType));
                if (!isTrivialComparison(leftShape, leftType) || !isTrivialComparison(rightShape, rightType)) {
                    CollationShape determined;
                    try {
                        determined = CollationSemantics.determineShapes(ImmutableList.of(leftShape, rightShape), session.getCollation());
                    }
                    catch (CollationSemantics.CollationConflictException e) {
                        throw semanticException(COLLATION_MISMATCH, column, "Collations %s of column '%s' conflict in USING; use COLLATE to choose a collation", e.collations(), column.getValue());
                    }
                    leftType = CollationShapes.applyTo(leftType, determined, plannerContext.getTypeManager());
                    rightType = CollationShapes.applyTo(rightType, determined, plannerContext.getTypeManager());
                }

                // ensure a comparison operator exists for the given types (applying coercions if necessary)
                try {
                    metadata.resolveOperator(charVarcharCoercion, OperatorType.EQUAL, ImmutableList.of(leftType, rightType));
                }
                catch (OperatorNotFoundException e) {
                    throw semanticException(TYPE_MISMATCH, column, e, "%s", e.getMessage());
                }

                Type leftKeyType = leftType;
                Type rightKeyType = rightType;
                Type type = typeCoercion.getCommonSuperType(leftType, rightType)
                        .orElseThrow(() -> semanticException(TYPE_MISMATCH, column, "Column '%s' has incompatible types in USING: %s, %s", column.getValue(), leftKeyType, rightKeyType));
                analysis.addTypes(ImmutableMap.of(NodeRef.of(column), type));

                // the output column is COALESCE(l.k, r.k) (ISO/IEC 9075-2 7.10 SR 10f), so its strings
                // combine the derivations of the two keys; one of derivation none gives none. The keys
                // are compared under a SQL-session collation, which the output column does not take.
                Type outputType = type;
                Optional<CollationShape> outputShape = Optional.empty();
                if (!isTrivialComparison(leftShape, leftField.getType()) || !isTrivialComparison(rightShape, rightField.getType())) {
                    CollationShape combined;
                    try {
                        combined = CollationSemantics.combineShapes(ImmutableList.of(leftShape, rightShape));
                    }
                    catch (CollationSemantics.CollationConflictException e) {
                        throw semanticException(COLLATION_MISMATCH, column, "Collations %s of column '%s' conflict in USING; use COLLATE to choose a collation", e.collations(), column.getValue());
                    }
                    if (combined != CollationShape.Opaque.OPAQUE) {
                        if (session.getCollation().isPresent()) {
                            outputType = CollationShapes.applyTo(type, combined, plannerContext.getTypeManager());
                        }
                        Type combinedType = outputType;
                        outputShape = Optional.of(combined).filter(shape -> !shape.equals(CollationShapes.implicit(combinedType)));
                    }
                }
                joinFields.add(Field.newUnqualified(column.getValue(), outputType)
                        .rebuild()
                        .collation(outputShape)
                        .build());

                leftJoinFields.add(leftField.getRelationFieldIndex());
                rightJoinFields.add(rightField.getRelationFieldIndex());

                recordColumnAccess(leftField.getField());
                recordColumnAccess(rightField.getField());
            }

            ImmutableList.Builder<Field> outputs = ImmutableList.builder();
            outputs.addAll(joinFields);

            ImmutableList.Builder<Integer> leftFields = ImmutableList.builder();
            for (int i = 0; i < left.getRelationType().getAllFieldCount(); i++) {
                if (!leftJoinFields.contains(i)) {
                    outputs.add(left.getRelationType().getFieldByIndex(i));
                    leftFields.add(i);
                }
            }

            ImmutableList.Builder<Integer> rightFields = ImmutableList.builder();
            for (int i = 0; i < right.getRelationType().getAllFieldCount(); i++) {
                if (!rightJoinFields.contains(i)) {
                    outputs.add(right.getRelationType().getFieldByIndex(i));
                    rightFields.add(i);
                }
            }

            analysis.setJoinUsing(node, new Analysis.JoinUsingAnalysis(leftJoinFields, rightJoinFields, leftFields.build(), rightFields.build()));

            return createAndAssignScope(node, scope, new RelationType(outputs.build()));
        }

        private void recordColumnAccess(Field field)
        {
            if (field.getOriginTable().isPresent() && field.getOriginColumnName().isPresent()) {
                analysis.addTableColumnReferences(
                        accessControl,
                        session.getIdentity(),
                        ImmutableMultimap.of(new Analysis.TableAndBranch(field.getOriginTable().get(), field.getOriginBranch()), field.getOriginColumnName().get()));
            }
        }

        private boolean isLateralRelation(Relation node)
        {
            if (node instanceof AliasedRelation aliasedRelation) {
                return isLateralRelation(aliasedRelation.getRelation());
            }
            return node instanceof Unnest || node instanceof Lateral || node instanceof JsonTable || node instanceof Nearest;
        }

        private boolean isUnnestRelation(Relation node)
        {
            if (node instanceof AliasedRelation aliasedRelation) {
                return isUnnestRelation(aliasedRelation.getRelation());
            }
            return node instanceof Unnest;
        }

        private boolean isJsonTable(Relation node)
        {
            if (node instanceof AliasedRelation aliasedRelation) {
                return isJsonTable(aliasedRelation.getRelation());
            }
            return node instanceof JsonTable;
        }

        private boolean isNearestRelation(Relation node)
        {
            if (node instanceof AliasedRelation aliasedRelation) {
                return isNearestRelation(aliasedRelation.getRelation());
            }
            return node instanceof Nearest;
        }

        private static boolean isJoinOnTrue(JoinCriteria criteria)
        {
            return criteria instanceof JoinOn joinOn && joinOn.getExpression().equals(TRUE_LITERAL);
        }

        private static Node getJoinErrorLocation(Join join, JoinCriteria criteria)
        {
            return switch (criteria) {
                case JoinOn joinOn -> joinOn.getExpression();
                case JoinUsing _, NaturalJoin _ -> join;
            };
        }

        private void verifyNoCorrelatedSubqueries(Expression expression, Scope leftScope, Scope sourceScope, String description)
        {
            for (SubqueryExpression subquery : extractExpressions(ImmutableList.of(expression), SubqueryExpression.class)) {
                if (hasReferencesToScope(subquery, analysis, leftScope) || hasReferencesToScope(subquery, analysis, sourceScope)) {
                    throw semanticException(UNSUPPORTED_SUBQUERY, subquery, "Correlated subqueries are not supported in %s", description);
                }
            }
        }

        private NearestAnalysis analyzeNearestMatch(Nearest node, Scope nearestScope, Scope leftScope)
        {
            if (!(node.getMatch() instanceof Predicated predicated) || !(predicated.getPredicate() instanceof ComparisonPredicate comparison)) {
                throw semanticException(NOT_SUPPORTED, node.getMatch(), "NEAREST MATCH clause must be a comparison expression");
            }
            Expression left = predicated.getValue();
            Expression right = comparison.getRight();

            // MATCH is analyzed in nearestScope, which exposes fields from the FROM relation locally
            // and the left join input through the parent scope.
            boolean leftReferencesFromRelation = hasReferencesToScope(left, analysis, nearestScope);
            boolean rightReferencesFromRelation = hasReferencesToScope(right, analysis, nearestScope);
            boolean leftReferencesOuterRelation = hasReferencesToScope(left, analysis, leftScope);
            boolean rightReferencesOuterRelation = hasReferencesToScope(right, analysis, leftScope);
            if (leftReferencesFromRelation == rightReferencesFromRelation) {
                throw semanticException(NOT_SUPPORTED, node.getMatch(), "NEAREST MATCH clause must compare one FROM relation expression with one non-FROM expression");
            }

            if ((leftReferencesFromRelation && leftReferencesOuterRelation) || (rightReferencesFromRelation && rightReferencesOuterRelation)) {
                throw semanticException(NOT_SUPPORTED, node.getMatch(), "NEAREST MATCH clause must keep FROM relation and non-FROM expressions on opposite sides");
            }

            Expression candidateExpression = leftReferencesFromRelation ? left : right;

            ComparisonPredicate.Operator operator = leftReferencesFromRelation ? comparison.getOperator() : comparison.getOperator().flip();
            if (operator != ComparisonPredicate.Operator.LESS_THAN &&
                    operator != ComparisonPredicate.Operator.LESS_THAN_OR_EQUAL &&
                    operator != ComparisonPredicate.Operator.GREATER_THAN &&
                    operator != ComparisonPredicate.Operator.GREATER_THAN_OR_EQUAL) {
                throw semanticException(NOT_SUPPORTED, node.getMatch(), "NEAREST MATCH clause must use <, <=, >, or >=");
            }

            return new NearestAnalysis(operator, candidateExpression);
        }

        private Scope visitValues(Values node, Optional<Scope> scope)
        {
            checkState(!node.getRows().isEmpty());

            List<SubqueryExpression> subqueries = extractExpressions(node.getRows(), SubqueryExpression.class);
            if (!subqueries.isEmpty()) {
                throw semanticException(NOT_SUPPORTED, subqueries.getFirst(), "Subqueries are not supported in VALUES");
            }

            List<RowType> analyzedRowTypes = node.getRows().stream()
                    .map(row -> analyzeExpression(row, createScope(scope)).getType(row))
                    .map(type -> {
                        if (type instanceof RowType rowType) {
                            return rowType;
                        }
                        return RowType.anonymousRow(type);
                    })
                    .collect(toImmutableList());

            int fieldCount = analyzedRowTypes.getFirst().getFields().size();
            List<Optional<CollationShape>> columnCollations = combineValuesCollations(node, analyzedRowTypes, fieldCount);
            List<RowType> rowTypes = analyzedRowTypes.stream()
                    .map(rowType -> withCollations(rowType, columnCollations))
                    .collect(toImmutableList());
            RowType commonSuperType = rowTypes.getFirst();
            for (RowType rowType : rowTypes) {
                // check field count consistency for rows
                if (rowType.getFields().size() != fieldCount) {
                    throw semanticException(
                            TYPE_MISMATCH,
                            node,
                            "Values rows have mismatched sizes: %s vs %s",
                            fieldCount,
                            rowType.getFields().size());
                }

                // determine common super type of the rows
                commonSuperType = (RowType) typeCoercion.getCommonSuperType(rowType, commonSuperType)
                        .orElseThrow(() -> semanticException(
                                TYPE_MISMATCH,
                                node,
                                // TODO should the message quote first type and current, or commonSuperType and current?
                                "Values rows have mismatched types: %s vs %s",
                                rowTypes.get(0),
                                rowType));
            }

            // add coercions
            for (Expression row : node.getRows()) {
                Type actualType = analysis.getType(row);

                Type targetType = commonSuperType;
                if (!(actualType instanceof RowType)) {
                    // coerce field. it will be wrapped in Row by Planner
                    targetType = getOnlyElement(commonSuperType.getFieldTypes());
                }

                if (!actualType.equals(targetType)) {
                    analysis.addCoercion(row, targetType);
                }
            }

            ImmutableList.Builder<Field> fields = ImmutableList.builder();
            for (int i = 0; i < commonSuperType.getFields().size(); i++) {
                RowType.Field field = commonSuperType.getFields().get(i);
                fields.add(Field.newUnqualified(field.getName(), field.getType())
                        .rebuild()
                        .collation(i < columnCollations.size() ? fieldCollation(columnCollations.get(i), field.getType()) : Optional.empty())
                        .build());
            }

            return createAndAssignScope(node, scope, fields.build());
        }

        /// Combines the collations of each column of VALUES rows (ISO/IEC 9075-2 7.3 SR 3). A row is a
        /// single value, a row constructor, or a row-valued expression, whose fields contribute
        /// their recorded derivations.
        private List<Optional<CollationShape>> combineValuesCollations(Values node, List<RowType> rowTypes, int fieldCount)
        {
            if (rowTypes.stream().anyMatch(rowType -> rowType.getFields().size() != fieldCount)) {
                // mismatched sizes are reported by the caller
                return nCopies(fieldCount, Optional.empty());
            }
            ImmutableList.Builder<Optional<CollationShape>> collations = ImmutableList.builder();
            for (int column = 0; column < fieldCount; column++) {
                int i = column;
                List<CollationShape> operands = new ArrayList<>();
                List<Type> types = new ArrayList<>();
                for (Expression row : node.getRows()) {
                    Optional<Expression> value = valuesColumn(row, i, fieldCount);
                    Type type = value.map(analysis::getType)
                            .orElseGet(() -> ((RowType) analysis.getType(row)).getFields().get(i).getType());
                    // an explicit collation of a value takes part in combining the column
                    operands.add(value.flatMap(analysis::getFieldCollation)
                            .or(() -> value.isEmpty() ? rowFieldShape(row, i) : Optional.empty())
                            .orElseGet(() -> CollationShapes.implicit(type)));
                    types.add(type);
                }
                collations.add(combineColumn(node, operands, types));
            }
            return collations.build();
        }

        // the recorded shape of a field of a row-valued expression
        private Optional<CollationShape> rowFieldShape(Expression row, int index)
        {
            return analysis.getFieldCollation(row)
                    .filter(CollationShape.RowShape.class::isInstance)
                    .map(shape -> ((CollationShape.RowShape) shape).fields())
                    .filter(fields -> index < fields.size())
                    .map(fields -> fields.get(index));
        }

        private Optional<Expression> valuesColumn(Expression row, int index, int fieldCount)
        {
            if (row instanceof Row rowConstructor) {
                return Optional.of(rowConstructor.getFields().get(index).getExpression());
            }
            // a row-valued expression is a row of fields, even of one field
            if (fieldCount == 1 && !(analysis.getType(row) instanceof RowType)) {
                return Optional.of(row);
            }
            return Optional.empty();
        }

        private RowType withCollations(RowType rowType, List<Optional<CollationShape>> collations)
        {
            if (collations.stream().allMatch(Optional::isEmpty)) {
                return rowType;
            }
            if (rowType.getFields().size() != collations.size()) {
                return rowType;
            }
            ImmutableList.Builder<RowType.Field> fields = ImmutableList.builder();
            for (int i = 0; i < rowType.getFields().size(); i++) {
                RowType.Field field = rowType.getFields().get(i);
                fields.add(new RowType.Field(field.getName(), withCollation(field.getType(), collations.get(i))));
            }
            return RowType.from(fields.build());
        }

        private Scope visitJsonTable(JsonTable node, Optional<Scope> scope)
        {
            Scope enclosingScope = createScope(scope);

            // analyze the context item, the root JSON path, and the path parameters
            RowType parametersType = analyzeJsonPathInvocation(node, enclosingScope);

            // json_table is implemented as a table function provided by the global catalog.
            CatalogHandle catalogHandle = getRequiredCatalogHandle(metadata, session, node, GlobalSystemConnector.NAME);
            ConnectorTransactionHandle transactionHandle = transactionManager.getConnectorTransaction(session.getRequiredTransactionId(), catalogHandle);

            // all column and path names must be unique
            Set<String> uniqueNames = new HashSet<>();
            JsonPathInvocation rootPath = node.getJsonPathInvocation();
            rootPath.getPathName().ifPresent(name -> uniqueNames.add(name.getCanonicalValue()));

            ImmutableList.Builder<Field> outputFields = ImmutableList.builder();
            ImmutableList.Builder<NodeRef<JsonTableColumnDefinition>> orderedOutputColumns = ImmutableList.builder();
            analyzeJsonTableColumns(node.getColumns(), uniqueNames, outputFields, orderedOutputColumns, enclosingScope, node);

            analysis.addJsonTableAnalysis(node, new JsonTableAnalysis(catalogHandle, transactionHandle, parametersType, orderedOutputColumns.build()));

            node.getPlan().ifPresent(plan -> {
                if (plan instanceof JsonTableSpecificPlan specificPlan) {
                    validateJsonTableSpecificPlan(rootPath, specificPlan, node.getColumns());
                }
                else {
                    // if PLAN DEFAULT is specified, all nested paths should be named
                    checkAllNestedPathsNamed(node.getColumns());
                }
            });

            return createAndAssignScope(node, scope, outputFields.build());
        }

        private RowType analyzeJsonPathInvocation(JsonTable node, Scope scope)
        {
            verifyNoAggregateWindowOrGroupingFunctions(session, functionResolver, accessControl, node.getJsonPathInvocation().getInputExpression(), "JSON_TABLE input expression");
            node.getJsonPathInvocation().getPathParameters().stream()
                    .map(JsonPathParameter::getParameter)
                    .forEach(parameter -> verifyNoAggregateWindowOrGroupingFunctions(session, functionResolver, accessControl, parameter, "JSON_TABLE path parameter"));

            ParametersTypeAndAnalysis parametersTypeAndAnalysis = ExpressionAnalyzer.analyzeJsonPathInvocation(
                    node,
                    session,
                    plannerContext,
                    statementAnalyzerFactory,
                    accessControl,
                    scope,
                    analysis,
                    WarningCollector.NOOP,
                    correlationSupport);
            // context item and passed path parameters can contain subqueries - the subqueries are recorded under the enclosing JsonTable node
            analysis.recordSubqueries(node, parametersTypeAndAnalysis.expressionAnalysis());
            return parametersTypeAndAnalysis.parametersType();
        }

        private void analyzeJsonTableColumns(
                List<JsonTableColumnDefinition> columns,
                Set<String> uniqueNames,
                ImmutableList.Builder<Field> outputFields,
                ImmutableList.Builder<NodeRef<JsonTableColumnDefinition>> orderedOutputColumns,
                Scope enclosingScope,
                JsonTable jsonTable)
        {
            for (JsonTableColumnDefinition column : columns) {
                switch (column) {
                    case OrdinalityColumn ordinalityColumn -> {
                        String name = ordinalityColumn.getName().getCanonicalValue();
                        if (!uniqueNames.add(name)) {
                            throw semanticException(DUPLICATE_COLUMN_OR_PATH_NAME, ordinalityColumn.getName(), "All column and path names in JSON_TABLE invocation must be unique");
                        }
                        outputFields.add(Field.newUnqualified(name, BIGINT));
                        orderedOutputColumns.add(NodeRef.of(ordinalityColumn));
                    }
                    case ValueColumn valueColumn -> {
                        String name = valueColumn.getName().getCanonicalValue();
                        if (!uniqueNames.add(name)) {
                            throw semanticException(DUPLICATE_COLUMN_OR_PATH_NAME, valueColumn.getName(), "All column and path names in JSON_TABLE invocation must be unique");
                        }
                        valueColumn.getEmptyDefault().ifPresent(expression -> verifyNoAggregateWindowOrGroupingFunctions(session, functionResolver, accessControl, expression, "default expression for JSON_TABLE column"));
                        valueColumn.getErrorDefault().ifPresent(expression -> verifyNoAggregateWindowOrGroupingFunctions(session, functionResolver, accessControl, expression, "default expression for JSON_TABLE column"));
                        JsonPathAnalysis pathAnalysis = valueColumn.getJsonPath()
                                .map(this::analyzeJsonPath)
                                .orElseGet(() -> analyzeImplicitJsonPath(getImplicitJsonPath(name), valueColumn.getLocation()));
                        analysis.setJsonPathAnalysis(valueColumn, pathAnalysis);
                        TypeAndAnalysis typeAndAnalysis = analyzeJsonValueExpression(
                                valueColumn,
                                pathAnalysis,
                                session,
                                plannerContext,
                                statementAnalyzerFactory,
                                accessControl,
                                enclosingScope,
                                analysis,
                                warningCollector,
                                correlationSupport);
                        analysis.recordSubqueries(jsonTable, typeAndAnalysis.analysis());
                        outputFields.add(Field.newUnqualified(name, typeAndAnalysis.type()));
                        orderedOutputColumns.add(NodeRef.of(valueColumn));
                    }
                    case QueryColumn queryColumn -> {
                        String name = queryColumn.getName().getCanonicalValue();
                        if (!uniqueNames.add(name)) {
                            throw semanticException(DUPLICATE_COLUMN_OR_PATH_NAME, queryColumn.getName(), "All column and path names in JSON_TABLE invocation must be unique");
                        }
                        JsonPathAnalysis pathAnalysis = queryColumn.getJsonPath()
                                .map(this::analyzeJsonPath)
                                .orElseGet(() -> analyzeImplicitJsonPath(getImplicitJsonPath(name), queryColumn.getLocation()));
                        analysis.setJsonPathAnalysis(queryColumn, pathAnalysis);
                        Type type = analyzeJsonQueryExpression(queryColumn, session, plannerContext, statementAnalyzerFactory, accessControl, enclosingScope, analysis, warningCollector);
                        outputFields.add(Field.newUnqualified(name, type));
                        orderedOutputColumns.add(NodeRef.of(queryColumn));
                    }
                    case NestedColumns nestedColumns -> {
                        nestedColumns.getPathName().ifPresent(name -> {
                            if (!uniqueNames.add(name.getCanonicalValue())) {
                                throw semanticException(DUPLICATE_COLUMN_OR_PATH_NAME, name, "All column and path names in JSON_TABLE invocation must be unique");
                            }
                        });
                        JsonPathAnalysis pathAnalysis = analyzeJsonPath(nestedColumns.getJsonPath());
                        analysis.setJsonPathAnalysis(nestedColumns, pathAnalysis);
                        analyzeJsonTableColumns(nestedColumns.getColumns(), uniqueNames, outputFields, orderedOutputColumns, enclosingScope, jsonTable);
                    }
                    default -> throw new IllegalArgumentException("unexpected type of JSON_TABLE column: " + column.getClass().getSimpleName());
                }
            }
        }

        private static String getImplicitJsonPath(String name)
        {
            // TODO the spec misses the path mode. I put 'lax', but it should be confirmed, as the path mode is meaningful for the semantics of the implicit path.
            return "lax $.\"" + name.replace("\"", "\"\"") + '"';
        }

        private JsonPathAnalysis analyzeJsonPath(StringLiteral path)
        {
            return new JsonPathAnalyzer(
                    plannerContext.getMetadata(),
                    session,
                    createConstantAnalyzer(plannerContext, accessControl, session, analysis.getParameters(), WarningCollector.NOOP, analysis.isDescribe()))
                    .analyzeJsonPath(path, ImmutableMap.of());
        }

        private JsonPathAnalysis analyzeImplicitJsonPath(String path, Optional<NodeLocation> columnLocation)
        {
            return new JsonPathAnalyzer(
                    plannerContext.getMetadata(),
                    session,
                    createConstantAnalyzer(plannerContext, accessControl, session, analysis.getParameters(), WarningCollector.NOOP, analysis.isDescribe()))
                    .analyzeImplicitJsonPath(path, columnLocation.orElseThrow(() -> new IllegalStateException("missing NodeLocation for JSON_TABLE column")));
        }

        private void validateJsonTableSpecificPlan(JsonPathInvocation rootPath, JsonTableSpecificPlan rootPlan, List<JsonTableColumnDefinition> rootColumns)
        {
            String rootPathName = rootPath.getPathName()
                    .orElseThrow(() -> semanticException(MISSING_PATH_NAME, rootPath, "All JSON paths must be named when specific plan is given"))
                    .getCanonicalValue();
            String rootPlanName;
            if (rootPlan instanceof PlanLeaf planLeaf) {
                rootPlanName = planLeaf.getName().getCanonicalValue();
            }
            else if (rootPlan instanceof PlanParentChild planParentChild) {
                rootPlanName = planParentChild.getParent().getName().getCanonicalValue();
            }
            else {
                throw semanticException(INVALID_PLAN, rootPlan, "JSON_TABLE plan must either be a single path name or it must be rooted in parent-child relationship (OUTER or INNER)");
            }
            validateJsonTablePlan(ImmutableMap.of(rootPathName, rootColumns), ImmutableMap.of(rootPlanName, rootPlan), rootPlan);
        }

        private void validateJsonTablePlan(Map<String, List<JsonTableColumnDefinition>> actualNodes, Map<String, JsonTableSpecificPlan> planNodes, JsonTableSpecificPlan rootPlan)
        {
            Set<String> unhandledActualNodes = Sets.difference(actualNodes.keySet(), planNodes.keySet());
            if (!unhandledActualNodes.isEmpty()) {
                throw semanticException(INVALID_PLAN, rootPlan, "JSON_TABLE plan should contain all JSON paths available at each level of nesting. Paths not included: %s", String.join(", ", unhandledActualNodes));
            }
            Set<String> irrelevantPlanChildren = Sets.difference(planNodes.keySet(), actualNodes.keySet());
            if (!irrelevantPlanChildren.isEmpty()) {
                throw semanticException(INVALID_PLAN, rootPlan, "JSON_TABLE plan includes unavailable JSON path names: %s", String.join(", ", irrelevantPlanChildren));
            }

            // recurse into child nodes
            actualNodes.forEach((name, columns) -> {
                JsonTableSpecificPlan plan = planNodes.get(name);

                Map<String, List<JsonTableColumnDefinition>> actualChildren = columns.stream()
                        .filter(NestedColumns.class::isInstance)
                        .map(NestedColumns.class::cast)
                        .collect(toImmutableMap(
                                child -> child.getPathName()
                                        .orElseThrow(() -> semanticException(MISSING_PATH_NAME, child.getJsonPath(), "All JSON paths must be named when specific plan is given"))
                                        .getCanonicalValue(),
                                NestedColumns::getColumns));

                Map<String, JsonTableSpecificPlan> planChildren;
                if (plan instanceof PlanLeaf) {
                    planChildren = ImmutableMap.of();
                }
                else if (plan instanceof PlanParentChild planParentChild) {
                    planChildren = new HashMap<>();
                    getPlanSiblings(planParentChild.getChild(), planChildren);
                }
                else {
                    throw new IllegalStateException("unexpected JSON_TABLE plan node: " + plan.getClass().getSimpleName());
                }

                validateJsonTablePlan(actualChildren, planChildren, rootPlan);
            });
        }

        private void getPlanSiblings(JsonTableSpecificPlan plan, Map<String, JsonTableSpecificPlan> plansByName)
        {
            if (plan instanceof PlanLeaf planLeaf) {
                if (plansByName.put(planLeaf.getName().getCanonicalValue(), planLeaf) != null) {
                    throw semanticException(INVALID_PLAN, planLeaf, "Duplicate reference to JSON path name in sibling plan: %s", planLeaf.getName().getCanonicalValue());
                }
            }
            else if (plan instanceof PlanParentChild planParentChild) {
                if (plansByName.put(planParentChild.getParent().getName().getCanonicalValue(), planParentChild) != null) {
                    throw semanticException(INVALID_PLAN, planParentChild.getParent(), "Duplicate reference to JSON path name in sibling plan: %s", planParentChild.getParent().getName().getCanonicalValue());
                }
            }
            else if (plan instanceof PlanSiblings planSiblings) {
                for (JsonTableSpecificPlan sibling : planSiblings.getSiblings()) {
                    getPlanSiblings(sibling, plansByName);
                }
            }
        }

        // Per SQL standard ISO/IEC STANDARD 9075-2, p. 453, g), i), and p. 821, 2), b), when PLAN DEFAULT is specified, all nested paths must be named, but the root path does not have to be named.
        private void checkAllNestedPathsNamed(List<JsonTableColumnDefinition> columns)
        {
            List<NestedColumns> nestedColumns = columns.stream()
                    .filter(NestedColumns.class::isInstance)
                    .map(NestedColumns.class::cast)
                    .collect(toImmutableList());

            nestedColumns.forEach(definition -> {
                if (definition.getPathName().isEmpty()) {
                    throw semanticException(MISSING_PATH_NAME, definition.getJsonPath(), "All nested JSON paths must be named when default plan is given");
                }
            });

            nestedColumns.forEach(definition -> checkAllNestedPathsNamed(definition.getColumns()));
        }

        private void analyzeWindowDefinitions(QuerySpecification node, Scope scope)
        {
            for (WindowDefinition windowDefinition : node.getWindows()) {
                CanonicalizationAware<Identifier> canonicalName = canonicalizationAwareKey(windowDefinition.getName());

                if (analysis.getWindowDefinition(node, canonicalName) != null) {
                    throw semanticException(DUPLICATE_WINDOW_NAME, windowDefinition, "WINDOW name '%s' specified more than once", windowDefinition.getName());
                }

                ResolvedWindow resolvedWindow = resolveWindow(node, windowDefinition.getWindow());

                // Analyze window after it is resolved, because resolving might provide necessary information, e.g. ORDER BY necessary for frame analysis.
                // Analyze only newly introduced window properties. Properties of the referenced window have been already analyzed.
                analyzeWindow(node, resolvedWindow, scope, windowDefinition.getWindow());

                analysis.addWindowDefinition(node, canonicalName, resolvedWindow);
            }
        }

        private ResolvedWindow resolveWindow(QuerySpecification querySpecification, Window window)
        {
            return switch (window) {
                case WindowReference windowReference -> resolveWindowReference(querySpecification, windowReference);
                case WindowSpecification windowSpecification -> resolveWindowSpecification(querySpecification, windowSpecification);
            };
        }

        private ResolvedWindow resolveWindowReference(QuerySpecification querySpecification, WindowReference windowReference)
        {
            CanonicalizationAware<Identifier> canonicalName = canonicalizationAwareKey(windowReference.getName());
            ResolvedWindow referencedWindow = analysis.getWindowDefinition(querySpecification, canonicalName);
            if (referencedWindow == null) {
                throw semanticException(INVALID_WINDOW_REFERENCE, windowReference.getName(), "Cannot resolve WINDOW name %s", windowReference.getName());
            }

            return new ResolvedWindow(
                    referencedWindow.getPartitionBy(),
                    referencedWindow.getOrderBy(),
                    referencedWindow.getFrame(),
                    !referencedWindow.getPartitionBy().isEmpty(),
                    referencedWindow.getOrderBy().isPresent(),
                    referencedWindow.getFrame().isPresent());
        }

        private ResolvedWindow resolveWindowSpecification(QuerySpecification querySpecification, WindowSpecification windowSpecification)
        {
            if (windowSpecification.getExistingWindowName().isPresent()) {
                Identifier referencedName = windowSpecification.getExistingWindowName().get();
                CanonicalizationAware<Identifier> canonicalName = canonicalizationAwareKey(referencedName);
                ResolvedWindow referencedWindow = analysis.getWindowDefinition(querySpecification, canonicalName);
                if (referencedWindow == null) {
                    throw semanticException(INVALID_WINDOW_REFERENCE, referencedName, "Cannot resolve WINDOW name %s", referencedName);
                }

                // analyze dependencies between this window specification and referenced window specification
                if (!windowSpecification.getPartitionBy().isEmpty()) {
                    throw semanticException(INVALID_PARTITION_BY, windowSpecification.getPartitionBy().getFirst(), "WINDOW specification with named WINDOW reference cannot specify PARTITION BY");
                }
                if (windowSpecification.getOrderBy().isPresent() && referencedWindow.getOrderBy().isPresent()) {
                    throw semanticException(INVALID_ORDER_BY, windowSpecification.getOrderBy().get(), "Cannot specify ORDER BY if referenced named WINDOW specifies ORDER BY");
                }
                if (referencedWindow.getFrame().isPresent()) {
                    throw semanticException(INVALID_WINDOW_REFERENCE, windowSpecification.getExistingWindowName().get(), "Cannot reference named WINDOW containing frame specification");
                }

                // resolve window
                Optional<OrderBy> orderBy = windowSpecification.getOrderBy();
                boolean orderByInherited = false;
                if (orderBy.isEmpty() && referencedWindow.getOrderBy().isPresent()) {
                    orderBy = referencedWindow.getOrderBy();
                    orderByInherited = true;
                }

                List<Expression> partitionBy = windowSpecification.getPartitionBy();
                boolean partitionByInherited = false;
                if (!referencedWindow.getPartitionBy().isEmpty()) {
                    partitionBy = referencedWindow.getPartitionBy();
                    partitionByInherited = true;
                }

                Optional<WindowFrame> windowFrame = windowSpecification.getFrame();
                boolean frameInherited = false;
                if (windowFrame.isEmpty() && referencedWindow.getFrame().isPresent()) {
                    windowFrame = referencedWindow.getFrame();
                    frameInherited = true;
                }

                return new ResolvedWindow(partitionBy, orderBy, windowFrame, partitionByInherited, orderByInherited, frameInherited);
            }

            return new ResolvedWindow(windowSpecification.getPartitionBy(), windowSpecification.getOrderBy(), windowSpecification.getFrame(), false, false, false);
        }

        private void analyzeWindow(QuerySpecification querySpecification, ResolvedWindow window, Scope scope, Node originalNode)
        {
            ExpressionAnalysis expressionAnalysis = ExpressionAnalyzer.analyzeWindow(
                    session,
                    plannerContext,
                    statementAnalyzerFactory,
                    accessControl,
                    scope,
                    analysis,
                    WarningCollector.NOOP,
                    correlationSupport,
                    window,
                    originalNode);
            analysis.recordSubqueries(querySpecification, expressionAnalysis);
        }

        private void resolveFunctionCallAndMeasureWindows(QuerySpecification querySpecification)
        {
            ImmutableList.Builder<Expression> expressions = ImmutableList.builder();

            // SELECT expressions and ORDER BY expressions can contain window functions
            for (SelectItem item : querySpecification.getSelect().getSelectItems()) {
                if (item instanceof AllColumns allColumns) {
                    allColumns.getTarget().ifPresent(expressions::add);
                }
                else if (item instanceof SingleColumn singleColumn) {
                    expressions.add(singleColumn.getExpression());
                }
            }
            for (SortItem sortItem : getSortItemsFromOrderBy(querySpecification.getOrderBy())) {
                expressions.add(sortItem.getSortKey());
            }

            for (FunctionCall windowFunction : extractWindowFunctions(expressions.build())) {
                ResolvedWindow resolvedWindow = resolveWindow(querySpecification, windowFunction.getWindow().orElseThrow());
                analysis.setWindow(windowFunction, resolvedWindow);
            }

            for (WindowOperation measure : extractWindowMeasures(expressions.build())) {
                ResolvedWindow resolvedWindow = resolveWindow(querySpecification, measure.getWindow());
                analysis.setWindow(measure, resolvedWindow);
            }
        }

        private void analyzeWindowFunctionsAndMeasures(QuerySpecification node, List<Expression> outputExpressions, List<Expression> orderByExpressions)
        {
            analysis.setWindowFunctions(node, analyzeWindowFunctions(node, outputExpressions));
            analysis.setWindowMeasures(node, extractWindowMeasures(outputExpressions));
            if (node.getOrderBy().isPresent()) {
                OrderBy orderBy = node.getOrderBy().get();
                analysis.setOrderByWindowFunctions(orderBy, analyzeWindowFunctions(node, orderByExpressions));
                analysis.setOrderByWindowMeasures(orderBy, extractWindowMeasures(orderByExpressions));
            }
        }

        private List<FunctionCall> analyzeWindowFunctions(QuerySpecification node, List<Expression> expressions)
        {
            for (Expression expression : expressions) {
                WindowFunctionValidator.validate(expression, analysis);
            }

            List<FunctionCall> windowFunctions = extractWindowFunctions(expressions);

            for (FunctionCall windowFunction : windowFunctions) {
                // filter with window function is not supported yet
                if (windowFunction.getFilter().isPresent()) {
                    throw semanticException(NOT_SUPPORTED, node, "FILTER is not yet supported for window functions");
                }
                List<Expression> nestedWindowExpressions = new ArrayList<>(extractWindowExpressions(windowFunction.argumentValues()));
                windowFunction.getOrderBy().map(OrderBy::getChildren).map(ExpressionTreeUtils::extractWindowExpressions).ifPresent(nestedWindowExpressions::addAll);
                if (!nestedWindowExpressions.isEmpty()) {
                    throw semanticException(NESTED_WINDOW, nestedWindowExpressions.getFirst(), "Cannot nest window functions or row pattern measures inside window function arguments");
                }

                ResolvedWindow window = analysis.getWindow(windowFunction);
                // TODO get function requirements from window function metadata when we have it
                String name = windowFunction.getName().toString().toLowerCase(ENGLISH);
                if (name.equals("lag") || name.equals("lead")) {
                    if (window.getOrderBy().isEmpty()) {
                        throw semanticException(MISSING_ORDER_BY, (Node) windowFunction.getWindow().orElseThrow(), "%s function requires an ORDER BY window clause", windowFunction.getName());
                    }
                }
                if (DISALLOWED_WINDOW_FRAME_FUNCTIONS.contains(name) && window.getFrame().isPresent()) {
                    throw semanticException(INVALID_WINDOW_FRAME, window.getFrame().get(), "Cannot specify window frame for %s function", windowFunction.getName());
                }

                if (!WINDOW_VALUE_FUNCTIONS.contains(name) && windowFunction.getNullTreatment().isPresent()) {
                    throw semanticException(NULL_TREATMENT_NOT_ALLOWED, windowFunction, "Cannot specify null treatment clause for %s function", windowFunction.getName());
                }

                // the arguments as the call was bound, with the collations analysis aligned them to
                List<Type> argumentTypes = windowFunction.argumentValues().stream()
                        .map(argument -> Optional.ofNullable(analysis.getCoercion(argument)).orElseGet(() -> analysis.getType(argument)))
                        .collect(toImmutableList());

                ResolvedFunction resolvedFunction = functionResolver.resolveFunction(session, windowFunction.getName(), fromTypes(argumentTypes), accessControl);
                FunctionKind kind = resolvedFunction.functionKind();
                if (kind != AGGREGATE && kind != WINDOW) {
                    throw semanticException(FUNCTION_NOT_WINDOW, node, "Not a window function: %s", windowFunction.getName());
                }

                if (windowFunction.isDistinct() && kind != AGGREGATE) {
                    throw semanticException(NOT_SUPPORTED, node, "Only aggregation window functions with DISTINCT are supported: %s", windowFunction);
                }

                if (windowFunction.getOrderBy().isPresent() && kind != AGGREGATE) {
                    throw semanticException(NOT_SUPPORTED, windowFunction, "Only aggregation window functions with ORDER BY are supported");
                }
            }

            return windowFunctions;
        }

        private void analyzeHaving(QuerySpecification node, Scope scope)
        {
            if (node.getHaving().isPresent()) {
                Expression predicate = node.getHaving().get();

                List<Expression> windowExpressions = extractWindowExpressions(ImmutableList.of(predicate), session, functionResolver, accessControl);
                if (!windowExpressions.isEmpty()) {
                    throw semanticException(NESTED_WINDOW, windowExpressions.getFirst(), "HAVING clause cannot contain window functions or row pattern measures");
                }

                ExpressionAnalysis expressionAnalysis = analyzeExpression(predicate, scope);
                analysis.recordSubqueries(node, expressionAnalysis);

                Type predicateType = expressionAnalysis.getType(predicate);
                if (!predicateType.equals(BOOLEAN) && !predicateType.equals(UNKNOWN)) {
                    throw semanticException(TYPE_MISMATCH, predicate, "HAVING clause must evaluate to a boolean: actual type %s", predicateType);
                }

                analysis.setHaving(node, predicate);
            }
        }

        private void checkGroupingSetsCount(GroupBy node)
        {
            // If groupBy is distinct then crossProduct will be overestimated if there are duplicate grouping sets.
            int crossProduct = 1;
            for (GroupingElement element : node.getGroupingElements()) {
                try {
                    int product;
                    if (element instanceof SimpleGroupBy || element instanceof AutoGroupBy) {
                        product = 1;
                    }
                    else if (element instanceof GroupingSets groupingSets) {
                        product = switch (groupingSets.getType()) {
                            case CUBE -> {
                                int exponent = groupingSets.getSets().size();
                                if (exponent > 30) {
                                    throw new ArithmeticException();
                                }
                                yield 1 << exponent;
                            }
                            case ROLLUP -> groupingSets.getSets().size() + 1;
                            case EXPLICIT -> groupingSets.getSets().size();
                        };
                    }
                    else {
                        throw new UnsupportedOperationException("Unsupported grouping element type: " + element.getClass().getName());
                    }
                    crossProduct = Math.multiplyExact(crossProduct, product);
                }
                catch (ArithmeticException e) {
                    throw semanticException(
                            TOO_MANY_GROUPING_SETS,
                            node,
                            "GROUP BY has more than %s grouping sets but can contain at most %s",
                            Integer.MAX_VALUE,
                            getMaxGroupingSets(session));
                }
                if (crossProduct > getMaxGroupingSets(session)) {
                    throw semanticException(
                            TOO_MANY_GROUPING_SETS,
                            node,
                            "GROUP BY has %s grouping sets but can contain at most %s",
                            crossProduct,
                            getMaxGroupingSets(session));
                }
            }
        }

        private GroupingSetAnalysis analyzeGroupBy(QuerySpecification node, Scope scope, List<Expression> outputExpressions)
        {
            if (node.getGroupBy().isPresent()) {
                return analyzeGroupingElements(node, node.getGroupBy().get(), scope, outputExpressions);
            }

            GroupingSetAnalysis result = new GroupingSetAnalysis(ImmutableList.of(), ImmutableList.of(), ImmutableList.of(), ImmutableList.of(), ImmutableList.of());

            if (hasAggregates(node) || node.getHaving().isPresent()) {
                analysis.setGroupingSets(node, result);
            }

            return result;
        }

        // Analyzes the elements of a GROUP BY clause and registers a GroupingSetAnalysis
        // keyed by `node`. The `outputExpressions` list is used only for resolving ordinal
        // references and for the AUTO grouping element; callers without a SELECT list pass
        // an empty list, in which case those forms are not allowed.
        private GroupingSetAnalysis analyzeGroupingElements(Node node, GroupBy groupBy, Scope scope, List<Expression> outputExpressions)
        {
            ImmutableList.Builder<List<Set<FieldId>>> cubes = ImmutableList.builder();
            ImmutableList.Builder<List<Set<FieldId>>> rollups = ImmutableList.builder();
            ImmutableList.Builder<List<Set<FieldId>>> sets = ImmutableList.builder();
            ImmutableList.Builder<Expression> complexExpressions = ImmutableList.builder();
            ImmutableList.Builder<Expression> groupingExpressions = ImmutableList.builder();

            checkGroupingSetsCount(groupBy);
            for (GroupingElement groupingElement : groupBy.getGroupingElements()) {
                if (groupingElement instanceof SimpleGroupBy) {
                    for (Expression column : groupingElement.getExpressions()) {
                        // simple GROUP BY expressions allow ordinals or arbitrary expressions
                        if (column instanceof LongLiteral) {
                            long ordinal = ((LongLiteral) column).getParsedValue();
                            if (ordinal < 1 || ordinal > outputExpressions.size()) {
                                throw semanticException(INVALID_COLUMN_REFERENCE, column, "GROUP BY position %s is not in select list", ordinal);
                            }

                            column = outputExpressions.get(toIntExact(ordinal - 1));
                            verifyNoAggregateWindowOrGroupingFunctions(session, functionResolver, accessControl, column, "GROUP BY clause");
                        }
                        else {
                            verifyNoAggregateWindowOrGroupingFunctions(session, functionResolver, accessControl, column, "GROUP BY clause");
                            analyzeExpression(column, scope);
                        }

                        ResolvedField field = analysis.getColumnReferenceFields().get(NodeRef.of(column));
                        if (field != null) {
                            sets.add(ImmutableList.of(ImmutableSet.of(field.getFieldId())));
                        }
                        else {
                            analysis.recordSubqueries(node, analyzeExpression(column, scope));
                            complexExpressions.add(column);
                        }

                        groupingExpressions.add(column);
                    }
                }
                else if (groupingElement instanceof AutoGroupBy) {
                    // AUTO derives its grouping columns from the SELECT list. Callers without
                    // one (e.g. PIVOT) must not silently degrade to GROUP BY ().
                    if (outputExpressions.isEmpty()) {
                        throw semanticException(NOT_SUPPORTED, groupingElement, "GROUP BY AUTO is not supported in %s", node instanceof Pivot ? "PIVOT" : "this context");
                    }
                    // Analyze non-aggregation outputs
                    for (Expression column : outputExpressions) {
                        if (containsAggregation(column, this::getResolvedFunction)) {
                            continue;
                        }
                        verifyNoAggregateWindowOrGroupingFunctions(session, functionResolver, accessControl, column, "GROUP BY clause");
                        analyzeExpression(column, scope);

                        ResolvedField field = analysis.getColumnReferenceFields().get(NodeRef.of(column));
                        if (field != null) {
                            sets.add(ImmutableList.of(ImmutableSet.of(field.getFieldId())));
                        }
                        else {
                            analysis.recordSubqueries(node, analyzeExpression(column, scope));
                            complexExpressions.add(column);
                        }

                        groupingExpressions.add(column);
                    }
                }
                else if (groupingElement instanceof GroupingSets element) {
                    for (Expression column : groupingElement.getExpressions()) {
                        analyzeExpression(column, scope);
                        if (!analysis.getColumnReferences().contains(NodeRef.of(column))) {
                            throw semanticException(INVALID_COLUMN_REFERENCE, column, "GROUP BY expression must be a column reference: %s", column);
                        }

                        groupingExpressions.add(column);
                    }

                    List<Set<FieldId>> groupingSets = element.getSets().stream()
                            .map(set -> set.stream()
                                    .map(NodeRef::of)
                                    .map(analysis.getColumnReferenceFields()::get)
                                    .map(ResolvedField::getFieldId)
                                    .collect(toImmutableSet()))
                            .collect(toImmutableList());

                    switch (element.getType()) {
                        case CUBE -> cubes.add(groupingSets);
                        case ROLLUP -> rollups.add(groupingSets);
                        case EXPLICIT -> sets.add(groupingSets);
                    }
                }
            }

            List<Expression> expressions = groupingExpressions.build();
            for (Expression expression : expressions) {
                Type type = analysis.getType(expression);
                if (!type.isComparable()) {
                    throw semanticException(TYPE_MISMATCH, node, "%s is not comparable, and therefore cannot be used in GROUP BY", type);
                }
                requireCollation(expression);
                recordKeyComparisonType(expression);
            }

            GroupingSetAnalysis groupingSets = new GroupingSetAnalysis(expressions, cubes.build(), rollups.build(), sets.build(), complexExpressions.build());
            analysis.setGroupingSets(node, groupingSets);

            return groupingSets;
        }

        private boolean hasAggregates(QuerySpecification node)
        {
            List<Node> toExtract = ImmutableList.<Node>builder()
                    .addAll(node.getSelect().getSelectItems())
                    .addAll(getSortItemsFromOrderBy(node.getOrderBy()))
                    .build();

            List<FunctionCall> aggregates = extractAggregateFunctions(toExtract, session, functionResolver, accessControl);

            return !aggregates.isEmpty();
        }

        private Scope computeAndAssignOutputScope(QuerySpecification node, Optional<Scope> scope, Scope sourceScope)
        {
            ImmutableList.Builder<Field> outputFields = ImmutableList.builder();

            for (SelectItem item : node.getSelect().getSelectItems()) {
                if (item instanceof AllColumns allColumns) {
                    List<Field> fields = analysis.getSelectAllResultFields(allColumns);
                    checkNotNull(fields, "output fields is null for select item %s", item);
                    for (int i = 0; i < fields.size(); i++) {
                        Field field = fields.get(i);

                        Optional<String> name;
                        if (!allColumns.getAliases().isEmpty()) {
                            name = Optional.of(allColumns.getAliases().get(i).getCanonicalValue());
                        }
                        else {
                            name = field.getName();
                        }

                        // * stands for references to the columns (ISO/IEC 9075-2 7.16 SR 7), so a literal
                        // column is implicit, as it is when named
                        Field newField = Field.newUnqualified(name, field.getType(), field.getOriginTable(), field.getOriginBranch(), field.getOriginColumnName(), false)
                                .rebuild()
                                .collation(field.getCollation()
                                        .map(CollationShape::asReference)
                                        .filter(shape -> !shape.equals(CollationShapes.implicit(field.getType()))))
                                .build();
                        analysis.addSourceColumns(newField, analysis.getSourceColumns(field));
                        outputFields.add(newField);
                    }
                }
                else if (item instanceof SingleColumn column) {
                    Expression expression = column.getExpression();
                    Optional<Identifier> field = column.getAlias();

                    Optional<QualifiedObjectName> originTable = Optional.empty();
                    Optional<String> originBranch = Optional.empty();
                    Optional<String> originColumn = Optional.empty();
                    QualifiedName name = null;

                    if (expression instanceof Identifier identifier) {
                        name = QualifiedName.of(identifier.getValue());
                    }
                    else if (expression instanceof DereferenceExpression dereferenceExpression) {
                        name = DereferenceExpression.getQualifiedName(dereferenceExpression);
                    }

                    if (name != null) {
                        List<Field> matchingFields = sourceScope.getRelationType().resolveFields(name);
                        if (!matchingFields.isEmpty()) {
                            originTable = matchingFields.get(0).getOriginTable();
                            originBranch = matchingFields.get(0).getOriginBranch();
                            originColumn = matchingFields.get(0).getOriginColumnName();
                        }
                    }

                    if (field.isEmpty()) {
                        if (name != null) {
                            field = Optional.of(getLast(name.getOriginalParts()));
                        }
                    }

                    Field newField = Field.newUnqualified(field.map(Identifier::getValue), analysis.getType(expression), originTable, originBranch, originColumn, column.getAlias().isPresent()) // TODO don't use analysis as a side-channel. Use outputExpressions to look up the type
                            .rebuild()
                            .collation(analysis.getFieldCollation(expression))
                            .build();
                    if (originTable.isPresent()) {
                        analysis.addSourceColumns(newField, ImmutableSet.of(new SourceColumn(originTable.get(), originColumn.orElseThrow())));
                    }
                    else {
                        analysis.addSourceColumns(newField, analysis.getExpressionSourceColumns(expression));
                    }
                    outputFields.add(newField);
                }
                else {
                    throw new IllegalArgumentException("Unsupported SelectItem type: " + item.getClass().getName());
                }
            }

            return createAndAssignScope(node, scope, outputFields.build());
        }

        private Scope computeAndAssignOrderByScope(OrderBy node, Scope sourceScope, Scope outputScope)
        {
            // ORDER BY should "see" both output and FROM fields during initial analysis and non-aggregation query planning
            Scope orderByScope = Scope.builder()
                    .withParent(sourceScope)
                    .withRelationType(outputScope.getRelationId(), outputScope.getRelationType())
                    .build();
            analysis.setScope(node, orderByScope);
            return orderByScope;
        }

        private List<Expression> analyzeSelect(QuerySpecification node, Scope scope)
        {
            ImmutableList.Builder<Expression> outputExpressionBuilder = ImmutableList.builder();
            ImmutableList.Builder<SelectExpression> selectExpressionBuilder = ImmutableList.builder();

            for (SelectItem item : node.getSelect().getSelectItems()) {
                if (item instanceof AllColumns allColumns) {
                    analyzeSelectAllColumns(allColumns, node, scope, outputExpressionBuilder, selectExpressionBuilder);
                }
                else if (item instanceof SingleColumn singleColumn) {
                    analyzeSelectSingleColumn(singleColumn, node, scope, outputExpressionBuilder, selectExpressionBuilder);
                }
                else {
                    throw new IllegalArgumentException("Unsupported SelectItem type: " + item.getClass().getName());
                }
            }
            analysis.setSelectExpressions(node, selectExpressionBuilder.build());

            return outputExpressionBuilder.build();
        }

        private void analyzeSelectAllColumns(
                AllColumns allColumns,
                QuerySpecification node,
                Scope scope,
                ImmutableList.Builder<Expression> outputExpressionBuilder,
                ImmutableList.Builder<SelectExpression> selectExpressionBuilder)
        {
            // expand * and expression.*
            if (allColumns.getTarget().isPresent()) {
                // analyze AllColumns with target expression (expression.*)
                Expression expression = allColumns.getTarget().get();

                QualifiedName prefix = asQualifiedName(expression);
                if (prefix != null) {
                    // analyze prefix as an 'asterisked identifier chain' first: a relation alias
                    // always takes precedence over a JSON accessor chain reading the same name
                    Optional<AsteriskedIdentifierChainBasis> identifierChainBasis = scope.resolveAsteriskedIdentifierChainBasis(prefix, allColumns);
                    if (identifierChainBasis.isPresent() && identifierChainBasis.get().getBasisType() == TABLE) {
                        RelationType relationType = identifierChainBasis.get().getRelationType().orElseThrow();
                        List<Field> requestedFields = relationType.resolveVisibleFieldsWithRelationPrefix(Optional.of(prefix));
                        List<Field> fields = filterInaccessibleFields(requestedFields);
                        if (fields.isEmpty()) {
                            if (!requestedFields.isEmpty()) {
                                throw semanticException(TABLE_NOT_FOUND, allColumns, "Relation not found or not allowed");
                            }
                            throw semanticException(COLUMN_NOT_FOUND, allColumns, "SELECT * not allowed from relation that has no columns");
                        }
                        boolean local = scope.isLocalScope(identifierChainBasis.get().getScope().orElseThrow());
                        analyzeAllColumnsFromTable(
                                fields,
                                allColumns,
                                node,
                                local ? scope : identifierChainBasis.get().getScope().get(),
                                outputExpressionBuilder,
                                selectExpressionBuilder,
                                relationType,
                                local);
                        return;
                    }
                    if (tryAnalyzeJsonWildcardSelectAll(expression, allColumns, scope, outputExpressionBuilder, selectExpressionBuilder)) {
                        return;
                    }
                    if (identifierChainBasis.isEmpty()) {
                        throw semanticException(TABLE_NOT_FOUND, allColumns, "Unable to resolve reference %s", prefix);
                    }
                }
                else if (tryAnalyzeJsonWildcardSelectAll(expression, allColumns, scope, outputExpressionBuilder, selectExpressionBuilder)) {
                    return;
                }
                // identifierChainBasis.get().getBasisType == FIELD or target expression isn't a QualifiedName
                analyzeAllFieldsFromRowTypeExpression(expression, allColumns, node, scope, outputExpressionBuilder, selectExpressionBuilder);
            }
            else {
                // analyze AllColumns without target expression ('*')
                if (!allColumns.getAliases().isEmpty()) {
                    throw semanticException(NOT_SUPPORTED, allColumns, "Column aliases not supported");
                }

                List<Field> requestedFields = (List<Field>) scope.getRelationType().getVisibleFields();
                List<Field> fields = filterInaccessibleFields(requestedFields);
                if (fields.isEmpty()) {
                    if (node.getFrom().isEmpty()) {
                        throw semanticException(COLUMN_NOT_FOUND, allColumns, "SELECT * not allowed in queries without FROM clause");
                    }
                    if (!requestedFields.isEmpty()) {
                        throw semanticException(TABLE_NOT_FOUND, allColumns, "Relation not found or not allowed");
                    }
                    throw semanticException(COLUMN_NOT_FOUND, allColumns, "SELECT * not allowed from relation that has no columns");
                }

                analyzeAllColumnsFromTable(fields, allColumns, node, scope, outputExpressionBuilder, selectExpressionBuilder, scope.getRelationType(), true);
            }
        }

        private List<Field> filterInaccessibleFields(List<Field> fields)
        {
            if (!SystemSessionProperties.isHideInaccessibleColumns(session)) {
                return fields;
            }

            ImmutableSet.Builder<Field> accessibleFields = ImmutableSet.builder();

            // collect fields by table
            ListMultimap<QualifiedObjectName, Field> tableFieldsMap = ArrayListMultimap.create();
            fields.forEach(field -> {
                Optional<QualifiedObjectName> originTable = field.getOriginTable();
                if (originTable.isPresent()) {
                    tableFieldsMap.put(originTable.get(), field);
                }
                else {
                    // keep anonymous fields accessible
                    accessibleFields.add(field);
                }
            });

            tableFieldsMap.asMap().forEach((table, tableFields) -> {
                Set<String> accessibleColumns = accessControl.filterColumns(
                                session.toSecurityContext(),
                                table.catalogName(),
                                ImmutableMap.of(
                                        table.asSchemaTableName(), tableFields.stream()
                                                .map(field -> field.getOriginColumnName().get())
                                                .collect(toImmutableSet())))
                        .getOrDefault(table.asSchemaTableName(), ImmutableSet.of());
                accessibleFields.addAll(tableFields.stream()
                        .filter(field -> accessibleColumns.contains(field.getOriginColumnName().get()))
                        .collect(toImmutableList()));
            });

            return fields.stream()
                    .filter(accessibleFields.build()::contains)
                    .collect(toImmutableList());
        }

        private void analyzeAllColumnsFromTable(
                List<Field> fields,
                AllColumns allColumns,
                QuerySpecification node,
                Scope scope,
                ImmutableList.Builder<Expression> outputExpressionBuilder,
                ImmutableList.Builder<SelectExpression> selectExpressionBuilder,
                RelationType relationType,
                boolean local)
        {
            if (!allColumns.getAliases().isEmpty()) {
                validateColumnAliasesCount(allColumns.getAliases(), fields.size());
            }

            ImmutableList.Builder<Field> itemOutputFieldBuilder = ImmutableList.builder();

            for (int i = 0; i < fields.size(); i++) {
                Field field = fields.get(i);
                Expression fieldExpression;
                if (local) {
                    fieldExpression = new FieldReference(relationType.indexOf(field));
                }
                else {
                    if (field.getName().isEmpty()) {
                        throw semanticException(NOT_SUPPORTED, node.getSelect(), "SELECT * from outer scope table not supported with anonymous columns");
                    }
                    checkState(field.getRelationAlias().isPresent(), "missing relation alias");
                    fieldExpression = new DereferenceExpression(DereferenceExpression.from(field.getRelationAlias().get()), new Identifier(field.getName().get()));
                }
                analyzeExpression(fieldExpression, scope);
                outputExpressionBuilder.add(fieldExpression);
                selectExpressionBuilder.add(new SelectExpression(fieldExpression, Optional.empty()));

                Optional<String> alias = field.getName();
                if (!allColumns.getAliases().isEmpty()) {
                    alias = Optional.of(allColumns.getAliases().get(i).getValue());
                }

                Field newField = field.rebuild()
                        .name(alias)
                        .hidden(false)
                        .aliased(!allColumns.getAliases().isEmpty() || field.isAliased())
                        .build();
                itemOutputFieldBuilder.add(newField);
                analysis.addSourceColumns(newField, analysis.getSourceColumns(field));

                Type type = field.getType();
                if (node.getSelect().isDistinct() && !type.isComparable()) {
                    throw semanticException(TYPE_MISMATCH, node.getSelect(), "DISTINCT can only be applied to comparable types (actual: %s)", type);
                }
                if (node.getSelect().isDistinct()) {
                    Optional<Collated> none = field.getCollation().flatMap(CollationShape::firstNone);
                    if (none.isPresent()) {
                        throw semanticException(COLLATION_MISMATCH, node.getSelect(), "Collations %s of column %s conflict in DISTINCT; use COLLATE to choose a collation", none.get().conflicting(), field.getName().orElse(String.valueOf(i + 1)));
                    }
                    recordKeyComparisonType(fieldExpression);
                }
            }
            analysis.setSelectAllResultFields(allColumns, itemOutputFieldBuilder.build());
        }

        private boolean tryAnalyzeJsonWildcardSelectAll(
                Expression target,
                AllColumns allColumns,
                Scope scope,
                ImmutableList.Builder<Expression> outputExpressionBuilder,
                ImmutableList.Builder<SelectExpression> selectExpressionBuilder)
        {
            if (!isJsonWildcardCandidate(target, scope)) {
                return false;
            }
            if (!allColumns.getAliases().isEmpty()) {
                validateColumnAliasesCount(allColumns.getAliases(), 1);
            }

            boolean registered = ExpressionAnalyzer.analyzeJsonWildcardAccessor(
                    session,
                    plannerContext,
                    statementAnalyzerFactory,
                    accessControl,
                    scope,
                    analysis,
                    target,
                    warningCollector,
                    correlationSupport);
            if (!registered) {
                return false;
            }

            Optional<String> fieldName = allColumns.getAliases().isEmpty()
                    ? Optional.empty()
                    : Optional.of(allColumns.getAliases().getFirst().getValue());
            outputExpressionBuilder.add(target);
            selectExpressionBuilder.add(new SelectExpression(target, Optional.of(ImmutableList.of(target))));
            analysis.setSelectAllResultFields(allColumns, ImmutableList.of(Field.newUnqualified(fieldName, VARCHAR)));
            return true;
        }

        private static boolean isJsonWildcardCandidate(Expression target, Scope scope)
        {
            return JsonAccessorChain.walkForWildcard(target)
                    .map(chain -> resolvesToJsonColumn(target, chain.prefix(), scope))
                    .orElse(false);
        }

        private static boolean resolvesToJsonColumn(Expression target, List<Identifier> prefix, Scope scope)
        {
            for (int prefixLength = prefix.size(); prefixLength >= 1; prefixLength--) {
                Optional<ResolvedField> resolved = scope.tryResolveField(target, QualifiedName.of(prefix.subList(0, prefixLength)));
                if (resolved.isEmpty()) {
                    continue;
                }
                return resolved.get().getType().equals(JSON);
            }
            return false;
        }

        private void analyzeAllFieldsFromRowTypeExpression(
                Expression expression,
                AllColumns allColumns,
                QuerySpecification node,
                Scope scope,
                ImmutableList.Builder<Expression> outputExpressionBuilder,
                ImmutableList.Builder<SelectExpression> selectExpressionBuilder)
        {
            ImmutableList.Builder<Field> itemOutputFieldBuilder = ImmutableList.builder();

            ExpressionAnalysis expressionAnalysis = analyzeExpression(expression, scope);
            Type type = expressionAnalysis.getType(expression);
            if (!(type instanceof RowType rowType)) {
                throw semanticException(TYPE_MISMATCH, node.getSelect(), "expected expression of type Row");
            }
            int referencedFieldsCount = rowType.getFields().size();
            if (!allColumns.getAliases().isEmpty()) {
                validateColumnAliasesCount(allColumns.getAliases(), referencedFieldsCount);
            }
            analysis.recordSubqueries(node, expressionAnalysis);

            ImmutableList.Builder<Expression> unfoldedExpressionsBuilder = ImmutableList.builder();
            for (int i = 0; i < referencedFieldsCount; i++) {
                Expression outputExpression = new SubscriptExpression(expression, new LongLiteral("" + (i + 1)));
                outputExpressionBuilder.add(outputExpression);
                analyzeExpression(outputExpression, scope);
                unfoldedExpressionsBuilder.add(outputExpression);

                Type outputExpressionType = rowType.getFields().get(i).getType();
                if (node.getSelect().isDistinct() && !outputExpressionType.isComparable()) {
                    throw semanticException(TYPE_MISMATCH, node.getSelect(), "DISTINCT can only be applied to comparable types (actual: %s)", rowType.getFields().get(i).getType());
                }

                Optional<String> name = rowType.getFields().get(i).getName();
                if (!allColumns.getAliases().isEmpty()) {
                    name = Optional.of(allColumns.getAliases().get(i).getValue());
                }
                itemOutputFieldBuilder.add(Field.newUnqualified(name, outputExpressionType));
            }
            selectExpressionBuilder.add(new SelectExpression(expression, Optional.of(unfoldedExpressionsBuilder.build())));
            analysis.setSelectAllResultFields(allColumns, itemOutputFieldBuilder.build());
        }

        private void analyzeSelectSingleColumn(
                SingleColumn singleColumn,
                QuerySpecification node,
                Scope scope,
                ImmutableList.Builder<Expression> outputExpressionBuilder,
                ImmutableList.Builder<SelectExpression> selectExpressionBuilder)
        {
            Expression expression = singleColumn.getExpression();
            ExpressionAnalysis expressionAnalysis = analyzeExpression(expression, scope);
            analysis.recordSubqueries(node, expressionAnalysis);
            outputExpressionBuilder.add(expression);
            selectExpressionBuilder.add(new SelectExpression(expression, Optional.empty()));

            Type type = expressionAnalysis.getType(expression);
            if (node.getSelect().isDistinct()) {
                requireCollation(expression);
                recordKeyComparisonType(expression);
            }
            if (node.getSelect().isDistinct() && !type.isComparable()) {
                throw semanticException(
                        TYPE_MISMATCH,
                        node.getSelect(),
                        "DISTINCT can only be applied to comparable types (actual: %s): %s",
                        type,
                        expression);
            }
        }

        private void analyzeWhere(Node node, Scope scope, Expression predicate)
        {
            verifyNoAggregateWindowOrGroupingFunctions(session, functionResolver, accessControl, predicate, "WHERE clause");

            ExpressionAnalysis expressionAnalysis = analyzeExpression(predicate, scope);
            analysis.recordSubqueries(node, expressionAnalysis);

            Type predicateType = expressionAnalysis.getType(predicate);
            if (!predicateType.equals(BOOLEAN)) {
                if (!predicateType.equals(UNKNOWN)) {
                    throw semanticException(TYPE_MISMATCH, predicate, "WHERE clause must evaluate to a boolean: actual type %s", predicateType);
                }
                // coerce null to boolean
                analysis.addCoercion(predicate, BOOLEAN);
            }

            analysis.setWhere(node, predicate);
        }

        private Scope analyzeFrom(QuerySpecification node, Optional<Scope> scope)
        {
            if (node.getFrom().isPresent()) {
                return process(node.getFrom().get(), scope);
            }

            Scope result = createScope(scope);
            analysis.setImplicitFromScope(node, result);
            return result;
        }

        private void analyzeGroupingOperations(QuerySpecification node, List<Expression> outputExpressions, List<Expression> orderByExpressions)
        {
            List<GroupingOperation> groupingOperations = extractExpressions(Iterables.concat(outputExpressions, orderByExpressions), GroupingOperation.class);
            boolean isGroupingOperationPresent = !groupingOperations.isEmpty();

            if (isGroupingOperationPresent && node.getGroupBy().isEmpty()) {
                throw semanticException(
                        MISSING_GROUP_BY,
                        node,
                        "A GROUPING() operation can only be used with a corresponding GROUPING SET/CUBE/ROLLUP/GROUP BY clause");
            }

            analysis.setGroupingOperations(node, groupingOperations);
        }

        private void analyzeAggregations(
                QuerySpecification node,
                Scope sourceScope,
                Optional<Scope> orderByScope,
                GroupingSetAnalysis groupByAnalysis,
                List<Expression> outputExpressions,
                List<Expression> orderByExpressions)
        {
            checkState(orderByExpressions.isEmpty() || orderByScope.isPresent(), "non-empty orderByExpressions list without orderByScope provided");

            List<FunctionCall> aggregates = extractAggregateFunctions(Iterables.concat(outputExpressions, orderByExpressions), session, functionResolver, accessControl);
            analysis.setAggregates(node, aggregates);

            if (analysis.isAggregation(node)) {
                // ensure SELECT, ORDER BY and HAVING are constant with respect to group
                // e.g, these are all valid expressions:
                //     SELECT f(a) GROUP BY a
                //     SELECT f(a + 1) GROUP BY a + 1
                //     SELECT a + sum(b) GROUP BY a
                List<Expression> distinctGroupingColumns = ImmutableSet.copyOf(groupByAnalysis.getOriginalExpressions()).asList();

                verifySourceAggregations(distinctGroupingColumns, sourceScope, outputExpressions, session, plannerContext, accessControl, analysis);
                if (!orderByExpressions.isEmpty()) {
                    verifyOrderByAggregations(distinctGroupingColumns, sourceScope, orderByScope.orElseThrow(), orderByExpressions, session, plannerContext, accessControl, analysis);
                }
            }
        }

        private RelationType analyzeView(
                Query query,
                QualifiedObjectName name,
                Optional<String> catalog,
                Optional<String> schema,
                Optional<Identity> owner,
                List<CatalogSchemaName> path,
                Table node)
        {
            try {
                // run view as view owner if set; otherwise, run as session user
                Identity identity;
                AccessControl viewAccessControl;
                if (owner.isPresent()) {
                    identity = Identity.from(owner.get())
                            .withGroups(groupProvider.getGroups(owner.get().getUser()))
                            .build();
                    if (owner.get().getUser().equals(session.getIdentity().getUser())) {
                        // View owner does not need GRANT OPTION to grant access themselves
                        viewAccessControl = accessControl;
                    }
                    else {
                        viewAccessControl = new ViewAccessControl(accessControl);
                    }
                }
                else {
                    identity = session.getIdentity();
                    viewAccessControl = accessControl;
                }

                Session viewSession = session.createViewSession(catalog, schema, identity, path);

                StatementAnalyzer analyzer = statementAnalyzerFactory
                        .withSpecializedAccessControl(viewAccessControl)
                        .createStatementAnalyzer(analysis, viewSession, warningCollector, CorrelationSupport.ALLOWED);
                Scope queryScope = analyzer.analyze(query);
                return queryScope.getRelationType().withAlias(name.objectName(), null);
            }
            catch (RuntimeException e) {
                ErrorCode errorCode = toFailure(e).errorCode();
                if (errorCode.getType() == USER_ERROR) {
                    throw semanticException(INVALID_VIEW, node, e, "Failed analyzing stored view '%s': %s", name, e.getMessage());
                }
                throw new TrinoException(() -> errorCode, extractLocation(node), format("Failed analyzing stored view '%s': %s", name, e.getMessage()), e);
            }
        }

        private Query parseView(String view, QualifiedObjectName name, Node node)
        {
            try {
                return (Query) sqlParser.createStatement(view, TypeDescriptorTranslator::normalizeStoredIntervalType);
            }
            catch (ParsingException e) {
                throw semanticException(INVALID_VIEW, node, e, "Failed parsing stored view '%s': %s", name, e.getMessage());
            }
        }

        // whether a view query's output field no longer has the collations of the stored column type
        private static boolean viewColumnCollationsDiffer(Field field, Type storedType)
        {
            return collationsDiffer(field.getType(), storedType) || field.getCollation().flatMap(CollationShape::firstNone).isPresent();
        }

        // whether two types differ in the collation of a string they contain: corresponding
        // varchar types with different collations, or a collated varchar opposite another type,
        // such as a char, which has no collation
        private static boolean collationsDiffer(Type first, Type second)
        {
            if (first instanceof VarcharType firstVarchar && second instanceof VarcharType secondVarchar) {
                return !firstVarchar.getCollation().equals(secondVarchar.getCollation());
            }
            if (first instanceof VarcharType || second instanceof VarcharType) {
                return hasNonDefaultCollation(first) || hasNonDefaultCollation(second);
            }
            List<Type> firstParameters = first.getTypeParameters();
            List<Type> secondParameters = second.getTypeParameters();
            if (firstParameters.size() != secondParameters.size()) {
                return hasNonDefaultCollation(first) != hasNonDefaultCollation(second);
            }
            for (int i = 0; i < firstParameters.size(); i++) {
                if (collationsDiffer(firstParameters.get(i), secondParameters.get(i))) {
                    return true;
                }
            }
            return false;
        }

        private Optional<String> checkViewStaleness(List<ViewColumn> columns, Collection<Field> fields, QualifiedObjectName name, Node node)
        {
            if (columns.size() != fields.size()) {
                return Optional.of(format(
                        "stored view column count (%s) does not match column count derived from the view query analysis (%s)",
                        columns.size(),
                        fields.size()));
            }

            List<Field> fieldList = ImmutableList.copyOf(fields);
            for (int i = 0; i < columns.size(); i++) {
                ViewColumn column = columns.get(i);
                Type type = getViewColumnType(column, name, node);
                Field field = fieldList.get(i);
                if (field.getName().isEmpty()) {
                    return Optional.of(format(
                            "a column of type %s projected from query view at position %s has no name",
                            field.getType(),
                            i));
                }
                String fieldName = field.getName().orElseThrow();
                if (!column.name().equalsIgnoreCase(fieldName)) {
                    return Optional.of(format(
                            "column [%s] of type %s projected from query view at position %s has a different name from column [%s] of type %s stored in view definition",
                            fieldName,
                            field.getType(),
                            i,
                            column.name(),
                            type));
                }
                if (!typeCoercion.isStoreAssignable(field.getType(), type)) {
                    return Optional.of(format(
                            "column [%s] of type %s projected from query view at position %s cannot be coerced to column [%s] of type %s stored in view definition",
                            fieldName,
                            field.getType(),
                            i,
                            column.name(),
                            type));
                }
                // the stored type's collations are how the view's users compare the column, so the
                // query must still produce them; store assignment would otherwise replace them silently
                if (viewColumnCollationsDiffer(field, type)) {
                    return Optional.of(format(
                            "column [%s] of type %s projected from query view at position %s has different collations from column [%s] of type %s stored in view definition",
                            fieldName,
                            field.getType(),
                            i,
                            column.name(),
                            type));
                }
            }

            return Optional.empty();
        }

        private Type getViewColumnType(ViewColumn column, QualifiedObjectName name, Node node)
        {
            try {
                return plannerContext.getTypeManager().fromPersistedSqlType(column.type().getId());
            }
            catch (TypeNotFoundException e) {
                throw semanticException(INVALID_VIEW, node, e, "Unknown type '%s' for column '%s' in view: %s", column.type(), column.name(), name);
            }
        }

        /// Requires a sort, grouping, or partitioning key to have a collation.
        // whether comparing values of the shape needs no collation work: no SQL-session collation
        // takes precedence over the default collation of every contained string (ISO/IEC 9075-2 9.15 SR 4)
        private boolean isTrivialComparison(CollationShape shape, Type type)
        {
            return CollationShapes.isTrivial(shape, type) && (session.getCollation().isEmpty() || CollationShapes.implicit(type) == CollationShape.Opaque.OPAQUE);
        }

        /// Records the type a grouping, partitioning, or sort key of a query is compared in under a
        /// SQL-session collation, which takes precedence over the key's implicit and coercible
        /// collations (ISO/IEC 9075-2 9.15 SR 4). The key's value keeps its type.
        private void recordKeyComparisonType(Expression key)
        {
            Optional<Collation> sessionCollation = session.getCollation();
            if (sessionCollation.isEmpty()) {
                return;
            }
            Type type = analysis.getType(key);
            CollationShape shape = analysis.getFieldCollation(key)
                    .map(recorded -> CollationShapes.reconcile(recorded, type))
                    .orElseGet(() -> CollationShapes.implicit(type));
            rejectCharUnderSessionCollation(key, ImmutableList.of(shape), ImmutableList.of(type));
            CollationShape determined;
            try {
                determined = CollationSemantics.determineShapes(ImmutableList.of(shape), sessionCollation);
            }
            catch (CollationSemantics.CollationConflictException e) {
                throw semanticException(COLLATION_MISMATCH, key, "Collations conflict in %s; use COLLATE to choose a collation", key);
            }
            Type comparisonType = CollationShapes.applyTo(type, determined, plannerContext.getTypeManager());
            if (!comparisonType.equals(type)) {
                analysis.addKeyComparisonType(key, comparisonType);
            }
        }

        private static boolean containsChar(Type type)
        {
            return type instanceof CharType || type.getTypeParameters().stream().anyMatch(parameter -> containsChar(parameter));
        }

        // a table argument is partitioned and ordered by its columns' own collations, which a column
        // reference cannot change with COLLATE, so a SQL-session collation that would compare them
        // otherwise (ISO/IEC 9075-2 9.15 SR 4) is not supported; one that agrees with them is
        private void rejectTableFunctionKeyUnderSessionCollation(Expression column, Type type, String clause)
        {
            Optional<Collation> sessionCollation = session.getCollation();
            if (sessionCollation.isEmpty()) {
                return;
            }
            CollationShape shape = CollationShapes.implicit(type);
            boolean differs = (containsChar(type) && !sessionCollation.get().isDefault())
                    || (shape != CollationShape.Opaque.OPAQUE
                    && !CollationShapes.applyTo(type, CollationSemantics.determineShapes(ImmutableList.of(shape), sessionCollation), plannerContext.getTypeManager()).equals(type));
            if (differs) {
                throw semanticException(NOT_SUPPORTED, column, "Table argument %s of strings is not supported under the SQL-session collation %s, which differs from the column's collation", clause, sessionCollation.get().name());
            }
        }

        // fails when a char, which has no collation and compares code points, would be compared
        // under a SQL-session collation other than the default
        private void rejectCharUnderSessionCollation(Node anchor, List<CollationShape> shapes, List<Type> types)
        {
            if (session.getCollation().filter(collation -> !collation.isDefault()).isPresent() && CollationShapes.charUnderSessionCollation(shapes, types)) {
                throw semanticException(NOT_SUPPORTED, anchor, "A char cannot be compared under the SQL-session collation %s; cast it to varchar", session.getCollation().orElseThrow().name());
            }
        }

        private void requireCollation(Expression expression)
        {
            requireCollation(expression, expression);
        }

        // fails when the strings of an expression combine into no collation, reporting the node the
        // query spells it with, such as the ordinal of ORDER BY 1
        private void requireCollation(Expression expression, Expression written)
        {
            if (analysis.isUncollated(expression)) {
                throw semanticException(COLLATION_MISMATCH, written, "Collations conflict in %s; use COLLATE to choose a collation", written instanceof LongLiteral ? "ORDER BY " + written : written);
            }
        }

        private ExpressionAnalysis analyzeExpression(Expression expression, Scope scope)
        {
            return ExpressionAnalyzer.analyzeExpression(
                    session,
                    plannerContext,
                    statementAnalyzerFactory,
                    accessControl,
                    scope,
                    analysis,
                    expression,
                    warningCollector,
                    correlationSupport);
        }

        private ExpressionAnalysis analyzeExpression(Expression expression, Scope scope, CorrelationSupport correlationSupport)
        {
            return ExpressionAnalyzer.analyzeExpression(
                    session,
                    plannerContext,
                    statementAnalyzerFactory,
                    accessControl,
                    scope,
                    analysis,
                    expression,
                    warningCollector,
                    correlationSupport);
        }

        private void analyzeRowFilter(String currentIdentity, Table table, QualifiedObjectName name, Scope scope, ViewExpression filter)
        {
            if (analysis.hasRowFilter(name, currentIdentity)) {
                throw new TrinoException(INVALID_ROW_FILTER, extractLocation(table), format("Row filter for '%s' is recursive", name), null);
            }

            Expression expression;
            try {
                expression = sqlParser.createExpression(filter.getExpression());
            }
            catch (ParsingException e) {
                throw new TrinoException(INVALID_ROW_FILTER, extractLocation(table), format("Invalid row filter for '%s': %s", name, e.getErrorMessage()), e);
            }

            analysis.registerTableForRowFiltering(name, currentIdentity, expression.toString());

            verifyNoAggregateWindowOrGroupingFunctions(session, functionResolver, accessControl, expression, format("Row filter for '%s'", name));

            ExpressionAnalysis expressionAnalysis;
            try {
                Identity filterIdentity = filter.getSecurityIdentity()
                        .map(filterUser -> Identity.forUser(filterUser)
                                .withGroups(groupProvider.getGroups(filterUser))
                                .build())
                        .orElseGet(session::getIdentity);
                expressionAnalysis = ExpressionAnalyzer.analyzeExpression(
                        session.createViewSession(filter.getCatalog(), filter.getSchema(), filterIdentity, filter.getPath()),
                        plannerContext,
                        statementAnalyzerFactory,
                        accessControl,
                        scope,
                        analysis,
                        expression,
                        warningCollector,
                        correlationSupport);
            }
            catch (TrinoException e) {
                throw new TrinoException(e::getErrorCode, extractLocation(table), format("Invalid row filter for '%s': %s", name, e.getRawMessage()), e);
            }
            finally {
                analysis.unregisterTableForRowFiltering(name, currentIdentity);
            }

            analysis.recordSubqueries(expression, expressionAnalysis);

            Type actualType = expressionAnalysis.getType(expression);
            if (!actualType.equals(BOOLEAN)) {
                TypeCoercion coercion = new TypeCoercion(plannerContext.getTypeManager()::getType, charVarcharCoercion);

                if (!coercion.canCoerce(actualType, BOOLEAN)) {
                    throw new TrinoException(TYPE_MISMATCH, extractLocation(table), format("Expected row filter for '%s' to be of type BOOLEAN, but was %s", name, actualType), null);
                }

                analysis.addCoercion(expression, BOOLEAN);
            }

            analysis.addRowFilter(table, expression);
        }

        private void analyzeCheckConstraint(Table table, QualifiedObjectName name, Scope scope, ViewExpression constraint)
        {
            Expression expression;
            try {
                expression = sqlParser.createExpression(constraint.getExpression());
            }
            catch (ParsingException e) {
                throw new TrinoException(INVALID_CHECK_CONSTRAINT, extractLocation(table), format("Invalid check constraint for '%s': %s", name, e.getErrorMessage()), e);
            }

            verifyNoAggregateWindowOrGroupingFunctions(session, functionResolver, accessControl, expression, format("Check constraint for '%s'", name));

            List<SubqueryExpression> subQueries = extractExpressions(ImmutableList.of(expression), SubqueryExpression.class);
            if (!subQueries.isEmpty() && Set.of("UPDATE", "MERGE").contains(analysis.getUpdateType())) {
                throw semanticException(UNSUPPORTED_SUBQUERY, subQueries.getFirst(), "Subqueries are not currently supported in CHECK constraints");
            }

            ExpressionAnalysis expressionAnalysis;
            try {
                Identity constraintIdentity = constraint.getSecurityIdentity()
                        .map(user -> Identity.forUser(user)
                                .withGroups(groupProvider.getGroups(user))
                                .build())
                        .orElseGet(session::getIdentity);
                expressionAnalysis = ExpressionAnalyzer.analyzeExpression(
                        session.createViewSession(constraint.getCatalog(), constraint.getSchema(), constraintIdentity, constraint.getPath()),
                        plannerContext,
                        statementAnalyzerFactory,
                        accessControl,
                        scope,
                        analysis,
                        expression,
                        warningCollector,
                        correlationSupport);
            }
            catch (TrinoException e) {
                throw new TrinoException(e::getErrorCode, extractLocation(table), format("Invalid check constraint for '%s': %s", name, e.getRawMessage()), e);
            }

            // Ensure that the expression doesn't contain non-deterministic functions. This should be "retrospectively deterministic" per SQL standard.
            if (!isDeterministic(expression, this::getResolvedFunction)) {
                throw semanticException(INVALID_CHECK_CONSTRAINT, expression, "Check constraint expression should be deterministic");
            }
            if (containsCurrentTimeFunctions(expression)) {
                throw semanticException(INVALID_CHECK_CONSTRAINT, expression, "Check constraint expression should not contain temporal expression");
            }

            analysis.recordSubqueries(expression, expressionAnalysis);

            Type actualType = expressionAnalysis.getType(expression);
            if (!actualType.equals(BOOLEAN)) {
                TypeCoercion coercion = new TypeCoercion(plannerContext.getTypeManager()::getType, charVarcharCoercion);

                if (!coercion.canCoerce(actualType, BOOLEAN)) {
                    throw new TrinoException(TYPE_MISMATCH, extractLocation(table), format("Expected check constraint for '%s' to be of type BOOLEAN, but was %s", name, actualType), null);
                }

                analysis.addCoercion(expression, BOOLEAN);
            }

            analysis.addCheckConstraints(table, expression);
        }

        private void analyzeColumnMask(String currentIdentity, Table table, QualifiedObjectName tableName, Field field, Scope scope, ViewExpression mask)
        {
            String column = field.getName().orElseThrow();
            if (analysis.hasColumnMask(tableName, column, currentIdentity)) {
                throw new TrinoException(INVALID_COLUMN_MASK, extractLocation(table), format("Column mask for '%s.%s' is recursive", tableName, column), null);
            }

            Expression expression;
            try {
                expression = sqlParser.createExpression(mask.getExpression());
            }
            catch (ParsingException e) {
                throw new TrinoException(INVALID_COLUMN_MASK, extractLocation(table), format("Invalid column mask for '%s.%s': %s", tableName, column, e.getErrorMessage()), e);
            }

            ExpressionAnalysis expressionAnalysis;
            analysis.registerTableForColumnMasking(tableName, column, currentIdentity, expression.toString());

            verifyNoAggregateWindowOrGroupingFunctions(session, functionResolver, accessControl, expression, format("Column mask for '%s.%s'", table.getName(), column));

            try {
                Identity maskIdentity = mask.getSecurityIdentity()
                        .map(maskUser -> Identity.forUser(maskUser)
                                .withGroups(groupProvider.getGroups(maskUser))
                                .build())
                        .orElseGet(session::getIdentity);
                expressionAnalysis = ExpressionAnalyzer.analyzeExpression(
                        session.createViewSession(mask.getCatalog(), mask.getSchema(), maskIdentity, mask.getPath()),
                        plannerContext,
                        statementAnalyzerFactory,
                        accessControl,
                        scope,
                        analysis,
                        expression,
                        warningCollector,
                        correlationSupport);
            }
            catch (TrinoException e) {
                throw new TrinoException(e::getErrorCode, extractLocation(table), format("Invalid column mask for '%s.%s': %s", tableName, column, e.getRawMessage()), e);
            }
            finally {
                analysis.unregisterTableForColumnMasking(tableName, column, currentIdentity);
            }

            analysis.recordSubqueries(expression, expressionAnalysis);

            Type expectedType = field.getType();
            Type actualType = expressionAnalysis.getType(expression);
            if (!actualType.equals(expectedType)) {
                TypeCoercion coercion = new TypeCoercion(plannerContext.getTypeManager()::getType, charVarcharCoercion);

                if (!coercion.canCoerce(actualType, field.getType())) {
                    throw new TrinoException(TYPE_MISMATCH, extractLocation(table), format("Expected column mask for '%s.%s' to be of type %s, but was %s", tableName, column, field.getType(), actualType), null);
                }

                // TODO: this could use "coercion.isTypeOnlyCoercion(actualType, expectedType)" to skip
                // the cast when the coercion is a no-op at runtime. However, the planner relies on the
                // Cast node to ensure the output type matches the column type exactly. Skipping it would
                // cause type mismatches downstream (e.g., varchar(5) mask on a varchar(15) column).
                analysis.addCoercion(expression, expectedType);
            }

            analysis.addColumnMask(table, field, expression);
        }

        private List<Expression> descriptorToFields(Scope scope)
        {
            ImmutableList.Builder<Expression> builder = ImmutableList.builder();
            for (int fieldIndex = 0; fieldIndex < scope.getRelationType().getAllFieldCount(); fieldIndex++) {
                FieldReference expression = new FieldReference(fieldIndex);
                builder.add(expression);
                analyzeExpression(expression, scope);
            }
            return builder.build();
        }

        private Scope analyzeWith(Query node, Optional<Scope> scope)
        {
            if (node.getWith().isEmpty()) {
                return createScope(scope);
            }

            // analyze WITH clause
            With with = node.getWith().get();
            Scope.Builder withScopeBuilder = scopeBuilder(scope);

            for (WithQuery withQuery : with.getQueries()) {
                String name = withQuery.getName().getValue().toLowerCase(ENGLISH);
                if (withScopeBuilder.containsNamedQuery(name)) {
                    throw semanticException(DUPLICATE_NAMED_QUERY, withQuery, "WITH query name '%s' specified more than once", name);
                }

                boolean isRecursive = false;
                if (with.isRecursive()) {
                    // cannot nest pattern recognition within recursive query
                    preOrder(withQuery.getQuery())
                            .filter(child -> child instanceof PatternRecognitionRelation || child instanceof RowPattern)
                            .findFirst()
                            .ifPresent(nested -> {
                                throw semanticException(NESTED_ROW_PATTERN_RECOGNITION, nested, "nested row pattern recognition in recursive query");
                            });
                    isRecursive = tryProcessRecursiveQuery(withQuery, name, withScopeBuilder);
                    // WITH query is not shaped accordingly to the rules for expandable query and will be processed like a plain WITH query.
                    // Since RECURSIVE is specified, any reference to WITH query name is considered a recursive reference and is not allowed.
                    if (!isRecursive) {
                        List<Node> recursiveReferences = findReferences(withQuery.getQuery(), withQuery.getName());
                        if (!recursiveReferences.isEmpty()) {
                            throw semanticException(INVALID_RECURSIVE_REFERENCE, recursiveReferences.getFirst(), "recursive reference not allowed in this context");
                        }
                    }
                }

                if (!isRecursive) {
                    Query query = withQuery.getQuery();
                    analyze(query, withScopeBuilder.build());

                    // check if all or none of the columns are explicitly alias
                    if (withQuery.getColumnNames().isPresent()) {
                        validateColumnAliases(withQuery.getColumnNames().get(), analysis.getOutputDescriptor(query).getVisibleFieldCount());
                    }

                    withScopeBuilder.withNamedQuery(name, withQuery);
                }
            }
            Scope withScope = withScopeBuilder.build();
            analysis.setScope(with, withScope);
            return withScope;
        }

        private boolean tryProcessRecursiveQuery(WithQuery withQuery, String name, Scope.Builder withScopeBuilder)
        {
            if (withQuery.getColumnNames().isEmpty()) {
                throw semanticException(MISSING_COLUMN_ALIASES, withQuery, "missing column aliases in recursive WITH query");
            }
            preOrder(withQuery.getQuery())
                    .filter(child -> child instanceof With with && with.isRecursive())
                    .findFirst()
                    .ifPresent(child -> {
                        throw semanticException(NESTED_RECURSIVE, child, "nested recursive WITH query");
                    });
            // if RECURSIVE is specified, all queries in the WITH list are considered potentially recursive
            // try resolve WITH query as expandable query
            // a) validate shape of the query and location of recursive reference
            if (!(withQuery.getQuery().getQueryBody() instanceof Union union)) {
                return false;
            }
            if (union.getRelations().size() != 2) {
                return false;
            }
            Relation anchor = union.getRelations().get(0);
            Relation step = union.getRelations().get(1);
            List<Node> anchorReferences = findReferences(anchor, withQuery.getName());
            if (!anchorReferences.isEmpty()) {
                throw semanticException(INVALID_RECURSIVE_REFERENCE, anchorReferences.getFirst(), "WITH table name is referenced in the base relation of recursion");
            }
            // a WITH query is linearly recursive if it has a single recursive reference
            List<Node> stepReferences = findReferences(step, withQuery.getName());
            if (stepReferences.size() > 1) {
                throw semanticException(INVALID_RECURSIVE_REFERENCE, stepReferences.get(1), "multiple recursive references in the step relation of recursion");
            }
            if (stepReferences.size() != 1) {
                return false;
            }
            // search for QuerySpecification in parenthesized subquery
            Relation specification = step;
            while (specification instanceof TableSubquery) {
                Query query = ((TableSubquery) specification).getQuery();
                query.getLimit().ifPresent(limit -> {
                    throw semanticException(INVALID_LIMIT_CLAUSE, limit, "FETCH FIRST / LIMIT clause in the step relation of recursion");
                });
                specification = query.getQueryBody();
            }
            if (!(specification instanceof QuerySpecification querySpecification) || querySpecification.getFrom().isEmpty()) {
                throw semanticException(INVALID_RECURSIVE_REFERENCE, stepReferences.getFirst(), "recursive reference outside of FROM clause of the step relation of recursion");
            }
            Relation from = querySpecification.getFrom().get();
            List<Node> fromReferences = findReferences(from, withQuery.getName());
            if (fromReferences.isEmpty()) {
                throw semanticException(INVALID_RECURSIVE_REFERENCE, stepReferences.getFirst(), "recursive reference outside of FROM clause of the step relation of recursion");
            }

            // b) validate top-level shape of recursive query
            withQuery.getQuery().getWith().ifPresent(innerWith -> {
                throw semanticException(NOT_SUPPORTED, innerWith, "immediate WITH clause in recursive query");
            });
            withQuery.getQuery().getOrderBy().ifPresent(orderBy -> {
                throw semanticException(NOT_SUPPORTED, orderBy, "immediate ORDER BY clause in recursive query");
            });
            withQuery.getQuery().getOffset().ifPresent(offset -> {
                throw semanticException(NOT_SUPPORTED, offset, "immediate OFFSET clause in recursive query");
            });
            withQuery.getQuery().getLimit().ifPresent(limit -> {
                throw semanticException(INVALID_LIMIT_CLAUSE, limit, "immediate FETCH FIRST / LIMIT clause in recursive query");
            });

            // c) validate recursion step has no illegal clauses
            validateFromClauseOfRecursiveTerm(from, withQuery.getName());

            // shape validation complete - process query as expandable query
            Scope parentScope = withScopeBuilder.build();
            // process expandable query -- anchor
            Scope anchorScope = process(anchor, parentScope);
            // set aliases in anchor scope as defined for WITH query. Recursion step will refer to anchor fields by aliases.
            Scope aliasedAnchorScope = setAliases(anchorScope, withQuery.getName(), withQuery.getColumnNames().get());
            // record expandable query base scope for recursion step analysis
            Node recursiveReference = fromReferences.getFirst();
            analysis.setExpandableBaseScope(recursiveReference, aliasedAnchorScope);
            // process expandable query -- recursion step
            Scope stepScope = process(step, parentScope);

            // verify anchor and step have matching descriptors
            RelationType anchorType = aliasedAnchorScope.getRelationType().withOnlyVisibleFields();
            RelationType stepType = stepScope.getRelationType().withOnlyVisibleFields();
            if (anchorType.getVisibleFieldCount() != stepType.getVisibleFieldCount()) {
                throw semanticException(TYPE_MISMATCH, step, "base and step relations of recursion have different number of fields: %s, %s", anchorType.getVisibleFieldCount(), stepType.getVisibleFieldCount());
            }

            List<Type> anchorFieldTypes = anchorType.getVisibleFields().stream()
                    .map(Field::getType)
                    .collect(toImmutableList());
            List<Type> stepFieldTypes = stepType.getVisibleFields().stream()
                    .map(Field::getType)
                    .collect(toImmutableList());

            for (int i = 0; i < anchorFieldTypes.size(); i++) {
                if (!typeCoercion.canCoerce(stepFieldTypes.get(i), anchorFieldTypes.get(i))) {
                    // TODO for more precise error location, pass the mismatching select expression instead of `step`
                    throw semanticException(
                            TYPE_MISMATCH,
                            step,
                            "recursion step relation output type (%s) is not coercible to recursion base relation output type (%s) at column %s",
                            stepFieldTypes.get(i),
                            anchorFieldTypes.get(i),
                            i + 1);
                }
            }

            if (!anchorFieldTypes.equals(stepFieldTypes)) {
                analysis.addRelationCoercion(step, anchorFieldTypes.toArray(Type[]::new));
            }

            analysis.setScope(withQuery.getQuery(), aliasedAnchorScope);
            analysis.registerExpandableQuery(withQuery.getQuery(), recursiveReference);
            withScopeBuilder.withNamedQuery(name, withQuery);
            return true;
        }

        private List<Node> findReferences(Node node, Identifier name)
        {
            Stream<Node> allReferences = preOrder(node)
                    .filter(isTableWithName(name));

            // TODO: recursive references could be supported in subquery before the point of shadowing.
            // currently, the recursive query name is considered shadowed in the whole subquery if the subquery defines a common table with the same name
            Set<Node> shadowedReferences = preOrder(node)
                    .filter(isQueryWithNameShadowed(name))
                    .flatMap(query -> preOrder(query)
                            .filter(isTableWithName(name)))
                    .collect(toImmutableSet());

            return allReferences
                    .filter(reference -> !shadowedReferences.contains(reference))
                    .collect(toImmutableList());
        }

        private Predicate<Node> isTableWithName(Identifier name)
        {
            return node -> {
                if (!(node instanceof Table table)) {
                    return false;
                }
                QualifiedName tableName = table.getName();
                return tableName.getPrefix().isEmpty() && tableName.hasSuffix(QualifiedName.of(name.getValue()));
            };
        }

        private Predicate<Node> isQueryWithNameShadowed(Identifier name)
        {
            return node -> {
                if (!(node instanceof Query query)) {
                    return false;
                }
                if (query.getWith().isEmpty()) {
                    return false;
                }
                return query.getWith().get().getQueries().stream()
                        .map(WithQuery::getName)
                        .map(Identifier::getValue)
                        .anyMatch(withQueryName -> withQueryName.equalsIgnoreCase(name.getValue()));
            };
        }

        private void validateFromClauseOfRecursiveTerm(Relation from, Identifier name)
        {
            preOrder(from)
                    .filter(Join.class::isInstance)
                    .forEach(node -> {
                        Join join = (Join) node;
                        Join.Type type = join.getType();
                        if (type == LEFT || type == RIGHT || type == FULL) {
                            List<Node> leftRecursiveReferences = findReferences(join.getLeft(), name);
                            List<Node> rightRecursiveReferences = findReferences(join.getRight(), name);
                            if (!leftRecursiveReferences.isEmpty() && (type == RIGHT || type == FULL)) {
                                throw semanticException(INVALID_RECURSIVE_REFERENCE, leftRecursiveReferences.getFirst(), "recursive reference in left source of %s join", type);
                            }
                            if (!rightRecursiveReferences.isEmpty() && (type == LEFT || type == FULL)) {
                                throw semanticException(INVALID_RECURSIVE_REFERENCE, rightRecursiveReferences.getFirst(), "recursive reference in right source of %s join", type);
                            }
                        }
                    });

            preOrder(from)
                    .filter(node -> node instanceof Intersect intersect && !intersect.isDistinct())
                    .forEach(node -> {
                        Intersect intersect = (Intersect) node;
                        intersect.getRelations().stream()
                                .flatMap(relation -> findReferences(relation, name).stream())
                                .findFirst()
                                .ifPresent(reference -> {
                                    throw semanticException(INVALID_RECURSIVE_REFERENCE, reference, "recursive reference in INTERSECT ALL");
                                });
                    });

            preOrder(from)
                    .filter(Except.class::isInstance)
                    .forEach(node -> {
                        Except except = (Except) node;
                        List<Node> rightRecursiveReferences = findReferences(except.getRight(), name);
                        if (!rightRecursiveReferences.isEmpty()) {
                            throw semanticException(
                                    INVALID_RECURSIVE_REFERENCE,
                                    rightRecursiveReferences.getFirst(),
                                    "recursive reference in right relation of EXCEPT %s",
                                    except.isDistinct() ? "DISTINCT" : "ALL");
                        }
                        if (!except.isDistinct()) {
                            List<Node> leftRecursiveReferences = findReferences(except.getLeft(), name);
                            if (!leftRecursiveReferences.isEmpty()) {
                                throw semanticException(INVALID_RECURSIVE_REFERENCE, leftRecursiveReferences.getFirst(), "recursive reference in left relation of EXCEPT ALL");
                            }
                        }
                    });
        }

        private Scope setAliases(Scope scope, Identifier tableName, List<Identifier> columnNames)
        {
            RelationType oldDescriptor = scope.getRelationType();
            validateColumnAliases(columnNames, oldDescriptor.getVisibleFieldCount());
            RelationType newDescriptor = oldDescriptor.withAlias(tableName.getValue(), columnNames.stream().map(Identifier::getValue).collect(toImmutableList()));

            Streams.forEachPair(
                    newDescriptor.getAllFields().stream(),
                    oldDescriptor.getAllFields().stream(),
                    (newField, field) -> analysis.addSourceColumns(newField, analysis.getSourceColumns(field)));
            return scope.withRelationType(newDescriptor);
        }

        private void verifySelectDistinct(QuerySpecification node, List<Expression> orderByExpressions, List<Expression> outputExpressions, Scope sourceScope, Scope orderByScope)
        {
            Set<CanonicalizationAware<Identifier>> aliases = getAliases(node.getSelect());

            Set<ScopeAware<Expression>> expressions = outputExpressions.stream()
                    .map(e -> ScopeAware.scopeAwareKey(e, analysis, sourceScope))
                    .collect(Collectors.toSet());

            for (Expression expression : orderByExpressions) {
                if (expression instanceof FieldReference) {
                    continue;
                }

                // In a query such as
                //    SELECT a FROM t ORDER BY a
                // the "a" in the SELECT clause is bound to the FROM scope, while the "a" in ORDER BY clause is bound
                // to the "a" from the SELECT clause, so we can't compare by field id / relation id.
                if (expression instanceof Identifier && aliases.contains(canonicalizationAwareKey(expression))) {
                    continue;
                }

                if (!expressions.contains(ScopeAware.scopeAwareKey(expression, analysis, orderByScope))) {
                    throw semanticException(EXPRESSION_NOT_IN_DISTINCT, node.getSelect(), "For SELECT DISTINCT, ORDER BY expressions must appear in select list");
                }
            }

            for (Expression expression : orderByExpressions) {
                if (!isDeterministic(expression, this::getResolvedFunction)) {
                    throw semanticException(EXPRESSION_NOT_IN_DISTINCT, expression, "Non deterministic ORDER BY expression is not supported with SELECT DISTINCT");
                }
            }
        }

        private Set<CanonicalizationAware<Identifier>> getAliases(Select node)
        {
            ImmutableSet.Builder<CanonicalizationAware<Identifier>> aliases = ImmutableSet.builder();
            for (SelectItem item : node.getSelectItems()) {
                if (item instanceof SingleColumn column) {
                    Optional<Identifier> alias = column.getAlias();
                    if (alias.isPresent()) {
                        aliases.add(canonicalizationAwareKey(alias.get()));
                    }
                    else if (column.getExpression() instanceof Identifier identifier) {
                        aliases.add(canonicalizationAwareKey(identifier));
                    }
                    else if (column.getExpression() instanceof DereferenceExpression dereferenceExpression) {
                        aliases.add(canonicalizationAwareKey(dereferenceExpression.getField().orElseThrow()));
                    }
                }
                else if (item instanceof AllColumns allColumns) {
                    List<Field> fields = analysis.getSelectAllResultFields(allColumns);
                    checkNotNull(fields, "output fields is null for select item %s", item);
                    for (int i = 0; i < fields.size(); i++) {
                        Field field = fields.get(i);

                        if (!allColumns.getAliases().isEmpty()) {
                            aliases.add(canonicalizationAwareKey(allColumns.getAliases().get(i)));
                        }
                        else if (field.getName().isPresent()) {
                            aliases.add(canonicalizationAwareKey(new Identifier(field.getName().get())));
                        }
                    }
                }
            }

            return aliases.build();
        }

        private ResolvedFunction getResolvedFunction(FunctionCall functionCall)
        {
            Optional<ResolvedFunction> resolvedFunction = analysis.getResolvedFunction(functionCall);
            verify(resolvedFunction.isPresent(), "function has not been analyzed yet: %s", functionCall);
            return resolvedFunction.get();
        }

        private List<Expression> analyzeOrderBy(Node node, List<SortItem> sortItems, Scope orderByScope)
        {
            ImmutableList.Builder<Expression> orderByFieldsBuilder = ImmutableList.builder();

            for (SortItem item : sortItems) {
                Expression expression = item.getSortKey();

                if (expression instanceof LongLiteral) {
                    // this is an ordinal in the output tuple

                    long ordinal = ((LongLiteral) expression).getParsedValue();
                    if (ordinal < 1 || ordinal > orderByScope.getRelationType().getVisibleFieldCount()) {
                        throw semanticException(INVALID_COLUMN_REFERENCE, expression, "ORDER BY position %s is not in select list", ordinal);
                    }

                    expression = new FieldReference(toIntExact(ordinal - 1));
                }

                ExpressionAnalysis expressionAnalysis = ExpressionAnalyzer.analyzeExpression(
                        session,
                        plannerContext,
                        statementAnalyzerFactory,
                        accessControl,
                        orderByScope,
                        analysis,
                        expression,
                        WarningCollector.NOOP,
                        correlationSupport);
                analysis.recordSubqueries(node, expressionAnalysis);

                Type type = analysis.getType(expression);
                if (!type.isOrderable()) {
                    throw semanticException(TYPE_MISMATCH, node, "Type %s is not orderable, and therefore cannot be used in ORDER BY: %s", type, expression);
                }
                // an ordinal is reported as written, not as the field it refers to
                requireCollation(expression, item.getSortKey());
                recordKeyComparisonType(expression);

                orderByFieldsBuilder.add(expression);
            }

            return orderByFieldsBuilder.build();
        }

        private void analyzeOffset(Offset node, Scope scope)
        {
            long rowCount;
            if (node.getRowCount() instanceof LongLiteral) {
                rowCount = ((LongLiteral) node.getRowCount()).getParsedValue();
            }
            else {
                checkState(node.getRowCount() instanceof Parameter, "unexpected OFFSET rowCount: %s", node.getRowCount().getClass().getSimpleName());
                OptionalLong providedValue = analyzeParameterAsRowCount((Parameter) node.getRowCount(), scope, "OFFSET");
                rowCount = providedValue.orElse(0);
            }
            if (rowCount < 0) {
                throw semanticException(NUMERIC_VALUE_OUT_OF_RANGE, node, "OFFSET row count must be greater or equal to 0 (actual value: %s)", rowCount);
            }
            analysis.setOffset(node, rowCount);
        }

        /**
         * @return true if the Query / QuerySpecification containing the analyzed
         *         Limit or FetchFirst, must contain orderBy (i.e., for FetchFirst with ties).
         */
        private boolean analyzeLimit(Node node, Scope scope)
        {
            checkState(
                    node instanceof FetchFirst || node instanceof Limit,
                    "Invalid limit node type. Expected: FetchFirst or Limit. Actual: %s",
                    node.getClass().getName());
            if (node instanceof FetchFirst fetchFirst) {
                return analyzeLimit(fetchFirst, scope);
            }
            return analyzeLimit((Limit) node, scope);
        }

        private boolean analyzeLimit(FetchFirst node, Scope scope)
        {
            long rowCount = 1;
            if (node.getRowCount().isPresent()) {
                Expression count = node.getRowCount().get();
                if (count instanceof LongLiteral longLiteral) {
                    rowCount = longLiteral.getParsedValue();
                }
                else {
                    checkState(count instanceof Parameter, "unexpected FETCH FIRST rowCount: %s", count.getClass().getSimpleName());
                    OptionalLong providedValue = analyzeParameterAsRowCount((Parameter) count, scope, "FETCH FIRST");
                    if (providedValue.isPresent()) {
                        rowCount = providedValue.orElseThrow();
                    }
                }
            }
            if (rowCount <= 0) {
                throw semanticException(NUMERIC_VALUE_OUT_OF_RANGE, node, "FETCH FIRST row count must be positive (actual value: %s)", rowCount);
            }
            analysis.setLimit(node, rowCount);

            return node.isWithTies();
        }

        private boolean analyzeLimit(Limit node, Scope scope)
        {
            OptionalLong rowCount;
            if (node.getRowCount() instanceof AllRows) {
                rowCount = OptionalLong.empty();
            }
            else if (node.getRowCount() instanceof LongLiteral) {
                rowCount = OptionalLong.of(((LongLiteral) node.getRowCount()).getParsedValue());
            }
            else {
                checkState(node.getRowCount() instanceof Parameter, "unexpected LIMIT rowCount: %s", node.getRowCount().getClass().getSimpleName());
                rowCount = analyzeParameterAsRowCount((Parameter) node.getRowCount(), scope, "LIMIT");
            }
            rowCount.ifPresent(count -> {
                if (count < 0) {
                    throw semanticException(NUMERIC_VALUE_OUT_OF_RANGE, node, "LIMIT row count must be greater or equal to 0 (actual value: %s)", count);
                }
            });

            analysis.setLimit(node, rowCount);

            return false;
        }

        private OptionalLong analyzeParameterAsRowCount(Parameter parameter, Scope scope, String context)
        {
            if (analysis.isDescribe()) {
                analyzeExpression(parameter, scope);
                analysis.addCoercion(parameter, BIGINT);
                return OptionalLong.empty();
            }
            // validate parameter index
            analyzeExpression(parameter, scope);
            Expression providedValue = analysis.getParameters().get(NodeRef.of(parameter));
            Object value;
            try {
                value = evaluateConstant(
                        providedValue,
                        BIGINT,
                        analysis.getParameters(),
                        plannerContext,
                        session,
                        accessControl);
            }
            catch (VerifyException e) {
                throw semanticException(INVALID_ARGUMENTS, parameter, "Non constant parameter value for %s: %s", context, providedValue);
            }
            if (value == null) {
                throw semanticException(INVALID_ARGUMENTS, parameter, "Parameter value provided for %s is NULL: %s", context, providedValue);
            }
            return OptionalLong.of((long) value);
        }

        private Scope visitSetCollation(SetCollation node, Optional<Scope> context)
        {
            Scope scope = createAndAssignScope(node, context);
            // a value other than an identifier is a character string naming the collation (ISO/IEC
            // 9075-2 19.10 SR 1), so a parameter is bound as one, which DESCRIBE INPUT reports
            node.getCollation()
                    .filter(collation -> !(collation instanceof Identifier))
                    .ifPresent(collation -> {
                        if (analyzeExpression(collation, scope).getType(collation).equals(UNKNOWN)) {
                            analysis.addCoercion(collation, VARCHAR);
                        }
                    });
            return scope;
        }

        private Scope createAndAssignScope(Node node, Optional<Scope> parentScope)
        {
            return createAndAssignScope(node, parentScope, ImmutableList.of());
        }

        private Scope createAndAssignScope(Node node, Optional<Scope> parentScope, Field... fields)
        {
            return createAndAssignScope(node, parentScope, new RelationType(fields));
        }

        private Scope createAndAssignScope(Node node, Optional<Scope> parentScope, List<Field> fields)
        {
            return createAndAssignScope(node, parentScope, new RelationType(fields));
        }

        private Scope createAndAssignScope(Node node, Optional<Scope> parentScope, RelationType relationType)
        {
            Scope scope = scopeBuilder(parentScope)
                    .withRelationType(RelationId.of(node), relationType)
                    .build();

            analysis.setScope(node, scope);
            return scope;
        }

        private Scope createScope(Optional<Scope> parentScope)
        {
            return scopeBuilder(parentScope).build();
        }

        private Scope.Builder scopeBuilder(Optional<Scope> parentScope)
        {
            Scope.Builder scopeBuilder = Scope.builder();

            if (parentScope.isPresent()) {
                // parent scope represents local query scope hierarchy. Local query scope
                // hierarchy should have outer query scope as ancestor already.
                scopeBuilder.withParent(parentScope.get());
            }
            else {
                outerQueryScope.ifPresent(scopeBuilder::withOuterQueryParent);
            }

            return scopeBuilder;
        }

        private OutputColumn createOutputColumn(Field field)
        {
            return new OutputColumn(new Column(field.getName().orElseThrow(), field.getType().toString()), analysis.getSourceColumns(field));
        }

        private static Optional<String> getBranchName(Table table)
        {
            return table
                    // branch is explicitly provided for INSERT @ branch, UPDATE @ branch, DELETE @ branch and MERGE @ branch:
                    .getBranch().map(Identifier::getValue)
                    // the version pointer is used for SELECT FROM table FOR VERSION AS OF 'branch':
                    .or(() -> table.getQueryPeriod()
                            .filter(queryPeriod -> queryPeriod.getRangeType() == QueryPeriod.RangeType.VERSION)
                            .flatMap(QueryPeriod::getEnd)
                            .filter(StringLiteral.class::isInstance)
                            .map(StringLiteral.class::cast)
                            .map(StringLiteral::getValue));
        }

        private static boolean isBranchVersionReference(Table table)
        {
            return table.getQueryPeriod()
                    .filter(queryPeriod -> queryPeriod.getRangeType() == QueryPeriod.RangeType.VERSION)
                    .filter(queryPeriod -> queryPeriod.getStart().isEmpty())
                    .filter(queryPeriod -> queryPeriod.getEnd().isPresent())
                    .isPresent()
                    && getBranchName(table).isPresent();
        }

        /**
         * Helper function that analyzes any versioning and returns the appropriate table handle.
         * If no for clause exists, this is just a wrapper around getRedirectionAwareTableHandle in MetadataManager.
         */
        private RedirectionAwareTableHandle getTableHandle(Table table, QualifiedObjectName name, Optional<Scope> scope)
        {
            if (table.getQueryPeriod().isPresent()) {
                verify(table.getBranch().isEmpty(), "branch must be empty");
                Optional<TableVersion> startVersion = extractTableVersion(table, table.getQueryPeriod().get().getStart(), scope);
                Optional<TableVersion> endVersion = extractTableVersion(table, table.getQueryPeriod().get().getEnd(), scope);
                return metadata.getRedirectionAwareTableHandle(session, name, startVersion, endVersion);
            }
            if (table.getBranch().isPresent()) {
                verify(table.getQueryPeriod().isEmpty(), "query period must be empty");
                String branch = table.getBranch().get().getValue();
                Optional<TableVersion> endVersion = Optional.of(toTableVersion(branch));
                return metadata.getRedirectionAwareTableHandle(session, name, Optional.empty(), endVersion);
            }
            return metadata.getRedirectionAwareTableHandle(session, name, Optional.empty(), Optional.empty());
        }

        /**
         * Analyzes the version pointer in a query period and extracts an evaluated version value
         */
        private Optional<TableVersion> extractTableVersion(Table table, Optional<Expression> version, Optional<Scope> scope)
        {
            Optional<TableVersion> tableVersion = Optional.empty();
            if (version.isEmpty()) {
                return tableVersion;
            }
            ExpressionAnalysis expressionAnalysis = analyzeExpression(version.get(), scope.get());
            analysis.recordSubqueries(table, expressionAnalysis);

            // Once the range value is analyzed, we can evaluate it
            Type versionType = expressionAnalysis.getType(version.get());
            PointerType pointerType = toPointerType(table.getQueryPeriod().get().getRangeType());
            if (versionType == UNKNOWN) {
                if (analysis.isDescribe()) {
                    throw semanticException(NOT_SUPPORTED, table, "DESCRIBE is not supported if a versioned table uses parameters");
                }
                throw semanticException(INVALID_ARGUMENTS, table.getQueryPeriod().get(), "Pointer value cannot be NULL");
            }
            Object evaluatedVersion = evaluateConstant(version.get(), versionType, analysis.getParameters(), plannerContext, session, accessControl);
            TableVersion extractedVersion = new TableVersion(pointerType, versionType, evaluatedVersion);
            validateVersionPointer(table.getQueryPeriod().get(), extractedVersion);
            return Optional.of(extractedVersion);
        }

        private void validateVersionPointer(QueryPeriod queryPeriod, TableVersion extractedVersion)
        {
            Type type = extractedVersion.objectType();
            Object pointer = extractedVersion.pointer();
            if (extractedVersion.pointerType() == PointerType.TEMPORAL) {
                // Before checking if the connector supports the version type, verify that version is a valid time-based type
                if (!(type instanceof TimestampWithTimeZoneType ||
                        type instanceof TimestampType ||
                        type instanceof DateType)) {
                    throw semanticException(
                            TYPE_MISMATCH,
                            queryPeriod,
                            "Type %s invalid. Temporal pointers must be of type Timestamp, Timestamp with Time Zone, or Date.",
                            type.getDisplayName());
                }
                if (pointer == null) {
                    throw semanticException(INVALID_ARGUMENTS, queryPeriod, "Pointer value cannot be NULL");
                }
                Instant pointerInstant = getInstantWithRoundUp((LongTimestampWithTimeZone) coerce(type, pointer, createTimestampWithTimeZoneType(TimestampWithTimeZoneType.MAX_PRECISION)));
                if (!pointerInstant.isBefore(session.getStart())) {
                    String varchar = ((Slice) coerce(type, pointer, createUnboundedVarcharType())).toStringUtf8();
                    throw semanticException(
                            INVALID_ARGUMENTS,
                            queryPeriod,
                            "Pointer value '%s' is not in the past",
                            varchar);
                }
            }
            else {
                if (pointer == null) {
                    throw semanticException(INVALID_ARGUMENTS, queryPeriod, "Pointer value cannot be NULL");
                }
            }
        }

        private Instant getInstantWithRoundUp(LongTimestampWithTimeZone value)
        {
            return Instant.ofEpochMilli(value.getEpochMillis())
                    .plus(IntMath.divide(value.getPicosOfMilli(), PICOSECONDS_PER_NANOSECOND, RoundingMode.CEILING), ChronoUnit.NANOS);
        }

        private PointerType toPointerType(QueryPeriod.RangeType type)
        {
            return switch (type) {
                case TIMESTAMP -> PointerType.TEMPORAL;
                case VERSION -> PointerType.TARGET_ID;
            };
        }

        private Object coerce(Type sourceType, Object value, Type targetType)
        {
            if (sourceType.equals(targetType)) {
                return value;
            }
            ResolvedFunction coercion = metadata.getCoercion(charVarcharCoercion, sourceType, targetType);
            InterpretedFunctionInvoker functionInvoker = new InterpretedFunctionInvoker(plannerContext.getFunctionManager());
            return functionInvoker.invoke(coercion, session.toConnectorSession(), value);
        }
    }

    private static boolean hasScopeAsLocalParent(Scope root, Scope parent)
    {
        Scope scope = root;
        while (scope.getLocalParent().isPresent()) {
            scope = scope.getLocalParent().get();
            if (scope.equals(parent)) {
                return true;
            }
        }

        return false;
    }

    private static final class ArgumentAnalysis
    {
        private final Argument argument;
        private final Optional<TableArgumentAnalysis> tableArgumentAnalysis;

        public ArgumentAnalysis(Argument argument, Optional<TableArgumentAnalysis> tableArgumentAnalysis)
        {
            this.argument = requireNonNull(argument, "argument is null");
            this.tableArgumentAnalysis = requireNonNull(tableArgumentAnalysis, "tableArgumentAnalysis is null");
        }

        public Argument getArgument()
        {
            return argument;
        }

        public Optional<TableArgumentAnalysis> getTableArgumentAnalysis()
        {
            return tableArgumentAnalysis;
        }
    }

    private static final class ArgumentsAnalysis
    {
        private final Map<String, Argument> passedArguments;
        private final List<TableArgumentAnalysis> tableArgumentAnalyses;

        public ArgumentsAnalysis(Map<String, Argument> passedArguments, List<TableArgumentAnalysis> tableArgumentAnalyses)
        {
            this.passedArguments = ImmutableMap.copyOf(requireNonNull(passedArguments, "passedArguments is null"));
            this.tableArgumentAnalyses = ImmutableList.copyOf(requireNonNull(tableArgumentAnalyses, "tableArgumentAnalyses is null"));
        }

        public Map<String, Argument> getPassedArguments()
        {
            return passedArguments;
        }

        public List<TableArgumentAnalysis> getTableArgumentAnalyses()
        {
            return tableArgumentAnalyses;
        }
    }

    private sealed interface ExecuteTarget
    {
        String updateType();

        String targetNoun();

        Table tableNode();

        QualifiedObjectName authorizationTarget();

        String catalogName();

        TableHandle tableHandle();

        record TableExecuteTarget(Table tableNode, String catalogName, QualifiedObjectName tableName, TableHandle tableHandle)
                implements ExecuteTarget
        {
            @Override
            public QualifiedObjectName authorizationTarget()
            {
                return tableName;
            }

            @Override
            public String updateType()
            {
                return "ALTER TABLE EXECUTE";
            }

            @Override
            public String targetNoun()
            {
                return "table";
            }
        }

        record MaterializedViewExecuteTarget(Table tableNode, String catalogName, QualifiedObjectName materializedViewName, TableHandle storageTableHandle)
                implements ExecuteTarget
        {
            @Override
            public QualifiedObjectName authorizationTarget()
            {
                return materializedViewName;
            }

            @Override
            public TableHandle tableHandle()
            {
                return storageTableHandle;
            }

            @Override
            public String updateType()
            {
                return "ALTER MATERIALIZED VIEW EXECUTE";
            }

            @Override
            public String targetNoun()
            {
                return "materialized view";
            }
        }
    }
}
