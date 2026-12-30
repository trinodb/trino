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
package io.trino.sql.gen.variant;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import io.airlift.slice.Slice;
import io.trino.metadata.Metadata;
import io.trino.operator.project.InputChannels;
import io.trino.operator.project.PageFieldsToInputParametersRewriter;
import io.trino.spi.block.VariantShreddingSchema;
import io.trino.spi.block.VariantShreddingSchema.ObjectSchema;
import io.trino.spi.block.VariantShreddingSchema.PrimitiveSchema;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeManager;
import io.trino.spi.variant.Variant;
import io.trino.sql.gen.variant.VariantPaths.FieldUse.AsVariant;
import io.trino.sql.gen.variant.VariantPaths.FieldUse.CastTo;
import io.trino.sql.gen.variant.VariantPaths.FieldUse.EqualTo;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.ExpressionRewriter;
import io.trino.sql.ir.ExpressionTreeRewriter;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Let;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.VariantFieldChain;
import io.trino.type.CharVarcharCoercion;
import jakarta.annotation.Nullable;

import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.operator.project.PageFieldsToInputParametersRewriter.rewritePageFieldsToInputParameters;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.sql.gen.variant.ShreddedVariantConversions.convertInteger;
import static io.trino.sql.gen.variant.ShreddedVariantConversions.isExactCast;
import static io.trino.sql.gen.variant.ShreddedVariantConversions.isIntegerType;
import static io.trino.sql.gen.variant.ShreddedVariantConversions.isNarrowingIntegerCast;
import static io.trino.sql.gen.variant.ShreddedVariantConversions.toShreddedConstant;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.IrExpressions.cast;
import static io.trino.sql.ir.IrExpressions.comparison;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.ExpressionSymbolInliner.inlineSymbols;
import static io.trino.sql.planner.VariantFieldChain.isFieldSubscript;
import static io.trino.sql.planner.VariantFieldChain.matchVariantFieldChain;
import static java.util.Objects.requireNonNull;

/// The parts of an expression that read a field of a `VARIANT` column, such as `v['a']['b']` or `CAST(v['a'] AS BIGINT)`.
///
/// When the column is shredded, some of these paths can be read from the shredded columns. The expression is then rewritten to
/// read them as additional input channels. These follow the channels of the original expression, in the order of the paths.
public final class VariantPaths
{
    private final Expression expression;
    private final Map<Symbol, Integer> layout;
    private final InputChannels inputChannels;
    private final List<VariantPath> paths;

    /// Returns the paths of the expression, or empty if it has none or is not deterministic.
    ///
    /// A column that the expression may not need is ignored, because it has to be loaded to find out whether it is shredded.
    ///
    /// @param layout the channels of a page, which can have more columns than the expression reads
    public static Optional<VariantPaths> extractVariantPaths(Expression expression, Map<Symbol, Integer> layout)
    {
        if (layout.keySet().stream().noneMatch(symbol -> symbol.type().equals(VARIANT)) || !isDeterministic(expression)) {
            return Optional.empty();
        }
        PageFieldsToInputParametersRewriter.Result input = rewritePageFieldsToInputParameters(expression, layout);
        Set<VariantPath> paths = new LinkedHashSet<>();
        rewritePaths(expression, input.compactLayout(), ImmutableSet.of(), (path, node) -> {
            if (input.inputChannels().isEagerlyLoaded(path.channel())) {
                paths.add(path);
            }
            return node;
        });
        if (paths.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(new VariantPaths(expression, input.compactLayout(), input.inputChannels(), ImmutableList.copyOf(paths)));
    }

    private VariantPaths(Expression expression, Map<Symbol, Integer> layout, InputChannels inputChannels, List<VariantPath> paths)
    {
        this.expression = requireNonNull(expression, "expression is null");
        this.layout = ImmutableMap.copyOf(layout);
        this.inputChannels = requireNonNull(inputChannels, "inputChannels is null");
        this.paths = ImmutableList.copyOf(paths);
    }

    List<VariantPath> paths()
    {
        return paths;
    }

    /// Returns the channels of the page that the original expression reads. The channels in the layouts and the paths are indexes
    /// into these.
    public InputChannels inputChannels()
    {
        return inputChannels;
    }

    /// Returns the layout of the original expression over its input channels.
    public Map<Symbol, Integer> layout()
    {
        return layout;
    }

    /// Returns the channels of the page that hold the columns of the paths.
    public Set<Integer> variantPageChannels()
    {
        return paths.stream()
                .map(path -> inputChannels.getInputChannels().get(path.channel()))
                .collect(toImmutableSet());
    }

    /// Returns the expression that reads the paths from their additional input channels. It must not be evaluated for the rows that
    /// [ShreddedVariantReader] marks as unshredded.
    ///
    /// @param types the type of each additional channel, or empty for a path that stays as written
    public Expression rewrite(List<Optional<Type>> types, Metadata metadata, TypeManager typeManager, CharVarcharCoercion charVarcharCoercion)
    {
        checkArgument(types.size() == paths.size(), "Expected %s types, but found %s", paths.size(), types.size());
        Set<Cast> pathCasts = new HashSet<>();
        Expression rewritten = rewritePaths(expression, layout, pathCasts, (path, node) -> {
            int index = paths.indexOf(path);
            if (index < 0 || types.get(index).isEmpty()) {
                return node;
            }
            Expression field = fieldSymbol(index, types.get(index).orElseThrow()).toSymbolReference();
            return switch (path.use()) {
                case AsVariant _ -> field;
                case CastTo(Type type) when type.equals(field.type()) -> field;
                case CastTo(Type type) -> {
                    Cast cast = cast(typeManager, charVarcharCoercion, field, type);
                    pathCasts.add(cast);
                    yield cast;
                }
                case EqualTo(Constant value) when field.type().equals(VARIANT) -> comparison(metadata, charVarcharCoercion, EQUAL, field, value);
                case EqualTo(Constant value) -> comparison(metadata, charVarcharCoercion, EQUAL, field, toShreddedConstant((Variant) value.value(), field.type()).orElseThrow());
            };
        });
        return unwrapIntegerCasts(rewritten, pathCasts, metadata, charVarcharCoercion);
    }

    /// Compares a column directly with constants of its own type, instead of casting it to the integer type of the constants. The
    /// planner does this for ordinary columns that are cast to a wider type. Only a comparison of a column is evaluated as a
    /// columnar filter.
    ///
    /// @param pathCasts the casts created for rewritten paths
    private static Expression unwrapIntegerCasts(Expression expression, Set<Cast> pathCasts, Metadata metadata, CharVarcharCoercion charVarcharCoercion)
    {
        return ExpressionTreeRewriter.rewriteWith(new ExpressionRewriter<>()
        {
            @Override
            public Expression rewriteCall(Call node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
            {
                Comparison comparison = matchComparison(node);
                if (comparison == null) {
                    return null;
                }
                if (castIntegerColumn(comparison.left(), pathCasts) instanceof Reference column && convertInteger(comparison.right(), column.type()).orElse(null) instanceof Constant constant) {
                    return comparison(metadata, charVarcharCoercion, comparison.operator(), column, constant);
                }
                if (castIntegerColumn(comparison.right(), pathCasts) instanceof Reference column && convertInteger(comparison.left(), column.type()).orElse(null) instanceof Constant constant) {
                    return comparison(metadata, charVarcharCoercion, comparison.operator(), constant, column);
                }
                return null;
            }

            @Override
            public Expression rewriteIn(In node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
            {
                if (!(castIntegerColumn(node.value(), pathCasts) instanceof Reference column)) {
                    return null;
                }
                ImmutableList.Builder<Expression> constants = ImmutableList.builder();
                for (Expression value : node.valueList()) {
                    Optional<Constant> constant = convertInteger(value, column.type());
                    if (constant.isEmpty()) {
                        return null;
                    }
                    constants.add(constant.orElseThrow());
                }
                return new In(column, constants.build());
            }
        }, expression);
    }

    /// Returns the integer column that the expression casts to another integer type, or null if it is another expression or the
    /// cast can fail.
    ///
    /// A cast to a narrower type can fail, unless it is the cast of a path, because the rows with a value that does not fit are
    /// then not evaluated. In `CAST(CAST(v['a'] AS BIGINT) AS INTEGER)`, only the inner cast is that of a path.
    @Nullable
    private static Reference castIntegerColumn(Expression expression, Set<Cast> pathCasts)
    {
        if (expression instanceof Cast cast &&
                cast.expression() instanceof Reference column &&
                isIntegerType(column.type()) &&
                isIntegerType(cast.type()) &&
                (isExactCast(column.type(), cast.type()) || pathCasts.contains(cast))) {
            return column;
        }
        return null;
    }

    /// Returns the layout of the expression returned by [#rewrite] for the same types.
    public Map<Symbol, Integer> rewrittenLayout(List<Optional<Type>> types)
    {
        checkArgument(types.size() == paths.size(), "Expected %s types, but found %s", paths.size(), types.size());
        ImmutableMap.Builder<Symbol, Integer> rewrittenLayout = ImmutableMap.<Symbol, Integer>builder()
                .putAll(layout);
        for (int index = 0; index < types.size(); index++) {
            if (types.get(index).isPresent()) {
                rewrittenLayout.put(fieldSymbol(index, types.get(index).orElseThrow()), inputChannels.size() + index);
            }
        }
        return rewrittenLayout.buildOrThrow();
    }

    /// The names are the same for every expression, so that expressions over fields share compiled classes. The planner does not
    /// create columns with a dollar sign in the name.
    private static Symbol fieldSymbol(int index, Type type)
    {
        return new Symbol(type, "$variant_field_" + index);
    }

    /// @param pathCasts the casts that the replacement creates, which it adds before it returns them
    private static Expression rewritePaths(Expression expression, Map<Symbol, Integer> layout, Set<Cast> pathCasts, BiFunction<VariantPath, Expression, Expression> replacement)
    {
        return ExpressionTreeRewriter.rewriteWith(new PathRewriter(pathCasts, replacement), expression, layout);
    }

    /// Returns whether the expression is a cast of a variant column or of one of its fields.
    public static boolean isVariantPathCast(Expression expression)
    {
        return expression instanceof Cast cast && matchVariantFieldChain(cast.expression()).isPresent();
    }

    /// What an expression does with a field of a variant.
    sealed interface FieldUse
    {
        /// Returns whether the result for a variant null is the same as for a SQL null.
        default boolean variantNullIsNull()
        {
            return this instanceof CastTo;
        }

        record AsVariant()
                implements FieldUse {}

        record CastTo(Type type)
                implements FieldUse
        {
            public CastTo
            {
                requireNonNull(type, "type is null");
            }
        }

        /// The constant is not held as a [Variant], because variants of different types can be equal, such as `1` and `1.0`, but
        /// only one of them may be convertible to the type of the shredded column.
        ///
        /// @param value a constant that is not null
        record EqualTo(Constant value)
                implements FieldUse
        {
            public EqualTo
            {
                checkArgument(value.value() instanceof Variant, "value is not a variant: %s", value);
            }
        }
    }

    /// A chain of subscripts with constant names over a column, and the cast or comparison around it.
    record VariantPath(int channel, List<Slice> fieldNames, FieldUse use)
    {
        VariantPath
        {
            fieldNames = ImmutableList.copyOf(fieldNames);
            requireNonNull(use, "use is null");
        }

        /// Returns the shredded field that holds the values of this path, or empty if the path must be evaluated as written.
        ///
        /// @param narrowingCasts whether a cast to a narrower integer type can use the column, which can have values that do not fit
        Optional<ShreddedField> resolve(@Nullable VariantShreddingSchema schema, boolean narrowingCasts)
        {
            ImmutableList.Builder<Integer> fieldIndexes = ImmutableList.builder();
            VariantShreddingSchema fieldSchema = schema;
            for (Slice fieldName : fieldNames) {
                if (!(fieldSchema instanceof ObjectSchema objectSchema)) {
                    return Optional.empty();
                }
                int fieldIndex = objectSchema.fieldIndex(fieldName);
                if (fieldIndex < 0) {
                    return Optional.empty();
                }
                fieldIndexes.add(fieldIndex);
                fieldSchema = objectSchema.fields().get(fieldIndex).schema();
            }
            if (fieldSchema instanceof PrimitiveSchema(Type typedValueType, _)) {
                boolean convertible = switch (use) {
                    case AsVariant _ -> false;
                    case CastTo(Type type) -> isExactCast(typedValueType, type) || (narrowingCasts && isNarrowingIntegerCast(typedValueType, type));
                    case EqualTo(Constant value) -> toShreddedConstant((Variant) value.value(), typedValueType).isPresent();
                };
                if (convertible) {
                    return Optional.of(new ShreddedField(typedValueType, fieldIndexes.build()));
                }
            }
            if (fieldNames.isEmpty()) {
                return Optional.empty();
            }
            // The expression still handles a variant for each row, but only of the field instead of the whole object
            return Optional.of(new ShreddedField(VARIANT, fieldIndexes.build()));
        }
    }

    /// A field of a shredded variant.
    ///
    /// The column does not have the values of every row. For a cast to a narrower integer type, it can also have values that the
    /// cast fails for. The reader marks these rows as unshredded.
    ///
    /// @param type the type of the column that is read, or `VARIANT` to read the field as a variant
    /// @param fieldIndexes the index of the field in each object, starting at the root. Empty for the root itself.
    record ShreddedField(Type type, List<Integer> fieldIndexes)
    {
        ShreddedField
        {
            requireNonNull(type, "type is null");
            fieldIndexes = ImmutableList.copyOf(fieldIndexes);
        }
    }

    private static final class PathRewriter
            extends ExpressionRewriter<Map<Symbol, Integer>>
    {
        private final Set<Cast> pathCasts;
        private final BiFunction<VariantPath, Expression, Expression> replacement;

        private PathRewriter(Set<Cast> pathCasts, BiFunction<VariantPath, Expression, Expression> replacement)
        {
            this.pathCasts = requireNonNull(pathCasts, "pathCasts is null");
            this.replacement = requireNonNull(replacement, "replacement is null");
        }

        @Override
        public Expression rewriteCast(Cast node, Map<Symbol, Integer> layout, ExpressionTreeRewriter<Map<Symbol, Integer>> treeRewriter)
        {
            return replacePath(node, node.expression(), new CastTo(node.type()), layout);
        }

        @Override
        public Expression rewriteCall(Call node, Map<Symbol, Integer> layout, ExpressionTreeRewriter<Map<Symbol, Integer>> treeRewriter)
        {
            if (matchComparison(node) instanceof Comparison.Equal(Expression left, Expression right)) {
                if (right instanceof Constant constant && constant.value() instanceof Variant) {
                    return replaceComparison(node, left, constant, layout);
                }
                if (left instanceof Constant constant && constant.value() instanceof Variant) {
                    return replaceComparison(node, right, constant, layout);
                }
                return null;
            }
            if (!isFieldSubscript(node)) {
                return null;
            }
            return replacePath(node, node, new AsVariant(), layout);
        }

        @Nullable
        private Expression replaceComparison(Expression node, Expression field, Constant constant, Map<Symbol, Integer> layout)
        {
            // A value that is missing from the shredded columns is a variant null for the column itself, but a SQL null for a field
            if (field instanceof Reference) {
                return null;
            }
            return replacePath(node, field, new EqualTo(constant), layout);
        }

        /// Returns null, which continues with the children, if the field is not a path.
        @Nullable
        private Expression replacePath(Expression node, Expression field, FieldUse use, Map<Symbol, Integer> layout)
        {
            Optional<VariantFieldChain> path = matchVariantFieldChain(field);
            if (path.isEmpty()) {
                return null;
            }
            Integer channel = layout.get(path.orElseThrow().column());
            if (channel == null) {
                return null;
            }
            return replacement.apply(new VariantPath(channel, path.orElseThrow().fieldNames(), use), node);
        }

        @Override
        public Expression rewriteLambda(Lambda node, Map<Symbol, Integer> layout, ExpressionTreeRewriter<Map<Symbol, Integer>> treeRewriter)
        {
            // Lambdas read their parameters and captured values, not the columns
            return node;
        }

        @Override
        public Expression rewriteLet(Let node, Map<Symbol, Integer> layout, ExpressionTreeRewriter<Map<Symbol, Integer>> treeRewriter)
        {
            Expression value = treeRewriter.rewrite(node.value(), layout);
            Expression body = treeRewriter.rewrite(node.body(), Maps.filterKeys(layout, symbol -> !symbol.equals(node.name())));
            if (value == node.value() && body == node.body()) {
                return node;
            }
            if (value != node.value() && (value instanceof Reference || castIntegerColumn(value, pathCasts) != null)) {
                // The planner only binds the value of a BETWEEN if it is not a column, and a range is only recognized on a column
                return inlineSymbols(symbol -> symbol.equals(node.name()) ? value : symbol.toSymbolReference(), body);
            }
            return new Let(node.name(), value, body);
        }
    }
}
