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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSortedSet;
import io.trino.spi.type.Collation;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.ImmutableSortedSet.toImmutableSortedSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.spi.type.Collation.UCS_BASIC;
import static java.util.Comparator.naturalOrder;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;

/// The SQL rules for the collation of a character string expression.
///
/// Each character string expression has a [Collated] value: a collation and a [Derivation]
/// recording how it was established. [#combine] implements the result of data type combinations
/// (ISO/IEC 9075-2, 9.5), used wherever operand types are combined into one, and [#determine]
/// implements collation determination (9.15), used by operations that compare strings.
///
/// A value of an array, map, or row type contains strings, and each has its own derivation: a
/// [CollationShape] records the derivation of every string a value contains, and the rules apply
/// position by position, as comparing rows compares their fields pairwise (ISO/IEC 9075-2, 8.2).
///
/// The rules are independent of how expressions are traversed, so any expression analyzer can
/// apply them at its own combination points.
public final class CollationSemantics
{
    private CollationSemantics() {}

    /// How an expression's collation was established, ordered from weakest to strongest.
    public enum Derivation
    {
        /// A literal, or an expression computed only from literals. Yields to any other operand.
        /// The SQL standard makes literals implicit; this level departs from it so that a
        /// collated column can be compared with a literal.
        COERCIBLE,
        /// Declared by a type: a column, a parameter, or a cast.
        IMPLICIT,
        /// Named by a `COLLATE` clause.
        EXPLICIT,
        /// The combination of implicit operands with different collations. It has no collation
        /// and cannot be compared.
        NONE,
    }

    /// The collation and derivation of a character string expression.
    public record Collated(Collation collation, Derivation derivation, Set<String> conflicting)
    {
        public Collated
        {
            requireNonNull(collation, "collation is null");
            requireNonNull(derivation, "derivation is null");
            conflicting = ImmutableSortedSet.copyOf(conflicting);
            if ((derivation == Derivation.NONE) == conflicting.isEmpty()) {
                throw new IllegalArgumentException("Only derivation NONE has conflicting collations");
            }
        }

        public static Collated coercible()
        {
            return new Collated(UCS_BASIC, Derivation.COERCIBLE, Set.of());
        }

        public static Collated implicit(Collation collation)
        {
            return new Collated(collation, Derivation.IMPLICIT, Set.of());
        }

        public static Collated explicit(Collation collation)
        {
            return new Collated(collation, Derivation.EXPLICIT, Set.of());
        }

        static Collated none(Set<String> conflicting)
        {
            return new Collated(UCS_BASIC, Derivation.NONE, conflicting);
        }
    }

    /// The derivations of the strings a value contains, mirroring the structure of its type.
    public sealed interface CollationShape
    {
        /// A character string.
        record Leaf(Collated collated)
                implements CollationShape
        {
            public Leaf
            {
                requireNonNull(collated, "collated is null");
            }
        }

        record ArrayShape(CollationShape element)
                implements CollationShape
        {
            public ArrayShape
            {
                requireNonNull(element, "element is null");
            }
        }

        record MapShape(CollationShape key, CollationShape value)
                implements CollationShape
        {
            public MapShape
            {
                requireNonNull(key, "key is null");
                requireNonNull(value, "value is null");
            }
        }

        record RowShape(List<CollationShape> fields)
                implements CollationShape
        {
            public RowShape
            {
                fields = ImmutableList.copyOf(fields);
            }
        }

        /// A value without strings, or of a type whose strings are not tracked.
        enum Opaque
                implements CollationShape
        {
            OPAQUE
        }

        /// The first string the value contains that has derivation none, if any.
        default Optional<Collated> firstNone()
        {
            return switch (this) {
                case Leaf(Collated collated) -> collated.derivation() == Derivation.NONE ? Optional.of(collated) : Optional.empty();
                case ArrayShape(CollationShape element) -> element.firstNone();
                case MapShape(CollationShape key, CollationShape value) -> key.firstNone().or(value::firstNone);
                case RowShape(List<CollationShape> fields) -> fields.stream()
                        .map(CollationShape::firstNone)
                        .flatMap(Optional::stream)
                        .findFirst();
                case Opaque _ -> Optional.empty();
            };
        }

        /// This shape with each contained string's derivation transformed.
        default CollationShape map(Function<Collated, Collated> function)
        {
            return switch (this) {
                case Leaf(Collated collated) -> new Leaf(function.apply(collated));
                case ArrayShape(CollationShape element) -> new ArrayShape(element.map(function));
                case MapShape(CollationShape key, CollationShape value) -> new MapShape(key.map(function), value.map(function));
                case RowShape(List<CollationShape> fields) -> new RowShape(fields.stream()
                        .map(field -> field.map(function))
                        .collect(toImmutableList()));
                case Opaque opaque -> opaque;
            };
        }

        /// The shape of a reference to a relation column by name: implicit with the column's
        /// collation (ISO/IEC 9075-2 6.6 SR 18), whether the column was explicit or, for a column
        /// computed only from literals, coercible, as a stored column or a view's column is. A
        /// string with derivation none keeps it.
        default CollationShape asReference()
        {
            return map(collated -> collated.derivation() == Derivation.EXPLICIT || collated.derivation() == Derivation.COERCIBLE
                    ? Collated.implicit(collated.collation())
                    : collated);
        }

        /// The shape of a subquery's value: its output column's declared type, including an
        /// explicit derivation (7.19 SR 5, 7). A literal yields only where it is written, so a
        /// coercible string becomes implicit.
        default CollationShape asSubqueryValue()
        {
            return map(collated -> collated.derivation() == Derivation.COERCIBLE ? Collated.implicit(collated.collation()) : collated);
        }
    }

    /// The result of combining operands into one value, such as the branches of a `CASE`.
    ///
    /// 1. All explicit operands must have the same collation, and the result is explicit with it.
    /// 2. Otherwise, implicit operands with the same collation give an implicit result; implicit
    ///    operands with different collations give derivation none. A none operand gives none.
    /// 3. Otherwise, the result is coercible.
    ///
    /// The rule is commutative and associative.
    ///
    /// @throws CollationConflictException if explicit operands have different collations
    public static Collated combine(List<Collated> operands)
    {
        Optional<Collation> explicit = Optional.empty();
        for (Collated operand : operands) {
            if (operand.derivation() == Derivation.EXPLICIT) {
                if (explicit.isPresent() && !explicit.get().equals(operand.collation())) {
                    throw new CollationConflictException(Derivation.EXPLICIT, ImmutableSortedSet.of(explicit.get().name(), operand.collation().name()));
                }
                explicit = Optional.of(operand.collation());
            }
        }
        if (explicit.isPresent()) {
            return Collated.explicit(explicit.get());
        }

        ImmutableSortedSet.Builder<String> implicitNames = ImmutableSortedSet.naturalOrder();
        Optional<Collation> implicit = Optional.empty();
        boolean none = false;
        for (Collated operand : operands) {
            switch (operand.derivation()) {
                case IMPLICIT -> {
                    implicitNames.add(operand.collation().name());
                    implicit = Optional.of(operand.collation());
                }
                case NONE -> {
                    implicitNames.addAll(operand.conflicting());
                    none = true;
                }
                case COERCIBLE, EXPLICIT -> {}
            }
        }
        Set<String> names = implicitNames.build();
        if (none || names.size() > 1) {
            return Collated.none(names);
        }
        if (implicit.isPresent()) {
            return Collated.implicit(implicit.get());
        }
        return Collated.coercible();
    }

    /// The collation an operation compares its operands with (ISO/IEC 9075-2 9.15).
    ///
    /// 1. If any operand is explicit, the explicit operands must have the same collation, and it
    ///    is used (rule 4b).
    /// 2. Otherwise, the implicit operands must have the same collation, and it is used (rule 4e).
    ///    An operand with derivation none has no collation and does not take part, so a value
    ///    combining different implicit collations can be compared with an implicit one.
    /// 3. Otherwise, if every operand is coercible, their collation is used. Coercible operands
    ///    only have the default collation.
    ///
    /// At least one operand must have a collation (rule 2).
    ///
    /// @throws CollationConflictException if the operands' collations conflict, or none has one
    public static Collation determine(List<Collated> operands)
    {
        return determine(operands, Optional.empty());
    }

    /// [#determine(List)] in a SQL-session that may have a SQL-session collation. When no operand
    /// is explicit, the SQL-session collation takes precedence over the implicit and coercible
    /// collations, even when they agree (rule 4c). It does not make up for operands none of
    /// which has a collation (rule 2), and different explicit collations still conflict.
    ///
    /// @throws CollationConflictException if explicit collations conflict, no operand has a
    ///         collation, or, without a SQL-session collation, the implicit collations conflict
    public static Collation determine(List<Collated> operands, Optional<Collation> sessionCollation)
    {
        Optional<Collation> explicit = Optional.empty();
        for (Collated operand : operands) {
            if (operand.derivation() == Derivation.EXPLICIT) {
                if (explicit.isPresent() && !explicit.get().equals(operand.collation())) {
                    throw new CollationConflictException(Derivation.EXPLICIT, ImmutableSortedSet.of(explicit.get().name(), operand.collation().name()));
                }
                explicit = Optional.of(operand.collation());
            }
        }
        if (explicit.isPresent()) {
            return explicit.get();
        }

        Set<String> conflicting = operands.stream()
                .filter(operand -> operand.derivation() == Derivation.NONE)
                .flatMap(operand -> operand.conflicting().stream())
                .collect(toImmutableSortedSet(naturalOrder()));
        if (!operands.isEmpty() && operands.stream().allMatch(operand -> operand.derivation() == Derivation.NONE)) {
            // no operand has a collation, which no SQL-session collation makes up for (rule 2)
            throw new CollationConflictException(Derivation.IMPLICIT, conflicting);
        }
        if (sessionCollation.isPresent()) {
            // the SQL-session collation takes precedence over every implicit collation (rule 4c)
            return sessionCollation.get();
        }

        Set<Collation> implicit = operands.stream()
                .filter(operand -> operand.derivation() == Derivation.IMPLICIT)
                .map(Collated::collation)
                .collect(toImmutableSet());
        if (implicit.size() > 1) {
            throw new CollationConflictException(Derivation.IMPLICIT, implicit.stream().map(Collation::name).collect(toImmutableSortedSet(naturalOrder())));
        }
        if (implicit.size() == 1) {
            return getOnlyElement(implicit);
        }

        if (!conflicting.isEmpty()) {
            // every operand that has a collation is coercible, and at least one has none
            throw new CollationConflictException(Derivation.IMPLICIT, conflicting);
        }
        return UCS_BASIC;
    }

    /// [#combine(List)] applied to the strings at each position of values combined into one.
    /// Opaque operands, such as nulls, do not take part. Operands of different structure combine
    /// into an opaque shape, which leaves the type mismatch to type checking.
    ///
    /// @throws CollationConflictException if explicit operands at a position have different collations
    public static CollationShape combineShapes(List<CollationShape> operands)
    {
        return structurally(operands, CollationSemantics::combine, CollationSemantics::combine);
    }

    /// The collation each string position is compared with, as [#determine(List)] at each
    /// position. Each leaf of the result is the determined collation with derivation implicit.
    ///
    /// @throws CollationConflictException if the collations at a position conflict
    public static CollationShape determineShapes(List<CollationShape> operands)
    {
        return determineShapes(operands, Optional.empty());
    }

    /// [#determineShapes(List)] with [#determine(List,Optional)] at each position. The keys of a
    /// map are determined without the SQL-session collation: a map's keys are distinct only under
    /// their own collation, so comparing maps under another would make keys equal.
    public static CollationShape determineShapes(List<CollationShape> operands, Optional<Collation> sessionCollation)
    {
        return structurally(
                operands,
                leaves -> Collated.implicit(determine(leaves, sessionCollation)),
                leaves -> Collated.implicit(determine(leaves, Optional.empty())));
    }

    // applies the rule at each string position, and the key rule within the keys of maps
    private static CollationShape structurally(List<CollationShape> operands, Function<List<Collated>, Collated> rule, Function<List<Collated>, Collated> keyRule)
    {
        List<CollationShape> present = operands.stream()
                .filter(operand -> !(operand instanceof CollationShape.Opaque))
                .collect(toImmutableList());
        if (present.isEmpty()) {
            return CollationShape.Opaque.OPAQUE;
        }
        CollationShape first = present.getFirst();
        return switch (first) {
            case CollationShape.Leaf _ -> {
                ImmutableList.Builder<Collated> leaves = ImmutableList.builder();
                for (CollationShape operand : present) {
                    if (!(operand instanceof CollationShape.Leaf(Collated collated))) {
                        yield CollationShape.Opaque.OPAQUE;
                    }
                    leaves.add(collated);
                }
                yield new CollationShape.Leaf(rule.apply(leaves.build()));
            }
            case CollationShape.ArrayShape _ -> {
                ImmutableList.Builder<CollationShape> elements = ImmutableList.builder();
                for (CollationShape operand : present) {
                    if (!(operand instanceof CollationShape.ArrayShape(CollationShape element))) {
                        yield CollationShape.Opaque.OPAQUE;
                    }
                    elements.add(element);
                }
                yield new CollationShape.ArrayShape(structurally(elements.build(), rule, keyRule));
            }
            case CollationShape.MapShape _ -> {
                ImmutableList.Builder<CollationShape> keys = ImmutableList.builder();
                ImmutableList.Builder<CollationShape> values = ImmutableList.builder();
                for (CollationShape operand : present) {
                    if (!(operand instanceof CollationShape.MapShape(CollationShape key, CollationShape value))) {
                        yield CollationShape.Opaque.OPAQUE;
                    }
                    keys.add(key);
                    values.add(value);
                }
                // a map's keys are distinct under their collation, so relabeling the keys of an
                // existing map to another collation could make two of them equal: the keys of every
                // operand must already have the same collation
                List<CollationShape> keyShapes = keys.build();
                requireSameKeyCollations(keyShapes);
                yield new CollationShape.MapShape(structurally(keyShapes, keyRule, keyRule), structurally(values.build(), rule, keyRule));
            }
            case CollationShape.RowShape(List<CollationShape> firstFields) -> {
                int arity = firstFields.size();
                List<ImmutableList.Builder<CollationShape>> fields = IntStream.range(0, arity)
                        .mapToObj(_ -> ImmutableList.<CollationShape>builder())
                        .collect(toImmutableList());
                for (CollationShape operand : present) {
                    if (!(operand instanceof CollationShape.RowShape(List<CollationShape> operandFields)) || operandFields.size() != arity) {
                        yield CollationShape.Opaque.OPAQUE;
                    }
                    for (int i = 0; i < arity; i++) {
                        fields.get(i).add(operandFields.get(i));
                    }
                }
                yield new CollationShape.RowShape(fields.stream()
                        .map(field -> structurally(field.build(), rule, keyRule))
                        .collect(toImmutableList()));
            }
            case CollationShape.Opaque opaque -> opaque;
        };
    }

    // fails when the keys of maps have strings of different collations at one position, such as
    // one field of a row key, whatever their derivations: a map built with some keys cannot be
    // relabeled to other ones
    private static void requireSameKeyCollations(List<CollationShape> keys)
    {
        List<CollationShape> present = keys.stream()
                .filter(key -> key != CollationShape.Opaque.OPAQUE)
                .collect(toImmutableList());
        if (present.isEmpty()) {
            return;
        }
        if (present.stream().allMatch(CollationShape.Leaf.class::isInstance)) {
            Set<String> collations = present.stream()
                    .map(key -> ((CollationShape.Leaf) key).collated())
                    .filter(collated -> collated.derivation() != Derivation.COERCIBLE)
                    .map(collated -> collated.collation().name())
                    .collect(toImmutableSortedSet(naturalOrder()));
            if (collations.size() > 1) {
                throw new CollationConflictException(Derivation.IMPLICIT, collations);
            }
            return;
        }
        if (present.stream().allMatch(CollationShape.ArrayShape.class::isInstance)) {
            requireSameKeyCollations(present.stream().map(key -> ((CollationShape.ArrayShape) key).element()).collect(toImmutableList()));
            return;
        }
        if (present.stream().allMatch(CollationShape.MapShape.class::isInstance)) {
            requireSameKeyCollations(present.stream().map(key -> ((CollationShape.MapShape) key).key()).collect(toImmutableList()));
            requireSameKeyCollations(present.stream().map(key -> ((CollationShape.MapShape) key).value()).collect(toImmutableList()));
            return;
        }
        if (present.stream().allMatch(CollationShape.RowShape.class::isInstance)) {
            int arity = ((CollationShape.RowShape) present.getFirst()).fields().size();
            if (present.stream().allMatch(key -> ((CollationShape.RowShape) key).fields().size() == arity)) {
                for (int field = 0; field < arity; field++) {
                    int index = field;
                    requireSameKeyCollations(present.stream().map(key -> ((CollationShape.RowShape) key).fields().get(index)).collect(toImmutableList()));
                }
            }
        }
        // keys of different structure are left to type checking
    }

    /// Operands whose collations cannot be combined or compared.
    public static class CollationConflictException
            extends RuntimeException
    {
        private final Derivation derivation;
        private final Set<String> collations;

        public CollationConflictException(Derivation derivation, Set<String> collations)
        {
            super("%s collations %s conflict".formatted(derivation.name().toLowerCase(ENGLISH), collations));
            this.derivation = derivation;
            this.collations = ImmutableSortedSet.copyOf(collations);
        }

        public Derivation derivation()
        {
            return derivation;
        }

        public Set<String> collations()
        {
            return collations;
        }
    }
}
