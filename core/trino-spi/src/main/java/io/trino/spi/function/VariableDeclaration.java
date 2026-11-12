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
package io.trino.spi.function;

import java.util.Optional;

import static java.util.Objects.requireNonNull;

/// A variable declared by a function [Signature]: a hole bound when the signature is resolved
/// against actual arguments. It is either a [type variable][TypeVariable] (e.g. the `E` of
/// `array(E)`) carrying its [constraints][TypeVariableConstraint], or a
/// [numeric variable][NumericVariable] (e.g. the `p` of `decimal(p, s)`) carrying its
/// [definition][NumericVariableConstraint], or a [collation variable][CollationVariable] (e.g.
/// the `c` of `varchar(x) COLLATE c`).
public sealed interface VariableDeclaration
        permits VariableDeclaration.CollationVariable,
                VariableDeclaration.NumericVariable,
                VariableDeclaration.TypeVariable
{
    String name();

    record TypeVariable(TypeVariableConstraint constraint)
            implements VariableDeclaration
    {
        public TypeVariable
        {
            requireNonNull(constraint, "constraint is null");
        }

        @Override
        public String name()
        {
            return constraint.getName();
        }
    }

    /// A collation bound from the collations of the character strings at its positions. When
    /// `compared`, the function compares those strings, so their collations are determined
    /// (ISO/IEC 9075-2 9.15) and the strings are compared under the result; otherwise they combine
    /// (9.5), as for concatenation, and the result of a combination without a collation has the
    /// default collation and derivation none.
    /// A collation variable. A compared variable's strings are compared, so their collation is
    /// determined (ISO/IEC 9075-2 9.15); one compared in a fixed collation, such as `ucs_basic` for a
    /// function that compares code points, binds only that collation.
    record CollationVariable(String name, boolean compared, Optional<String> comparedIn)
            implements VariableDeclaration
    {
        public CollationVariable
        {
            requireNonNull(name, "name is null");
            requireNonNull(comparedIn, "comparedIn is null");
            if (comparedIn.isPresent() && !compared) {
                throw new IllegalArgumentException("A collation variable compared in a collation is compared");
            }
        }
    }

    record NumericVariable(NumericVariableConstraint constraint)
            implements VariableDeclaration
    {
        public NumericVariable
        {
            requireNonNull(constraint, "constraint is null");
        }

        @Override
        public String name()
        {
            return constraint.getName();
        }
    }
}
