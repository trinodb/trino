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
package io.trino.sql.planner.v2.cascades.property;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

final class TestRowConstraints
{
    private static final int A = 0;
    private static final int B = 1;
    private static final int C = 2;
    private static final int D = 3;

    @Test
    void testEquivalenceIsTransitive()
    {
        RowConstraints constraints = RowConstraints.none()
                .withEquivalent(D, C)
                .withEquivalent(A, B)
                .withEquivalent(B, C);
        assertThat(constraints.equivalences().classes()).containsExactly(SymbolSet.of(A, B, C, D));
        assertThat(constraints.canonical(D)).isEqualTo(A);
    }

    @Test
    void testClosure()
    {
        RowConstraints constraints = RowConstraints.none()
                .withConstants(SymbolSet.of(D))
                .withUniqueKey(SymbolSet.of(A), SymbolSet.of(A, B))
                .withEquivalent(B, C);
        // a determines b, which equals c. The constant d is always determined.
        assertThat(constraints.closure(SymbolSet.of(A))).isEqualTo(SymbolSet.of(A, B, D));
        assertThat(constraints.closure(SymbolSet.of(C))).isEqualTo(SymbolSet.of(B, D));
    }

    @Test
    void testUniqueKeys()
    {
        RowConstraints constraints = RowConstraints.none()
                .withUniqueKey(SymbolSet.of(A, B), SymbolSet.of(A, B, C, D))
                .withConstants(SymbolSet.of(B));
        assertThat(constraints.isUnique(SymbolSet.of(A))).isTrue();
        assertThat(constraints.isUnique(SymbolSet.of(C))).isFalse();
        assertThat(constraints.withoutUniqueKeys().isUnique(SymbolSet.of(A, B))).isFalse();
    }

    @Test
    void testNullExtensionKeepsOnlyEquivalences()
    {
        RowConstraints constraints = RowConstraints.none()
                .withEquivalent(A, B)
                .withConstants(SymbolSet.of(C))
                .withUniqueKey(SymbolSet.of(A), SymbolSet.of(A, D))
                .withNonNull(SymbolSet.of(D))
                .nullExtended();
        assertThat(constraints.canonical(B)).isEqualTo(A);
        assertThat(constraints.isConstant(C)).isFalse();
        assertThat(constraints.closure(SymbolSet.of(A))).isEqualTo(SymbolSet.of(A));
        assertThat(constraints.isUnique(SymbolSet.of(A))).isFalse();
        assertThat(constraints.isNonNull(D)).isFalse();
    }
}
