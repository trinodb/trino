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

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableMultimap;
import io.trino.metadata.QualifiedObjectName;
import io.trino.security.AllowAllAccessControl;
import io.trino.spi.eventlistener.ColumnInfo;
import io.trino.spi.eventlistener.TableInfo;
import io.trino.spi.security.Identity;
import io.trino.spi.type.Type;
import io.trino.sql.analyzer.Analysis.TableAndBranch;
import io.trino.sql.tree.Expression;
import io.trino.sql.tree.LongLiteral;
import io.trino.sql.tree.NodeLocation;
import io.trino.sql.tree.QualifiedName;
import io.trino.sql.tree.Table;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

public class TestAnalysis
{
    private static final QualifiedObjectName TABLE_NAME = new QualifiedObjectName("catalog", "schema", "t");
    private static final TableAndBranch TABLE_AND_BRANCH = new TableAndBranch(TABLE_NAME, Optional.empty());

    @Test
    public void testGetReferencedTablesCaseInsensitiveColumnMasks()
    {
        Analysis analysis = newAnalysis();
        Table table = registerTable(analysis, QualifiedName.of("t"), TABLE_NAME);
        analysis.addColumnMask(table, qualifiedField(QualifiedName.of("t"), "MixedCol", BIGINT), mask(1));
        analysis.addColumnMask(table, qualifiedField(QualifiedName.of("t"), "\uD801\uDC00x", BIGINT), mask(2));
        analysis.addColumnMask(table, qualifiedField(QualifiedName.of("t"), "Expanded_I\u0307", BIGINT), mask(3));
        addColumnReferences(analysis, "user", TABLE_AND_BRANCH, "mixedcol", "\uD801\uDC00x", "Expanded_\u0130", "unmasked");

        TableInfo tableInfo = analysis.getReferencedTables().getFirst();
        assertThat(tableInfo.getColumns())
                .extracting(ColumnInfo::getColumn, ColumnInfo::getMask)
                .containsExactlyInAnyOrder(
                        tuple("mixedcol", Optional.of("1")),
                        tuple("\uD801\uDC00x", Optional.of("2")),
                        tuple("Expanded_\u0130", Optional.of("3")),
                        tuple("unmasked", Optional.empty()));
    }

    @Test
    public void testGetReferencedTablesDuplicateMatchingMasks()
    {
        // Two matching masks for a referenced column throw IllegalArgumentException preserving entry order
        Analysis analysis = newAnalysis();
        Table table = registerTable(analysis, QualifiedName.of("t"), TABLE_NAME);
        analysis.addColumnMask(table, qualifiedField(QualifiedName.of("t"), "dup", BIGINT), mask(1));
        analysis.addColumnMask(table, qualifiedField(QualifiedName.of("t"), "DUP", VARCHAR), mask(2));
        addColumnReferences(analysis, "user", TABLE_AND_BRANCH, "dup", "other");

        assertThatThrownBy(analysis::getReferencedTables)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("expected one element but was:")
                .hasMessageMatching("(?s).*t\\.dup:bigint=1.*t\\.DUP:varchar=2.*");

        // Duplicate masks on an unreferenced column do not fail resolution of other columns
        Analysis unreferencedDuplicate = newAnalysis();
        Table unrefTable = registerTable(unreferencedDuplicate, QualifiedName.of("t"), TABLE_NAME);
        unreferencedDuplicate.addColumnMask(unrefTable, qualifiedField(QualifiedName.of("t"), "dup", BIGINT), mask(1));
        unreferencedDuplicate.addColumnMask(unrefTable, qualifiedField(QualifiedName.of("t"), "DUP", VARCHAR), mask(2));
        unreferencedDuplicate.addColumnMask(unrefTable, qualifiedField(QualifiedName.of("t"), "ok", BIGINT), mask(3));
        addColumnReferences(unreferencedDuplicate, "user", TABLE_AND_BRANCH, "ok", "plain");

        assertThat(unreferencedDuplicate.getReferencedTables().getFirst().getColumns())
                .extracting(ColumnInfo::getColumn, ColumnInfo::getMask)
                .containsExactlyInAnyOrder(
                        tuple("ok", Optional.of("3")),
                        tuple("plain", Optional.empty()));
    }

    @Test
    public void testGetReferencedTablesMergesColumnReferencesInOrder()
    {
        Analysis analysis = newAnalysis();
        Table table = registerTable(analysis, QualifiedName.of("catalog", "schema", "t"), TABLE_NAME);
        analysis.addColumnMask(table, qualifiedField(QualifiedName.of("catalog", "schema", "t"), "a", BIGINT), mask(1));
        analysis.addColumnMask(table, qualifiedField(QualifiedName.of("catalog", "schema", "t"), "b", BIGINT), mask(2));
        // Each identity's set is a HashSet, so add one new column per identity to keep order deterministic
        addColumnReferences(analysis, "user1", TABLE_AND_BRANCH, "b");
        addColumnReferences(analysis, "user2", TABLE_AND_BRANCH, "b", "a");
        addColumnReferences(analysis, "user3", TABLE_AND_BRANCH, "a", "c");

        TableInfo tableInfo = analysis.getReferencedTables().getFirst();
        assertThat(tableInfo.getColumns())
                .extracting(ColumnInfo::getColumn, ColumnInfo::getMask)
                .containsExactly(
                        tuple("b", Optional.of("2")),
                        tuple("a", Optional.of("1")),
                        tuple("c", Optional.empty()));
    }

    private static Analysis newAnalysis()
    {
        return new Analysis(null, ImmutableMap.of(), QueryType.OTHERS);
    }

    private static Expression mask(int value)
    {
        return new LongLiteral(new NodeLocation(1, 1), String.valueOf(value));
    }

    private static Table registerTable(Analysis analysis, QualifiedName astName, QualifiedObjectName qualifiedName)
    {
        Table table = new Table(astName);
        analysis.registerTable(table, Optional.empty(), qualifiedName, Optional.empty(), "user", Scope.create(), Optional.empty());
        return table;
    }

    private static void addColumnReferences(Analysis analysis, String user, TableAndBranch tableAndBranch, String... columns)
    {
        analysis.addTableColumnReferences(
                new AllowAllAccessControl(),
                Identity.ofUser(user),
                ImmutableMultimap.<TableAndBranch, String>builder()
                        .putAll(tableAndBranch, columns)
                        .build());
    }

    private static Field qualifiedField(QualifiedName relationAlias, String name, Type type)
    {
        return Field.newQualified(relationAlias, Optional.of(name), type, false, Optional.empty(), Optional.empty(), Optional.empty(), false);
    }
}
