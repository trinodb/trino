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
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.metadata.QualifiedObjectName;
import io.trino.sql.tree.Delete;
import io.trino.sql.tree.Merge;
import io.trino.sql.tree.Node;
import io.trino.sql.tree.Table;
import io.trino.sql.tree.WithQuery;

import java.util.HashSet;
import java.util.Set;

import static io.trino.metadata.MetadataUtil.createQualifiedObjectName;
import static io.trino.sql.tree.AstTraversal.forEachChild;
import static java.util.Locale.ENGLISH;

final class TableNamesExtractor
{
    private TableNamesExtractor() {}

    /**
     * Returns the names of the tables, views, and materialized views the node reads, resolved in
     * the session. The result leaves out names that might refer to a WITH query, names with a
     * version or branch, the targets of DELETE, UPDATE, and MERGE, and names that do not resolve.
     */
    public static Set<QualifiedObjectName> extractTableNames(Session session, Node node)
    {
        ImmutableList.Builder<Table> tables = ImmutableList.builder();
        Set<String> withQueryNames = new HashSet<>();
        collectTables(node, tables, withQueryNames);

        ImmutableSet.Builder<QualifiedObjectName> names = ImmutableSet.builder();
        for (Table table : tables.build()) {
            if (table.getQueryPeriod().isPresent() || table.getBranch().isPresent()) {
                continue;
            }
            if (table.getName().getPrefix().isEmpty() && withQueryNames.contains(table.getName().getSuffix().toLowerCase(ENGLISH))) {
                continue;
            }
            try {
                names.add(createQualifiedObjectName(session, table, table.getName()));
            }
            catch (RuntimeException _) {
                // the analysis reports the invalid name
            }
        }
        return names.build();
    }

    private static void collectTables(Node node, ImmutableList.Builder<Table> tables, Set<String> withQueryNames)
    {
        switch (node) {
            case Table table -> tables.add(table);
            case WithQuery withQuery -> {
                withQueryNames.add(withQuery.getName().getValue().toLowerCase(ENGLISH));
                forEachChild(withQuery, child -> collectTables(child, tables, withQueryNames));
            }
            case Delete delete -> delete.getWhere().ifPresent(where -> collectTables(where, tables, withQueryNames));
            case Merge merge -> collectChildren(merge, merge.getTarget(), tables, withQueryNames);
            default -> forEachChild(node, child -> collectTables(child, tables, withQueryNames));
        }
    }

    private static void collectChildren(Node node, Node excludedChild, ImmutableList.Builder<Table> tables, Set<String> withQueryNames)
    {
        forEachChild(node, child -> {
            if (child != excludedChild) {
                collectTables(child, tables, withQueryNames);
            }
        });
    }
}
