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
package io.trino.sql.planner.v2.cascades;

import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.TableScanNode;

import java.util.HashMap;
import java.util.Map;
import java.util.Map.Entry;
import java.util.OptionalDouble;

/**
 * Estimates how many combinations of values some columns have.
 * <p>
 * The columns of different tables are taken to be independent. The columns of one table are not: a query
 * that groups by the key of a customer often also groups by the name, and there cannot be more
 * combinations of them than there are customers. For this, the estimator remembers which table each symbol
 * comes from.
 */
final class GroupCountEstimator
{
    private final Map<Symbol, Column> columns = new HashMap<>();

    void addTable(TableScanNode scan, PlanNodeStatsEstimate stats)
    {
        Table table = new Table(scan.getId(), stats.getOutputRowCount());
        scan.getOutputSymbols().forEach(symbol -> columns.put(symbol, new Column(table, stats.getSymbolStatistics(symbol).getDistinctValuesCount())));
    }

    void addProjection(Assignments assignments)
    {
        assignments.forEach((output, expression) -> {
            if (expression instanceof Reference reference && columns.containsKey(Symbol.from(reference))) {
                columns.put(output, columns.get(Symbol.from(reference)));
            }
        });
    }

    OptionalDouble tableDistinctValues(Symbol symbol)
    {
        Column column = columns.get(symbol);
        if (column == null || Double.isNaN(column.distinctValues())) {
            return OptionalDouble.empty();
        }
        return OptionalDouble.of(column.distinctValues());
    }

    /**
     * Returns the number of combinations of some symbols. This can be more than there are rows.
     *
     * @param distinctValues for each symbol, how many values it has in the rows to group
     */
    double groupCount(Map<Symbol, Double> distinctValues)
    {
        double otherGroups = 1;
        Map<Table, Combinations> tables = new HashMap<>();
        for (Entry<Symbol, Double> entry : distinctValues.entrySet()) {
            Column column = columns.get(entry.getKey());
            if (column == null) {
                otherGroups *= entry.getValue();
            }
            else {
                tables.merge(column.table(), new Combinations(entry.getValue(), column.rowCount(entry.getValue())), Combinations::with);
            }
        }
        return tables.values().stream()
                .mapToDouble(Combinations::count)
                .reduce(otherGroups, (left, right) -> left * right);
    }

    private record Table(PlanNodeId id, double rowCount) {}

    /**
     * @param distinctValues the number of distinct values in the whole table
     */
    private record Column(Table table, double distinctValues)
    {
        /**
         * Returns how many rows of the table have one of the remaining values.
         */
        double rowCount(double remainingValues)
        {
            return remainingValues < distinctValues ? table.rowCount() * remainingValues / distinctValues : table.rowCount();
        }
    }

    /**
     * The combinations of some columns of a table.
     *
     * @param independent how many there would be if the columns were independent
     * @param rowCount how many rows of the table they can come from
     */
    private record Combinations(double independent, double rowCount)
    {
        Combinations with(Combinations other)
        {
            return new Combinations(independent * other.independent, Math.min(rowCount, other.rowCount));
        }

        double count()
        {
            // The columns of an outer join are null if there is no row, which is one combination
            return Math.min(independent, Math.max(1, rowCount));
        }
    }
}
