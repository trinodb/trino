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
package io.trino.tests.v2;

import io.trino.testing.MaterializedRow;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static io.trino.testing.MaterializedResult.DEFAULT_PRECISION;

/**
 * Matches result rows exactly, except that top-level finite floating point fields may differ by
 * the rounding of the order in which an aggregation added its inputs. Rounding both sides to a few
 * digits, as {@link MaterializedRow} does, rejects equal sums that straddle a rounding boundary.
 * An infinity or NaN matches only an equal value, because a bound scaled by an infinity would
 * accept any number.
 */
final class ResultRows
{
    private static final double DOUBLE_TOLERANCE = 1e-10;
    private static final double FLOAT_TOLERANCE = 1e-5;

    private ResultRows() {}

    /**
     * Rows that the multiset {@code rows} holds beyond what {@code available} provides, in order.
     */
    public static List<MaterializedRow> unmatched(Collection<MaterializedRow> rows, Collection<MaterializedRow> available)
    {
        Map<MaterializedRow, List<MaterializedRow>> candidates = new HashMap<>();
        for (MaterializedRow row : available) {
            candidates.computeIfAbsent(exactPart(row), _ -> new ArrayList<>()).add(row);
        }
        List<MaterializedRow> unmatched = new ArrayList<>();
        for (MaterializedRow row : rows) {
            Iterator<MaterializedRow> iterator = candidates.getOrDefault(exactPart(row), new ArrayList<>()).iterator();
            boolean found = false;
            while (!found && iterator.hasNext()) {
                if (close(row, iterator.next())) {
                    iterator.remove();
                    found = true;
                }
            }
            if (!found) {
                unmatched.add(row);
            }
        }
        return unmatched;
    }

    public static boolean sameInOrder(List<MaterializedRow> expected, List<MaterializedRow> actual)
    {
        if (expected.size() != actual.size()) {
            return false;
        }
        for (int i = 0; i < expected.size(); i++) {
            if (!close(expected.get(i), actual.get(i))) {
                return false;
            }
        }
        return true;
    }

    private static MaterializedRow exactPart(MaterializedRow row)
    {
        return new MaterializedRow(DEFAULT_PRECISION, row.getFields().stream()
                .map(field -> field instanceof Double || field instanceof Float ? "<floating>" : field)
                .toList());
    }

    private static boolean close(MaterializedRow left, MaterializedRow right)
    {
        if (left.getFieldCount() != right.getFieldCount()) {
            return false;
        }
        for (int field = 0; field < left.getFieldCount(); field++) {
            if (!close(left.getField(field), right.getField(field))) {
                return false;
            }
        }
        return true;
    }

    private static boolean close(Object left, Object right)
    {
        if (left instanceof Double leftDouble && right instanceof Double rightDouble) {
            return leftDouble.equals(rightDouble) || (Double.isFinite(leftDouble) && Double.isFinite(rightDouble) && Math.abs(leftDouble - rightDouble) <= DOUBLE_TOLERANCE * Math.max(1, Math.max(Math.abs(leftDouble), Math.abs(rightDouble))));
        }
        if (left instanceof Float leftFloat && right instanceof Float rightFloat) {
            return leftFloat.equals(rightFloat) || (Float.isFinite(leftFloat) && Float.isFinite(rightFloat) && Math.abs(leftFloat - rightFloat) <= FLOAT_TOLERANCE * Math.max(1, Math.max(Math.abs(leftFloat), Math.abs(rightFloat))));
        }
        return Objects.deepEquals(left, right);
    }
}
