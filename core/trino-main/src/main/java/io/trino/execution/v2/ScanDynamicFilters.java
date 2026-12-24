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
package io.trino.execution.v2;

import io.trino.operator.TaskContext;
import io.trino.spi.connector.DynamicFilter;
import io.trino.sql.DynamicFilters.Descriptor;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.LocalDynamicFiltersCollector;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.TableScanNode;

import java.util.List;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Sets.difference;

final class ScanDynamicFilters
{
    private ScanDynamicFilters() {}

    static Optional<String> unsupportedReason(TableScanNode scan, List<Descriptor> descriptors)
    {
        for (Descriptor descriptor : descriptors) {
            Expression input = descriptor.getInput();
            if (input instanceof Cast cast) {
                input = cast.expression();
            }
            if (!(input instanceof Reference reference) || !scan.getAssignments().containsKey(Symbol.from(reference))) {
                return Optional.of("Dynamic filter %s does not filter a column of scan %s".formatted(descriptor.getId(), scan.getId()));
            }
        }
        return Optional.empty();
    }

    /**
     * Binds descriptors that passed {@link #unsupportedReason} to the task's collector.
     * Call while planning the task, before the task accepts coordinator domains,
     * because the collector drops domains for filters that are not registered yet.
     */
    static DynamicFilter create(TaskContext task, TableScanNode scan, List<Descriptor> descriptors, PlannerContext plannerContext)
    {
        if (descriptors.isEmpty()) {
            return DynamicFilter.EMPTY;
        }
        LocalDynamicFiltersCollector collector = task.getLocalDynamicFiltersCollector();
        Set<DynamicFilterId> ids = descriptors.stream()
                .map(Descriptor::getId)
                .collect(toImmutableSet());
        // another scan in the task may consume the same filter
        collector.register(difference(ids, collector.getRegisteredDynamicFilterIds()).immutableCopy());
        return collector.createDynamicFilter(descriptors, scan.getAssignments(), plannerContext);
    }
}
