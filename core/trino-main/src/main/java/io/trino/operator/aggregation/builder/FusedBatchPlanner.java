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
package io.trino.operator.aggregation.builder;

import com.google.common.collect.ImmutableList;
import io.trino.operator.aggregation.builder.FusedAggregationCompiler.Member;

import java.util.ArrayList;
import java.util.List;

/**
 * Splits the members of a fused update into batches, each updated by the batch's generated loops.
 * <p>
 * A loop only pays off if the JIT inlines every member's input function, so that escape
 * analysis removes the member's per-row view. C2 stops inlining once the method it compiles has
 * parsed to 18,000 nodes ({@code NodeCountInliningCutoff}, fixed in product builds), and a member
 * past that point keeps its view allocated on every row, which made the whole loop 1.4 to 1.7
 * times slower when measured. Parsed, a member costs about 1,000 to 1,200 nodes per state and the
 * loop itself about 500, so a batch is kept to an estimate well under the cutoff, which also
 * leaves room for the method handle adapters around each view and input function. A batch also
 * has at most eight members. The cap is not a measured width: it is left from when the loop read
 * each member's bit from a byte, and the mask of fused members is now an {@code int}. It binds
 * only on a batch whose members each have one state, for which the node estimate alone would
 * allow nine.
 */
final class FusedBatchPlanner
{
    static final int MAX_BATCH_MEMBERS = 8;

    private static final int PARSE_NODE_BUDGET = 12_000;
    private static final int LOOP_NODES = 500;
    private static final int STATE_NODES = 1_200;

    private FusedBatchPlanner() {}

    /**
     * Returns the batches, each a list of indexes into {@code members}, with the members in their
     * given order.
     */
    static List<List<Integer>> planBatches(List<Member> members)
    {
        ImmutableList.Builder<List<Integer>> batches = ImmutableList.builder();
        List<Integer> batch = new ArrayList<>();
        int batchNodes = LOOP_NODES;
        for (int index = 0; index < members.size(); index++) {
            int nodes = members.get(index).states().size() * STATE_NODES;
            if (!batch.isEmpty() && (batch.size() == MAX_BATCH_MEMBERS || batchNodes + nodes > PARSE_NODE_BUDGET)) {
                batches.add(ImmutableList.copyOf(batch));
                batch.clear();
                batchNodes = LOOP_NODES;
            }
            batch.add(index);
            batchNodes += nodes;
        }
        if (!batch.isEmpty()) {
            batches.add(ImmutableList.copyOf(batch));
        }
        return batches.build();
    }
}
