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
package io.trino.sql.gen.tile;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import io.trino.annotation.NotThreadSafe;
import io.trino.metadata.ResolvedFunction;
import io.trino.operator.project.InputChannels;
import io.trino.operator.project.PageFieldsToInputParametersRewriter;
import io.trino.operator.project.PageProjectionGroup;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.block.Block;
import io.trino.spi.connector.SourcePage;
import io.trino.sql.gen.tile.TileProgram.Load;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.FieldReference;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.Row;
import io.trino.sql.planner.Symbol;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.operator.project.PageFieldsToInputParametersRewriter.rewritePageFieldsToInputParameters;
import static io.trino.sql.gen.tile.TilePageProjection.evaluate;
import static io.trino.sql.gen.tile.TileProgram.MAX_SMALL_PAGES;
import static io.trino.sql.gen.tile.TileProgramCompiler.compileTileProgram;
import static io.trino.sql.ir.IrUtils.preOrder;
import static java.util.Objects.requireNonNull;

/// Projections that contain the same operations, which are evaluated by one [TileProgram].
///
/// When a row may have failed, the projections are evaluated one at a time, which raises the right error. Values under a null
/// can cause that on every page, so an instance gives up after [#MAX_FAILURES] batches.
///
/// The projections are also evaluated one at a time for the batches that [TileProgram#prefersGeneratedCode] selects, and for small
/// batches, see [TileProgram#isSmallPage], after the group has evaluated [TileProgram#MAX_SMALL_PAGES] of them. Each projection then
/// counts its own small pages, so a driver evaluates at most twice as many in tiles. These batches are not failures.
@NotThreadSafe
public final class TileProjectionGroup
        implements PageProjectionGroup
{
    private static final int MAX_FAILURES = 3;
    /// A group evaluates all of its projections before the page processor checks the size of the page. The largest values have
    /// 16 bytes, so the blocks of a full batch take about 4 MB, a quarter of the maximum page size.
    @VisibleForTesting
    public static final int MAX_PROJECTIONS = 32;

    private final List<Integer> projections;
    private final TileProgram program;
    private final InputChannels inputChannels;
    private final boolean alwaysTryTiles;
    private final TileHistory history = new TileHistory();

    private int failures;
    /// The small batches that were evaluated in tiles.
    private int smallPages;

    private TileProjectionGroup(List<Integer> projections, TileProgram program, InputChannels inputChannels, boolean alwaysTryTiles)
    {
        this.projections = ImmutableList.copyOf(projections);
        this.program = requireNonNull(program, "program is null");
        this.inputChannels = requireNonNull(inputChannels, "inputChannels is null");
        this.alwaysTryTiles = alwaysTryTiles;
    }

    /// Returns a group that also tries tiles for the batches that the generated code is likely to evaluate faster.
    @VisibleForTesting
    public TileProjectionGroup withAlwaysTryTiles()
    {
        return new TileProjectionGroup(projections, program, inputChannels, true);
    }

    /// Groups the projections that share an operation. A projection is in at most one group.
    ///
    /// @param coercionResolver returns the function that evaluates a cast
    public static List<Supplier<PageProjectionGroup>> compileTileProjectionGroups(
            List<? extends Expression> projections,
            Map<Symbol, Integer> layout,
            FunctionKernelCompiler functionKernelCompiler,
            Function<Cast, ResolvedFunction> coercionResolver)
    {
        List<Candidate> candidates = new ArrayList<>();
        for (int index = 0; index < projections.size(); index++) {
            Expression projection = projections.get(index);
            Optional<TileProgram> program = compileTileProgram(projection, layout, functionKernelCompiler, coercionResolver);
            // The page processor can evaluate a projection of one column over the dictionary of the column, so it stays separate
            if (program.isEmpty() || program.orElseThrow().loads().stream().map(Load::channel).distinct().count() < 2) {
                continue;
            }
            Set<Expression> operations = preOrder(projection)
                    .filter(TileProjectionGroup::isOperation)
                    .collect(toImmutableSet());
            // TODO: group conditional projections separately, so that one CASE does not stop the others from sharing work on filtered or
            //  small pages
            Candidate candidate = candidates.stream()
                    .filter(existing -> existing.projections().size() < MAX_PROJECTIONS)
                    .filter(existing -> !Collections.disjoint(existing.operations(), operations))
                    .findFirst()
                    .orElseGet(() -> {
                        Candidate newCandidate = new Candidate(new ArrayList<>(), new ArrayList<>(), new HashSet<>());
                        candidates.add(newCandidate);
                        return newCandidate;
                    });
            candidate.projections().add(index);
            candidate.expressions().add(projection);
            candidate.operations().addAll(operations);
        }

        ImmutableList.Builder<Supplier<PageProjectionGroup>> groups = ImmutableList.builder();
        for (Candidate candidate : candidates) {
            if (candidate.projections().size() < 2) {
                continue;
            }
            PageFieldsToInputParametersRewriter.Result result = rewritePageFieldsToInputParameters(new Row(candidate.expressions()), layout);
            compileTileProgram(candidate.expressions(), result.compactLayout(), functionKernelCompiler, coercionResolver)
                    .ifPresent(program -> groups.add(() -> new TileProjectionGroup(candidate.projections(), program, result.inputChannels(), false)));
        }
        return groups.build();
    }

    private static boolean isOperation(Expression expression)
    {
        return switch (expression) {
            case Reference _, FieldReference _, Constant _ -> false;
            case Cast cast -> cast.kind() == Cast.Kind.CONVERT;
            default -> true;
        };
    }

    @Override
    public List<Integer> getProjectionIndexes()
    {
        return projections;
    }

    @Override
    public InputChannels getInputChannels()
    {
        return inputChannels;
    }

    @Override
    public Optional<List<Block>> project(SourcePage page, SelectedPositions selectedPositions)
    {
        if (failures == MAX_FAILURES) {
            return Optional.empty();
        }
        if (!alwaysTryTiles) {
            if (program.prefersGeneratedCode(selectedPositions)) {
                return Optional.empty();
            }
            if (program.isSmallPage(selectedPositions)) {
                if (smallPages >= MAX_SMALL_PAGES) {
                    return Optional.empty();
                }
                smallPages++;
            }
        }
        Optional<List<Block>> result = evaluate(program, page, selectedPositions, history);
        if (result.isEmpty()) {
            // TODO: record failures, and the switch to separate projections, in PageProcessorMetrics before enabling tiles by default
            failures++;
        }
        return result;
    }

    private record Candidate(List<Integer> projections, List<Expression> expressions, Set<Expression> operations) {}
}
