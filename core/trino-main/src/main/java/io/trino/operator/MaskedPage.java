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
package io.trino.operator;

import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.project.PageProcessorMetrics;
import io.trino.operator.project.PageProjection;
import io.trino.operator.project.PageProjectionsProcessor;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.Type;
import jakarta.annotation.Nullable;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkState;
import static io.trino.operator.PageValidations.validateOutputBlockType;
import static io.trino.operator.PageValidations.validateOutputPageTypes;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static java.util.Objects.requireNonNull;

/**
 * A page whose channels are produced on first access, restricted to a mask of selected positions.
 * Passed from {@link Operator#getMaskedOutput} to {@link Operator#addMaskedInput} so the consumer
 * can decide, from a subset of channels, whether the remaining channels need to be produced at all.
 * A channel accessed via {@link #getBlock} is projected over the whole mask and cached; a later
 * {@link #materialize} reuses those cached blocks and produces the rest, sharing the producer's
 * batch-sizing and oversized-batch splitting through {@link PageProjectionsProcessor}.
 * <p>
 * A masked page is invalidated once {@link Operator#addMaskedInput} returns; the consumer must
 * produce or copy everything it needs before returning, and may materialize it at most once.
 */
public final class MaskedPage
{
    private final ConnectorSession session;
    private final SourcePage sourcePage;
    private final PageProjectionsProcessor projectionsProcessor;
    private final LocalMemoryContext memoryContext;
    private final PageProcessorMetrics metrics;
    private final Block[] computedBlocks;
    // source bytes loaded before a narrowing and released by it
    private long narrowedSourceSizeInBytes;
    private long producedSizeInBytes;
    @Nullable
    private List<Type> validatedTypes;
    private Supplier<String> validationContextSupplier = () -> "";
    private boolean materialized;
    private boolean invalidated;

    /**
     * Applies {@code selectedPositions} to {@code sourcePage} and wraps it. The source page must
     * not be used directly afterwards.
     */
    public static MaskedPage applyMask(
            ConnectorSession session,
            SourcePage sourcePage,
            SelectedPositions selectedPositions,
            PageProjectionsProcessor projectionsProcessor,
            LocalMemoryContext memoryContext,
            PageProcessorMetrics metrics)
    {
        long sourceSizeInBytes = sourcePage.getSizeInBytes();
        if (selectedPositions.isList()) {
            // offer the selection first so the reader can skip decoding unselected values
            if (!sourcePage.trySelectPositions(selectedPositions.getPositions(), selectedPositions.getOffset(), selectedPositions.size())) {
                // copy: source pages wrap the array into blocks that outlive the filter evaluator's
                // reusable positions buffer
                int[] positions = Arrays.copyOfRange(
                        selectedPositions.getPositions(),
                        selectedPositions.getOffset(),
                        selectedPositions.getOffset() + selectedPositions.size());
                sourcePage.selectPositions(positions, 0, positions.length);
            }
        }
        else if (selectedPositions.getOffset() != 0 || selectedPositions.size() != sourcePage.getPositionCount()) {
            sourcePage.selectRegion(selectedPositions.getOffset(), selectedPositions.size());
        }
        MaskedPage maskedPage = new MaskedPage(session, sourcePage, projectionsProcessor, memoryContext, metrics);
        maskedPage.narrowedSourceSizeInBytes = sourceSizeInBytes - sourcePage.getSizeInBytes();
        return maskedPage;
    }

    private MaskedPage(
            ConnectorSession session,
            SourcePage sourcePage,
            PageProjectionsProcessor projectionsProcessor,
            LocalMemoryContext memoryContext,
            PageProcessorMetrics metrics)
    {
        this.session = requireNonNull(session, "session is null");
        this.sourcePage = requireNonNull(sourcePage, "sourcePage is null");
        this.projectionsProcessor = requireNonNull(projectionsProcessor, "projectionsProcessor is null");
        this.memoryContext = requireNonNull(memoryContext, "memoryContext is null");
        this.metrics = requireNonNull(metrics, "metrics is null");
        this.computedBlocks = new Block[projectionsProcessor.getProjectionCount()];
    }

    public int getPositionCount()
    {
        return sourcePage.getPositionCount();
    }

    /**
     * Validates each block produced by {@link #getBlock} and each page produced by
     * {@link #materialize} against {@code types}, so deferred channels stay undecoded.
     */
    void setOutputValidator(List<Type> types, Supplier<String> validationContextSupplier)
    {
        this.validatedTypes = requireNonNull(types, "types is null");
        this.validationContextSupplier = requireNonNull(validationContextSupplier, "validationContextSupplier is null");
    }

    /**
     * Produces the given channel, restricted to the mask. Computed once and cached; a subsequent
     * {@link #selectPositions} narrows the cached block.
     */
    public Block getBlock(int channel)
    {
        checkReadable();
        Block block = computedBlocks[channel];
        if (block == null) {
            PageProjection projection = projectionsProcessor.getProjections().get(channel);
            SourcePage inputPage = projection.getInputChannels().getInputChannels(sourcePage);
            long projectionStartNanos = System.nanoTime();
            block = projection.project(session, inputPage, positionsRange(0, sourcePage.getPositionCount()));
            metrics.recordProjectionTime(System.nanoTime() - projectionStartNanos);
            if (validatedTypes != null) {
                validateOutputBlockType(channel, block, validatedTypes.get(channel), validationContextSupplier);
            }
            producedSizeInBytes += block.getSizeInBytes();
            computedBlocks[channel] = block;
            updateMemoryUsage();
        }
        return block;
    }

    /**
     * Narrows the mask to the given strictly increasing positions, which refer to the current mask.
     * The array is retained, so the caller must not modify it afterwards.
     */
    public void selectPositions(int[] positions, int offset, int size)
    {
        checkReadable();
        if (size == sourcePage.getPositionCount()) {
            return;
        }
        long sourceSizeInBytes = sourcePage.getSizeInBytes();
        if (size > 0 && positions[offset + size - 1] - positions[offset] == size - 1) {
            // contiguous positions narrow to a region
            int regionOffset = positions[offset];
            sourcePage.selectRegion(regionOffset, size);
            for (int channel = 0; channel < computedBlocks.length; channel++) {
                Block block = computedBlocks[channel];
                if (block != null) {
                    computedBlocks[channel] = block.getRegion(regionOffset, size);
                }
            }
        }
        else {
            sourcePage.selectPositions(positions, offset, size);
            for (int channel = 0; channel < computedBlocks.length; channel++) {
                Block block = computedBlocks[channel];
                if (block instanceof ValueBlock) {
                    computedBlocks[channel] = block.copyPositions(positions, offset, size);
                }
                else if (block != null) {
                    computedBlocks[channel] = block.getPositions(positions, offset, size);
                }
            }
        }
        narrowedSourceSizeInBytes += sourceSizeInBytes - sourcePage.getSizeInBytes();
        updateMemoryUsage();
    }

    private void updateMemoryUsage()
    {
        long retainedSizeInBytes = 0;
        for (Block block : computedBlocks) {
            if (block != null) {
                retainedSizeInBytes += block.getRetainedSizeInBytes();
            }
        }
        memoryContext.setBytes(retainedSizeInBytes);
    }

    /**
     * Produces all channels restricted to the mask, reusing blocks already produced by
     * {@link #getBlock} and computing the rest in batches bounded by output size. Must be drained
     * while this page is valid.
     */
    public WorkProcessor<Page> materialize()
    {
        checkReadable();
        materialized = true;
        boolean[] producedBeforeMaterialize = new boolean[computedBlocks.length];
        for (int channel = 0; channel < computedBlocks.length; channel++) {
            producedBeforeMaterialize[channel] = computedBlocks[channel] != null;
        }
        return projectionsProcessor.project(session, memoryContext, metrics, sourcePage, positionsRange(0, sourcePage.getPositionCount()), Optional.of(computedBlocks))
                .map(page -> {
                    if (validatedTypes != null) {
                        validateOutputPageTypes(page, validatedTypes, validationContextSupplier);
                    }
                    for (int channel = 0; channel < producedBeforeMaterialize.length; channel++) {
                        if (!producedBeforeMaterialize[channel]) {
                            producedSizeInBytes += page.getBlock(channel).getSizeInBytes();
                        }
                    }
                    return page;
                });
    }

    /**
     * Returns the size of each block when it was produced, so later narrowing does not reduce it.
     */
    public long getSizeInBytes()
    {
        return producedSizeInBytes;
    }

    /**
     * Returns the bytes loaded from the source page, including those released by narrowing.
     */
    public long getSourceSizeInBytes()
    {
        return sourcePage.getSizeInBytes() + narrowedSourceSizeInBytes;
    }

    /**
     * Releases the produced blocks and rejects further reads.
     */
    void invalidate()
    {
        invalidated = true;
        Arrays.fill(computedBlocks, null);
        memoryContext.setBytes(0);
    }

    private void checkReadable()
    {
        checkState(!invalidated, "masked page is invalidated");
        checkState(!materialized, "masked page is already materialized");
    }
}
