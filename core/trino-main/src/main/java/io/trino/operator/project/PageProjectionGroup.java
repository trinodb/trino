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
package io.trino.operator.project;

import io.trino.spi.block.Block;
import io.trino.spi.connector.SourcePage;

import java.util.List;
import java.util.Optional;

/// Evaluates several projections of a [PageProcessor] together, so work that they share is done once.
public interface PageProjectionGroup
{
    /// The indexes of the projections, in ascending order.
    List<Integer> getProjectionIndexes();

    InputChannels getInputChannels();

    /// Returns a block for each projection, or empty if the projections must be evaluated one at a time. A group does not raise
    /// the errors of its projections, because another projection may have to fail first.
    Optional<List<Block>> project(SourcePage page, SelectedPositions selectedPositions);
}
