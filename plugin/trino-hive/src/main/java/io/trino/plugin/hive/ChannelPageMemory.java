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
package io.trino.plugin.hive;

import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;

/// Page coverage per channel, so that a wrapper whose view drops or replaces
/// channels can report the coverage of the channels it passes through.
public interface ChannelPageMemory
        extends ConnectorPageSource.WithPageMemory
{
    /// Returns the part of [#coveredBytes(MemoryContext,SourcePage)] that the
    /// block of the channel references. Distinct channels never report the same
    /// storage, so a sum over distinct channels counts each allocation once.
    long coveredBytes(MemoryContext memoryContext, SourcePage page, int channel);

    /// A page whose channels can pass through channels of one source page.
    interface ChannelView
            extends SourcePage
    {
        SourcePage sourcePage();

        /// Returns the source channel whose block, or a selection of it, this
        /// channel returns, or -1 when the channel builds a block of its own.
        /// At most one channel passes through each source channel.
        int sourceChannel(int channel);
    }
}
