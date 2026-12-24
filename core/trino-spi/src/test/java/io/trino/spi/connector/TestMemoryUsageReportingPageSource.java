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
package io.trino.spi.connector;

import io.trino.spi.Page;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;

import static io.trino.testing.InterfaceTestUtils.assertAllMethodsOverridden;
import static org.assertj.core.api.Assertions.assertThat;

class TestMemoryUsageReportingPageSource
{
    @Test
    public void testEverythingImplemented()
    {
        assertAllMethodsOverridden(ConnectorPageSource.class, MemoryUsageReportingPageSource.class);
        assertAllMethodsOverridden(SourcePage.class, MemoryUsageReportingPageSource.MemoryUsageReportingSourcePage.class);
    }

    @Test
    public void testCoveredBytes()
            throws IOException
    {
        MemoryContext memoryContext = _ -> {};
        CoveringPageSource delegate = new CoveringPageSource(memoryContext);
        try (MemoryUsageReportingPageSource pageSource = new MemoryUsageReportingPageSource(delegate, memoryContext)) {
            SourcePage page = pageSource.getNextSourcePage();
            assertThat(pageSource.coveredBytes(memoryContext, page)).isEqualTo(CoveringPageSource.COVERED_BYTES);
            assertThat(pageSource.coveredBytes(MemoryContext.NO_LIMIT, page)).isZero();

            // The wrapper did not return the delegate's own page
            assertThat(delegate.coveredBytes(memoryContext, delegate.currentPage)).isEqualTo(CoveringPageSource.COVERED_BYTES);
            assertThat(pageSource.coveredBytes(memoryContext, delegate.currentPage)).isZero();
        }
    }

    private static class CoveringPageSource
            extends FixedPageSource
    {
        private static final long COVERED_BYTES = 1234;

        private final MemoryContext memoryContext;
        private SourcePage currentPage;

        public CoveringPageSource(MemoryContext memoryContext)
        {
            super(List.of(new Page(1)), memoryContext);
            this.memoryContext = memoryContext;
        }

        @Override
        public SourcePage getNextSourcePage()
        {
            currentPage = super.getNextSourcePage();
            return currentPage;
        }

        @Override
        public long getMemoryUsage()
        {
            return COVERED_BYTES;
        }

        @Override
        public long coveredBytes(MemoryContext memoryContext, SourcePage page)
        {
            return memoryContext == this.memoryContext && page == currentPage ? COVERED_BYTES : 0;
        }
    }
}
