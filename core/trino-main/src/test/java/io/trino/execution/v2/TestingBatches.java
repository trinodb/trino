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

import com.google.common.collect.ImmutableList;
import io.trino.spi.Page;

import java.util.List;
import java.util.function.Predicate;
import java.util.function.Supplier;

final class TestingBatches
{
    private TestingBatches() {}

    static Batch batchOf(int positionCount, Batch.Column... columns)
    {
        Batch base = Batch.source(positionCount, 0, _ -> false, _ -> {
            throw new IndexOutOfBoundsException("No source columns");
        });
        return columns.length == 0 ? base : base.project(0, null, columns).acquire(true);
    }

    static Batch fromPage(Page page)
    {
        return Batch.source(page.getPositionCount(), page.getChannelCount(), _ -> false, page::getBlock);
    }

    static Page copy(Batch batch)
    {
        return batch.copy(null);
    }

    static boolean withAcquired(Batch batch, Predicate<Batch> body)
    {
        Batch acquired = batch.acquire(true);
        try {
            return body.test(acquired);
        }
        finally {
            acquired.release();
        }
    }

    static Source pages(Page... pages)
    {
        return pages(ImmutableList.copyOf(pages));
    }

    static Source pages(Iterable<Page> pages)
    {
        return output -> {
            for (Page page : pages) {
                if (!output.emitPage(page)) {
                    return;
                }
            }
        };
    }

    static Source pageSource(Supplier<Page> nextPage)
    {
        return output -> {
            while (true) {
                Page page = nextPage.get();
                if (page == null || !output.emitPage(page)) {
                    return;
                }
            }
        };
    }

    static Source pageSource(ExecutionContext context, Supplier<Page> nextPage)
    {
        return output -> {
            while (true) {
                Page page = nextPage.get();
                if (page == null || !output.emitPage(page)) {
                    return;
                }
                context.checkpoint();
            }
        };
    }

    static Sink collectPages(List<Page> target)
    {
        return input -> {
            Page stable = input.stablePage();
            return target.add(stable != null ? stable : copy(input));
        };
    }
}
