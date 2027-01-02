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
package io.trino.split;

import io.airlift.units.Duration;
import io.trino.split.SplitSource.SplitBatch;
import org.junit.jupiter.api.Test;

import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.trino.split.MockSplitSource.Action.FAIL;
import static io.trino.split.MockSplitSource.Action.FINISH;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestPeekingSplitSource
{
    private static final Duration LONG_WAIT = new Duration(1, MINUTES);

    @Test
    public void testReturnsPeekedSplits()
    {
        MockSplitSource source = new MockSplitSource()
                .setBatchSize(2)
                .increaseAvailableSplits(3)
                .atSplitCompletion(FINISH);
        PeekingSplitSource splitSource = new PeekingSplitSource(source);

        assertThat(splitSource.peekAll(3, LONG_WAIT)).hasValueSatisfying(splits -> assertThat(splits).hasSize(3));
        int batches = source.getNextBatchInvocationCount();

        assertThat(splitSource.isFinished()).isFalse();
        assertNextBatch(splitSource, 2, 2, false);
        assertNextBatch(splitSource, 2, 1, true);
        assertThat(splitSource.isFinished()).isTrue();
        assertThat(source.getNextBatchInvocationCount()).isEqualTo(batches);
    }

    @Test
    public void testTooManySplits()
    {
        MockSplitSource source = new MockSplitSource()
                .setBatchSize(100)
                .increaseAvailableSplits(10)
                .atSplitCompletion(FINISH);
        PeekingSplitSource splitSource = new PeekingSplitSource(source);

        assertThat(splitSource.peekAll(3, LONG_WAIT)).isEmpty();
        assertNextBatch(splitSource, 100, 4, false);
        assertNextBatch(splitSource, 100, 6, true);
        assertThat(splitSource.isFinished()).isTrue();
    }

    @Test
    public void testSlowSource()
    {
        MockSplitSource source = new MockSplitSource()
                .setBatchSize(1)
                .increaseAvailableSplits(1);
        PeekingSplitSource splitSource = new PeekingSplitSource(source);

        assertThat(splitSource.peekAll(3, new Duration(1, MILLISECONDS))).isEmpty();

        // the peeked split is returned while the next batch is still pending
        assertNextBatch(splitSource, 1, 1, false);
        source.increaseAvailableSplits(1).atSplitCompletion(FINISH);
        assertNextBatch(splitSource, 1, 1, false);
        assertNextBatch(splitSource, 1, 0, true);
        assertThat(splitSource.isFinished()).isTrue();
    }

    @Test
    public void testFailingSource()
    {
        PeekingSplitSource splitSource = new PeekingSplitSource(new MockSplitSource()
                .setBatchSize(1)
                .increaseAvailableSplits(1)
                .atSplitCompletion(FAIL));

        // the stage that reads the splits gets the failure, so a retry of the query covers it
        assertThat(splitSource.peekAll(3, LONG_WAIT)).isEmpty();
        assertNextBatch(splitSource, 1, 1, false);
        assertThatThrownBy(() -> getFutureValue(splitSource.getNextBatch(1)))
                .hasMessage("Mock failure");
    }

    private static void assertNextBatch(PeekingSplitSource splitSource, int maxSize, int expectedSize, boolean expectedLast)
    {
        SplitBatch batch = getFutureValue(splitSource.getNextBatch(maxSize));
        assertThat(batch.getSplits()).hasSize(expectedSize);
        assertThat(batch.isLastBatch()).isEqualTo(expectedLast);
    }
}
