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

import com.google.common.collect.ImmutableList;
import io.trino.plugin.base.metrics.TDigestHistogram;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

final class TestDirectExchangeClientStatus
{
    @Test
    void testMergeWithList()
    {
        DirectExchangeClientStatus merged = status(100, 1).mergeWith(ImmutableList.of(status(200, 2), status(600, 3)));

        assertThat(merged.getBufferedBytes()).isEqualTo(300);
        assertThat(merged.getSuccessfulRequestsCount()).isEqualTo(6);
        assertThat(merged.getRequestDuration().getTotal()).isEqualTo(6);
    }

    private static DirectExchangeClientStatus status(long bufferedBytes, long successfulRequestsCount)
    {
        return new DirectExchangeClientStatus(
                bufferedBytes,
                bufferedBytes,
                0,
                successfulRequestsCount,
                0,
                0,
                0,
                true,
                TDigestHistogram.fromValue(1, successfulRequestsCount));
    }
}
