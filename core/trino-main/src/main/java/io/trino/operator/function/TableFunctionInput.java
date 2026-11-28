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
package io.trino.operator.function;

import io.trino.operator.WorkProcessor;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;

import static io.trino.spi.StandardErrorCode.FUNCTION_IMPLEMENTATION_ERROR;

public interface TableFunctionInput
{
    WorkProcessor<Page> toOutputPages();

    static void checkChannelCount(Page result, int properChannelsCount, int passThroughSourcesCount)
    {
        if (result.getChannelCount() != properChannelsCount + passThroughSourcesCount) {
            throw new TrinoException(
                    FUNCTION_IMPLEMENTATION_ERROR,
                    "Table function returned a page containing %s channels. Expected channel number: %s (%s proper columns, %s pass-through index columns)".formatted(
                            result.getChannelCount(),
                            properChannelsCount + passThroughSourcesCount,
                            properChannelsCount,
                            passThroughSourcesCount));
        }
    }
}
