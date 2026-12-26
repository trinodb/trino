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

import com.google.common.collect.ImmutableMap;
import io.trino.operator.exchange.PageChannelSelector;
import io.trino.spi.Page;
import io.trino.spi.type.Type;
import io.trino.sql.planner.Symbol;

import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;

final class ChannelLayout
{
    private final ImmutableMap<Symbol, Integer> channels;

    ChannelLayout(List<Symbol> symbols)
    {
        ImmutableMap.Builder<Symbol, Integer> builder = ImmutableMap.builderWithExpectedSize(symbols.size());
        for (int i = 0; i < symbols.size(); i++) {
            builder.put(symbols.get(i), i);
        }
        channels = builder.buildOrThrow();
    }

    Map<Symbol, Integer> channels()
    {
        return channels;
    }

    int channel(Symbol symbol)
    {
        Integer channel = channels.get(symbol);
        checkArgument(channel != null, "No channel for %s in %s", symbol, channels);
        return channel;
    }

    List<Integer> channels(List<Symbol> symbols)
    {
        return symbols.stream().map(this::channel).collect(toImmutableList());
    }

    List<Symbol> symbols()
    {
        return channels.keySet().asList();
    }

    List<Type> types()
    {
        return symbols().stream().map(Symbol::type).collect(toImmutableList());
    }

    Function<Page, Page> select(List<Symbol> outputs)
    {
        if (outputs.equals(symbols())) {
            return Function.identity();
        }
        return new PageChannelSelector(outputs.stream().mapToInt(this::channel).toArray());
    }
}
