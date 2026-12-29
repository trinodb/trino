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
import io.trino.operator.window.FrameInfo;
import io.trino.operator.window.MappedWindowFunction;
import io.trino.spi.function.WindowFunctionSupplier;
import io.trino.spi.type.Type;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.Objects.requireNonNull;

public class WindowFunctionDefinition
{
    private final WindowFunctionSupplier functionSupplier;
    private final Type type;
    private final Optional<FrameInfo> frameInfo;
    private final List<Integer> argumentChannels;
    private final boolean ignoreNulls;
    private final List<Supplier<Supplier<Object>>> lambdaProviderFactories;

    public static WindowFunctionDefinition window(WindowFunctionSupplier functionSupplier, Type type, FrameInfo frameInfo, boolean ignoreNulls, List<Supplier<Supplier<Object>>> lambdaProviderFactories, List<Integer> inputs)
    {
        return new WindowFunctionDefinition(functionSupplier, type, Optional.of(frameInfo), ignoreNulls, lambdaProviderFactories, inputs);
    }

    public static WindowFunctionDefinition window(WindowFunctionSupplier functionSupplier, Type type, FrameInfo frameInfo, boolean ignoreNulls, List<Supplier<Supplier<Object>>> lambdaProviderFactories, Integer... inputs)
    {
        return window(functionSupplier, type, frameInfo, ignoreNulls, lambdaProviderFactories, Arrays.asList(inputs));
    }

    /**
     * Create a WindowFunctionDefinition without the FrameInfo.
     * This method is used for window functions in pattern recognition context.
     * The corresponding FrameInfo is common to all window functions, and it is
     * a property of PatternRecognitionPartition.
     */
    public static WindowFunctionDefinition window(WindowFunctionSupplier functionSupplier, Type type, boolean ignoreNulls, List<Supplier<Supplier<Object>>> lambdaProviderFactories, List<Integer> inputs)
    {
        return new WindowFunctionDefinition(functionSupplier, type, Optional.empty(), ignoreNulls, lambdaProviderFactories, inputs);
    }

    private WindowFunctionDefinition(
            WindowFunctionSupplier functionSupplier,
            Type type,
            Optional<FrameInfo> frameInfo,
            boolean ignoreNulls,
            List<Supplier<Supplier<Object>>> lambdaProviderFactories,
            List<Integer> argumentChannels)
    {
        requireNonNull(functionSupplier, "functionSupplier is null");
        requireNonNull(type, "type is null");
        requireNonNull(frameInfo, "frameInfo is null");
        requireNonNull(lambdaProviderFactories, "lambdaProviderFactories is null");
        requireNonNull(argumentChannels, "argumentChannels is null");

        this.functionSupplier = functionSupplier;
        this.type = type;
        this.frameInfo = frameInfo;
        this.ignoreNulls = ignoreNulls;
        this.lambdaProviderFactories = ImmutableList.copyOf(lambdaProviderFactories);
        this.argumentChannels = ImmutableList.copyOf(argumentChannels);
    }

    public Optional<FrameInfo> getFrameInfo()
    {
        return frameInfo;
    }

    public Type getType()
    {
        return type;
    }

    /**
     * Creates the window function for one operator, with its own lambda providers.
     */
    public MappedWindowFunction createWindowFunction()
    {
        List<Supplier<Object>> lambdaProviders = lambdaProviderFactories.stream()
                .map(Supplier::get)
                .collect(toImmutableList());
        return new MappedWindowFunction(functionSupplier.createWindowFunction(ignoreNulls, lambdaProviders), argumentChannels);
    }
}
