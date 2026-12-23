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
package io.trino.testing.services.junit;

import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.parallel.ResourceLocksProvider;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.parallel.ResourceAccessMode.READ_WRITE;

public final class SequentialMethodsLockProvider
        implements ResourceLocksProvider
{
    @Override
    public Set<Lock> provideForClass(Class<?> testClass)
    {
        return ImmutableSet.of(new Lock(testClass.getName(), READ_WRITE));
    }

    @Override
    public Set<Lock> provideForNestedClass(List<Class<?>> enclosingInstanceTypes, Class<?> testClass)
    {
        Class<?> outermostClass = enclosingInstanceTypes.isEmpty() ? testClass : enclosingInstanceTypes.getFirst();
        return ImmutableSet.of(new Lock(outermostClass.getName(), READ_WRITE));
    }
}
