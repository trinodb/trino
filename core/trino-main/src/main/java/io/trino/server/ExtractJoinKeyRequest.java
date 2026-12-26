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
package io.trino.server;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;

import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * See {@link io.trino.execution.JoinKeySalting#extractKey}
 */
public record ExtractJoinKeyRequest(Slice key, List<Integer> keyOrder, long maxBytes)
{
    public ExtractJoinKeyRequest
    {
        requireNonNull(key, "key is null");
        keyOrder = ImmutableList.copyOf(keyOrder);
        checkArgument(maxBytes >= 0, "maxBytes is negative");
    }
}
