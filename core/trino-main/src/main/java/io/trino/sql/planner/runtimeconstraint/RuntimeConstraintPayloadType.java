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
package io.trino.sql.planner.runtimeconstraint;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/// Registers a kind of [RuntimeConstraintPayload] under a name that identifies it in transport.
///
/// Trino registers [RuntimeMembershipPayload] as `membership`. Coordinator and workers must register the same kinds.
public record RuntimeConstraintPayloadType(String name, Class<? extends RuntimeConstraintPayload> payloadClass)
{
    public RuntimeConstraintPayloadType
    {
        requireNonNull(name, "name is null");
        checkArgument(!name.isEmpty(), "name is empty");
        requireNonNull(payloadClass, "payloadClass is null");
    }
}
