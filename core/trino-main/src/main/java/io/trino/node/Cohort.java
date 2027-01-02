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
package io.trino.node;

import io.trino.spi.NodeVersion;

import java.util.Optional;

import static java.util.Objects.requireNonNull;

/**
 * Nodes that can run a query together. Nodes of different versions cannot, because they may not understand
 * each other. The label separates nodes of the same version, for example while a new configuration, new plugins,
 * or a new Java version is rolled out.
 */
public record Cohort(NodeVersion version, Optional<String> label)
{
    public Cohort
    {
        requireNonNull(version, "version is null");
        requireNonNull(label, "label is null");
    }

    public String id()
    {
        return version.version() + label.map(value -> ":" + value).orElse("");
    }
}
