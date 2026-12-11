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
package io.trino.plugin.jdbc;

import io.trino.spi.connector.ConnectorSplitManager;

/// A [ConnectorSplitManager] that renders the remote query from the constraint of the table handle when it creates splits.
/// The dynamic filter in that constraint is the part that the column [PredicatePushdownController]s push down.
public interface ConstraintRenderingSplitManager
        extends ConnectorSplitManager {}
