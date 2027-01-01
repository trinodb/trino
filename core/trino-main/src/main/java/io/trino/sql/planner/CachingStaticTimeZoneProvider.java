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
package io.trino.sql.planner;

import io.trino.Session;
import io.trino.metadata.Metadata;
import io.trino.sql.planner.StaticTimeZones.Zone;
import io.trino.sql.planner.iterative.GroupReference;
import io.trino.sql.planner.iterative.Memo;
import io.trino.sql.planner.plan.PlanNode;

import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Optional;

import static com.google.common.base.Verify.verify;
import static java.util.Objects.requireNonNull;

/// Derives the zones of the outputs of plan nodes on demand. Caches them for the groups of `memo`,
/// which evicts them when a group changes, and for other nodes for the lifetime of the provider.
public final class CachingStaticTimeZoneProvider
        implements StaticTimeZoneProvider
{
    private final Session session;
    private final Metadata metadata;
    private final Optional<Memo> memo;

    private final Map<PlanNode, Map<Symbol, Zone>> cache = new IdentityHashMap<>(0);

    public CachingStaticTimeZoneProvider(Session session, Metadata metadata, Optional<Memo> memo)
    {
        this.session = requireNonNull(session, "session is null");
        this.metadata = requireNonNull(metadata, "metadata is null");
        this.memo = requireNonNull(memo, "memo is null");
    }

    @Override
    public Zone getZone(PlanNode node, Symbol symbol)
    {
        if (node instanceof GroupReference group) {
            return getGroupZone(group, symbol);
        }
        Zone zone = cache.computeIfAbsent(node, _ -> new HashMap<>()).get(symbol);
        if (zone == null) {
            // not computeIfAbsent, as deriving the zone fills the cache for the sources
            zone = StaticTimeZones.outputZone(session, metadata, node, symbol, this);
            cache.get(node).put(symbol, zone);
        }
        return zone;
    }

    private Zone getGroupZone(GroupReference groupReference, Symbol symbol)
    {
        int group = groupReference.getGroupId();
        Memo memo = this.memo.orElseThrow(() -> new IllegalStateException("CachingStaticTimeZoneProvider without memo cannot handle GroupReferences"));

        Optional<Zone> zone = memo.getZone(group, symbol);
        if (zone.isPresent()) {
            return zone.get();
        }

        Zone groupZone = getZone(memo.getNode(group), symbol);
        verify(memo.getZone(group, symbol).isEmpty(), "Group zone already set");
        memo.storeZone(group, symbol, groupZone);
        return groupZone;
    }
}
