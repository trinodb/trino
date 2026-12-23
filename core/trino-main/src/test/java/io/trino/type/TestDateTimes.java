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
package io.trino.type;

import io.trino.spi.type.TimeZoneKey;
import org.joda.time.DateTimeZone;
import org.junit.jupiter.api.Test;

import java.time.ZoneId;
import java.time.zone.ZoneOffsetTransition;
import java.time.zone.ZoneRules;

import static io.trino.spi.type.TimeZoneKey.getTimeZoneKeys;
import static io.trino.type.DateTimes.localMillisToUtc;
import static io.trino.util.DateTimeZoneIndex.getDateTimeZone;
import static org.assertj.core.api.Assertions.assertThat;

public class TestDateTimes
{
    private static final long MILLIS_PER_YEAR = 366L * 24 * 60 * 60 * 1000;

    @Test
    public void testLocalMillisToUtcAtEveryOverlap()
    {
        int overlaps = 0;
        for (TimeZoneKey key : getTimeZoneKeys()) {
            DateTimeZone zone = getDateTimeZone(key);
            long end = transitionsEnd(key);
            long transition = zone.nextTransition(Long.MIN_VALUE);
            while (transition < end) {
                int offsetBefore = zone.getOffset(transition - 1);
                int offsetAfter = zone.getOffset(transition);
                if (offsetBefore > offsetAfter) {
                    overlaps++;
                    long firstAmbiguous = transition + offsetAfter;
                    long lastAmbiguous = transition + offsetBefore - 1;
                    assertThat(localMillisToUtc(zone, firstAmbiguous))
                            .describedAs("%s at %s", key, transition)
                            .isEqualTo(firstAmbiguous - offsetBefore);
                    assertThat(localMillisToUtc(zone, lastAmbiguous))
                            .describedAs("%s at %s", key, transition)
                            .isEqualTo(lastAmbiguous - offsetBefore);
                }
                long next = zone.nextTransition(transition);
                if (next == transition) {
                    break;
                }
                transition = next;
            }
        }
        assertThat(overlaps).isGreaterThan(10_000);
    }

    /// Returns the instant after which the zone's transitions only repeat its yearly rules, plus a year to cover them once.
    private static long transitionsEnd(TimeZoneKey key)
    {
        ZoneRules rules = ZoneId.of(key.getId()).getRules();
        long lastExplicit = rules.getTransitions().stream()
                .mapToLong(ZoneOffsetTransition::toEpochSecond)
                .max()
                .orElse(0) * 1000;
        return lastExplicit + 2 * MILLIS_PER_YEAR;
    }
}
