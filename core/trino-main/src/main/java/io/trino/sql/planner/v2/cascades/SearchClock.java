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
package io.trino.sql.planner.v2.cascades;

import java.util.function.BooleanSupplier;

import static java.util.Objects.requireNonNull;

/**
 * Counts the steps that are taken to plan a query, and tells when they have to come to an end. The exploration and the
 * searches of a query share one clock. Once the time has run out, it stays that way.
 */
public final class SearchClock
{
    // Looking at the clock can take longer than a step
    private static final int STEPS_BETWEEN_CHECKS = 64;

    private final BooleanSupplier timeout;
    private long steps;
    private boolean timedOut;

    /**
     * @param timeout returns whether the time has run out
     */
    public SearchClock(BooleanSupplier timeout)
    {
        this.timeout = requireNonNull(timeout, "timeout is null");
    }

    void countStep()
    {
        if (!timedOut && steps % STEPS_BETWEEN_CHECKS == 0) {
            timedOut = timeout.getAsBoolean();
        }
        steps++;
    }

    long steps()
    {
        return steps;
    }

    boolean timedOut()
    {
        return timedOut;
    }
}
