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
package io.trino.sql.planner.verifier;

import java.time.Duration;
import java.util.Optional;

import static java.util.Objects.requireNonNull;

/**
 * @param tableRows the number of rows that each table could have
 * @param counterexample the tables and results that show the problem
 */
public record Verdict(Kind kind, int tableRows, Duration time, Optional<String> counterexample)
{
    public enum Kind
    {
        EQUIVALENT,
        /// Returns other rows
        WRONG_ROWS,
        /// Fails although the original plan does not
        NEW_FAILURE,
        /// The solver gave up, or there is nothing to compare
        UNKNOWN,
    }

    public Verdict
    {
        requireNonNull(kind, "kind is null");
        requireNonNull(time, "time is null");
        requireNonNull(counterexample, "counterexample is null");
    }

    @Override
    public String toString()
    {
        return "%s for up to %s rows per table, after %s ms%s".formatted(kind, tableRows, time.toMillis(), counterexample.map("%n%s"::formatted).orElse(""));
    }
}
