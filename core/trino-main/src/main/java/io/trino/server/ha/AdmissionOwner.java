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
package io.trino.server.ha;

import java.util.Optional;

/**
 * The coordinator that applies the resource groups to the queries of all coordinators.
 */
interface AdmissionOwner
{
    AdmissionDecisions report(AdmissionReport report);

    /**
     * Waits about a second for a decision that is newer than the given version, and returns all decisions.
     * Returns empty when the owner does not know the coordinator, which then has to send a report.
     */
    Optional<AdmissionDecisions> awaitDecisions(String coordinatorId, long version)
            throws InterruptedException;
}
