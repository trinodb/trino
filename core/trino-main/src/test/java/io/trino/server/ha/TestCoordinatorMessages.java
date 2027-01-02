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

import io.trino.server.ServerInfo;
import org.junit.jupiter.api.Test;

import static io.airlift.json.JsonCodec.jsonCodec;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * During a rolling upgrade, coordinators of different versions exchange messages. Messages of an earlier release must
 * stay readable, and a message can have fields that the receiver does not know. Do not change the stored messages.
 * When a message gets a new field, the field must be optional.
 */
class TestCoordinatorMessages
{
    @Test
    void testServerInfo()
    {
        ServerInfo info = jsonCodec(ServerInfo.class).fromJson(
                """
                {
                    "nodeId": "coordinator",
                    "state": "ACTIVE",
                    "nodeVersion": {"version": "480"},
                    "environment": "production",
                    "coordinator": true,
                    "starting": false,
                    "uptime": "1.00m",
                    "future": 1
                }
                """);
        assertThat(info.nodeVersion().version()).isEqualTo("480");
    }

    @Test
    void testForwardedRequest()
    {
        ForwardedRequest request = jsonCodec(ForwardedRequest.class).fromJson(
                """
                {
                    "externalBaseUri": "https://trino.example.com",
                    "identity": {"user": "alice", "principal": {"name": "alice", "description": "CN=alice"}, "groups": ["sales"], "enabledRoles": [], "extraCredentials": {}, "future": 1},
                    "future": 1
                }
                """);
        assertThat(request.identity().orElseThrow().user()).isEqualTo("alice");
    }

    @Test
    void testAdmission()
    {
        AdmissionReport report = jsonCodec(AdmissionReport.class).fromJson(
                """
                {
                    "coordinatorId": "abcde",
                    "cohort": "480",
                    "cohortMemoryBytes": 1000,
                    "sequence": 3,
                    "queries": [{
                        "queryId": "20270101_000000_00000_abcde",
                        "state": "QUEUED",
                        "cpuMillis": 0,
                        "memoryBytes": 0,
                        "physicalInputBytes": 0,
                        "request": {
                            "createTimeMillis": 1,
                            "priority": 1,
                            "authenticated": true,
                            "user": "alice",
                            "userGroups": [],
                            "originalUser": "alice",
                            "clientTags": [],
                            "queryText": "SELECT 1",
                            "future": 1
                        },
                        "future": 1
                    }],
                    "future": 1
                }
                """);
        assertThat(report.queries()).singleElement()
                .satisfies(query -> assertThat(query.request().orElseThrow().toSelectionCriteria().getUser()).isEqualTo("alice"));

        AdmissionDecisions decisions = jsonCodec(AdmissionDecisions.class).fromJson(
                """
                {"version": 1, "queries": [{"queryId": "20270101_000000_00000_abcde", "decision": "RUN", "future": 1}], "future": 1}
                """);
        assertThat(decisions.queries()).hasSize(1);
    }

    @Test
    void testCoordinatorStatus()
    {
        CoordinatorStatus status = jsonCodec(CoordinatorStatus.class).fromJson(
                """
                {"activeQueries": 2, "cohortOverrides": {"480": {"weight": 10, "draining": false, "updateTimeMillis": 5, "future": 1}}, "future": 1}
                """);
        assertThat(status.cohortOverrides().get("480").weight()).contains(10);
    }
}
