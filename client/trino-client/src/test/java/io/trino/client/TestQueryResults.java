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
package io.trino.client;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Test;

import java.util.OptionalDouble;
import java.util.OptionalLong;

import static io.trino.client.TrinoJsonCodec.jsonCodec;
import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;

public class TestQueryResults
{
    private static final TrinoJsonCodec<QueryResults> QUERY_RESULTS_CODEC = jsonCodec(QueryResults.class);

    private static final String GOLDEN_VALUE = "{\n" +
            "  \"id\" : \"20160128_214710_00012_rk68b\",\n" +
            "  \"infoUri\" : \"http://localhost:54855/query.html?20160128_214710_00012_rk68b\",\n" +
            "  \"columns\" : [ {\n" +
            "    \"name\" : \"_col0\",\n" +
            "    \"type\" : \"bigint\",\n" +
            "    \"typeSignature\" : {\n" +
            "      \"rawType\" : \"varchar\",\n" +
            "      \"typeArguments\" : [ ],\n" +
            "      \"literalArguments\" : [ ],\n" +
            "      \"arguments\" : [ ]\n" +
            "    }\n" +
            "  } ],\n" +
            "  \"data\" : [ [ %s ] ],\n" +
            "  \"stats\" : {\n" +
            "    \"state\" : \"FINISHED\",\n" +
            "    \"queued\" : false,\n" +
            "    \"scheduled\" : false,\n" +
            "    \"nodes\" : 0,\n" +
            "    \"totalSplits\" : 0,\n" +
            "    \"queuedSplits\" : 0,\n" +
            "    \"runningSplits\" : 0,\n" +
            "    \"completedSplits\" : 0,\n" +
            "    \"cpuTimeMillis\" : 0,\n" +
            "    \"wallTimeMillis\" : 0,\n" +
            "    \"queuedTimeMillis\" : 0,\n" +
            "    \"elapsedTimeMillis\" : 0,\n" +
            "    \"processedRows\" : 0,\n" +
            "    \"processedBytes\" : 0,\n" +
            "    \"peakMemoryBytes\" : 0\n" +
            "  }\n" +
            "}";

    @Test
    public void testCompatibility()
            throws JsonProcessingException
    {
        QueryResults results = QUERY_RESULTS_CODEC.fromJson(format(GOLDEN_VALUE, "\"123\""));
        assertThat(results.getId()).isEqualTo("20160128_214710_00012_rk68b");
        assertThat(results.getStats().getProgressEstimate()).isNull();
    }

    @Test
    public void testProgressEstimate()
            throws JsonProcessingException
    {
        TrinoJsonCodec<StatementStats> codec = jsonCodec(StatementStats.class);
        StatementStats.Builder stats = StatementStats.builder()
                .setState("RUNNING")
                .setProgressPercentage(OptionalDouble.empty())
                .setRunningPercentage(OptionalDouble.empty());
        // clients that compare or store the response do not see a new property unless the server estimates the progress
        assertThat(codec.toJson(stats.build())).doesNotContain("progressEstimate");

        ProgressEstimate running = new ProgressEstimate("RUNNING", 41.5, 0.95, OptionalLong.of(80_000), OptionalLong.of(100_000), OptionalLong.of(135_000), ImmutableList.of("SPILLING"));
        assertThat(codec.fromJson(codec.toJson(stats.setProgressEstimate(running).build())).getProgressEstimate()).isEqualTo(running);

        ProgressEstimate estimating = new ProgressEstimate("ESTIMATING", 0, 0.95, OptionalLong.empty(), OptionalLong.empty(), OptionalLong.empty(), null);
        assertThat(codec.fromJson(codec.toJson(stats.setProgressEstimate(estimating).build())).getProgressEstimate()).isEqualTo(estimating);
    }

    @Test
    public void testReadLongColumn()
            throws JsonProcessingException
    {
        String longString = "a".repeat(StreamReadConstraints.DEFAULT_MAX_STRING_LEN + 1);
        QueryResults results = QUERY_RESULTS_CODEC.fromJson(format(GOLDEN_VALUE, '"' + longString + '"'));
        assertThat(results.getId()).isEqualTo("20160128_214710_00012_rk68b");
    }
}
