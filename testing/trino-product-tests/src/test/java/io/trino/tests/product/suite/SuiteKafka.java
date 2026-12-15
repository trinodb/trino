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
package io.trino.tests.product.suite;

import io.trino.tests.product.TestGroup;
import io.trino.tests.product.kafka.KafkaConfluentSchemaRegistryEnvironment;
import io.trino.tests.product.kafka.KafkaSaslPlaintextEnvironment;
import io.trino.tests.product.kafka.KafkaSchemaRegistryEnvironment;
import io.trino.tests.product.kafka.KafkaSslEnvironment;
import io.trino.tests.product.suite.SuiteRunner.TestRunResult;

import java.util.ArrayList;
import java.util.List;

/**
 * JUnit 5 test suite for Kafka connector smoke tests.
 * <p>
 * This suite runs four minimal smoke runs:
 * <ol>
 *   <li>Kafka and Schema Registry against stock Trino</li>
 *   <li>Confluent-licensed Protobuf Schema Registry support</li>
 *   <li>Kafka over SSL</li>
 *   <li>Kafka over SASL/PLAIN</li>
 * </ol>
 */
public final class SuiteKafka
{
    private SuiteKafka() {}

    public static void main(String[] args)
            throws Exception
    {
        SuiteRunner.initialize(SuiteKafka.class);

        List<TestRunResult> results = new ArrayList<>();

        // Run 1: Kafka and Schema Registry smoke tests against stock Trino
        results.add(SuiteRunner.forEnvironment(KafkaSchemaRegistryEnvironment.class)
                .includeTag(TestGroup.Kafka.class)
                .excludeTag(TestGroup.KafkaConfluentLicense.class)
                .run());

        // Run 2: Confluent-licensed Protobuf Schema Registry and stock Kafka smoke tests with Confluent jars installed
        results.add(SuiteRunner.forEnvironment(KafkaConfluentSchemaRegistryEnvironment.class)
                .includeTag(TestGroup.Kafka.class)
                .run());

        // Run 3: Kafka over SSL smoke test
        results.add(SuiteRunner.forEnvironment(KafkaSslEnvironment.class)
                .includeTag(TestGroup.Kafka.class)
                .excludeTag(TestGroup.KafkaSchemaRegistry.class)
                .run());

        // Run 4: Kafka over SASL/PLAIN smoke test
        results.add(SuiteRunner.forEnvironment(KafkaSaslPlaintextEnvironment.class)
                .includeTag(TestGroup.Kafka.class)
                .excludeTag(TestGroup.KafkaSchemaRegistry.class)
                .run());

        SuiteRunner.printSummary(results);
        System.exit(SuiteRunner.hasFailures(results) ? 1 : 0);
    }
}
