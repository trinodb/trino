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
package io.trino.plugin.datasketches;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.Session;
import io.trino.plugin.datasketches.state.SketchState;
import io.trino.plugin.datasketches.state.SketchStateFactory;
import io.trino.plugin.datasketches.theta.Estimate;
import io.trino.plugin.datasketches.theta.SketchFunctionsPlugin;
import io.trino.plugin.datasketches.theta.Union;
import io.trino.plugin.datasketches.theta.UnionWithParams;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.MaterializedResult;
import io.trino.testing.QueryRunner;
import org.apache.datasketches.theta.ThetaSetOperation;
import org.apache.datasketches.theta.ThetaSketch;
import org.apache.datasketches.theta.ThetaUnion;
import org.apache.datasketches.theta.UpdatableThetaSketch;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;

import java.lang.foreign.MemorySegment;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.io.BaseEncoding.base16;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.SqlPath.buildPath;
import static io.trino.testing.MaterializedResult.resultBuilder;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.util.stream.Collectors.joining;
import static org.apache.datasketches.common.Util.DEFAULT_UPDATE_SEED;
import static org.apache.datasketches.common.Util.computeSeedHash;
import static org.apache.datasketches.thetacommon.ThetaUtil.DEFAULT_NOMINAL_ENTRIES;
import static org.assertj.core.api.Assertions.assertThat;

public class TestDataSketches
        extends AbstractTestQueryFramework
{
    private static final long TEST_SEED = 95869L;
    private static final int TEST_ENTRIES = 2048;
    private static final int DEFAULT_ENTRIES = DEFAULT_NOMINAL_ENTRIES;
    private static final int GROUPS = 20;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        Session session = testSessionBuilder()
                .setPath(buildPath("datasketches.theta", Optional.empty()))
                .build();

        DistributedQueryRunner queryRunner = DistributedQueryRunner.builder(session).build();
        queryRunner.installPlugin(new SketchFunctionsPlugin());
        queryRunner.createCatalog("datasketches", "datasketches");
        return queryRunner;
    }

    @Test
    public void testSimpleMerge()
    {
        SketchStateFactory factory = new SketchStateFactory();
        SketchState state1 = factory.createSingleState();
        SketchState state2 = factory.createSingleState();

        // 1000 unique keys
        UpdatableThetaSketch sketch1 = UpdatableThetaSketch.builder()
                .setSeed(TEST_SEED)
                .setNominalEntries(TEST_ENTRIES)
                .build();
        for (int key = 0; key < 1000; key++) {
            sketch1.update(key);
        }

        // 1000 unique keys
        // the first 500 unique keys overlap with sketch1
        UpdatableThetaSketch sketch2 = UpdatableThetaSketch.builder()
                .setSeed(TEST_SEED)
                .setNominalEntries(TEST_ENTRIES)
                .build();
        for (int key = 500; key < 1500; key++) {
            sketch2.update(key);
        }

        UnionWithParams.input(state1, Slices.wrappedBuffer(sketch1.compact().toByteArray()), TEST_ENTRIES, TEST_SEED);
        UnionWithParams.input(state2, Slices.wrappedBuffer(sketch2.compact().toByteArray()), TEST_ENTRIES, TEST_SEED);
        Union.combine(state1, state2);
        double estimate = Estimate.estimate(state1.getSketch(), TEST_SEED);

        ThetaUnion union = ThetaSetOperation.builder().setSeed(TEST_SEED).setNominalEntries(TEST_ENTRIES).buildUnion();
        union.union(sketch1);
        union.union(sketch2);
        ThetaSketch unionResult = union.getResult();

        assertThat(estimate).isEqualTo(unionResult.getEstimate());
    }

    @Test
    public void testMergeAndEstimate()
    {
        int[] idACategory = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10};
        int[] idBCategory = {6, 7, 8, 9, 10, 11, 12, 13, 14, 15};

        String sketchA = toHexSketch(idACategory);
        String sketchB = toHexSketch(idBCategory);

        MaterializedResult actualEstimateResult = computeActual(
                """
                SELECT category, theta_sketch_cardinality(sketch)
                FROM (VALUES
                        ('a', X'%s'),
                        ('b', X'%s')) t(category, sketch)
                ORDER BY category
                """.formatted(sketchA, sketchB));
        assertThat(actualEstimateResult.getRowCount()).isEqualTo(2);
        MaterializedResult expectedEstimateResult = resultBuilder(VARCHAR, DOUBLE)
                .row("a", 10d)
                .row("b", 10d)
                .build();
        assertThat(actualEstimateResult.getMaterializedRows())
                .isEqualTo(expectedEstimateResult.getMaterializedRows());

        double mergeEstimateResult = (double) computeScalar(
                """
                SELECT theta_sketch_cardinality(theta_sketch_union(sketch))
                FROM (VALUES
                        (X'%s'),
                        (X'%s')) t(sketch)
                """.formatted(sketchA, sketchB));
        assertThat(mergeEstimateResult).isEqualTo(15d);
    }

    @Test
    public void testMergeDoesNotDoubleCount()
    {
        SketchStateFactory factory = new SketchStateFactory();
        SketchState left = factory.createSingleState();
        left.setNominalEntries(DEFAULT_ENTRIES);
        left.setSeed(DEFAULT_UPDATE_SEED);
        left.addSketch(toSketchSlice(new int[] {1, 2, 3}, DEFAULT_UPDATE_SEED, DEFAULT_ENTRIES));

        SketchState right = factory.createSingleState();
        right.setNominalEntries(DEFAULT_ENTRIES);
        right.setSeed(DEFAULT_UPDATE_SEED);
        right.addSketch(toSketchSlice(new int[] {3, 4, 5}, DEFAULT_UPDATE_SEED, DEFAULT_ENTRIES));

        left.merge(right);

        double estimate = ThetaSketch.wrap(toMemory(left.getSketch()), DEFAULT_UPDATE_SEED).getEstimate();
        assertThat(estimate).isEqualTo(5d);
    }

    @Test
    public void testMergeWithEmptyStateDoesNotFail()
    {
        SketchStateFactory factory = new SketchStateFactory();
        SketchState empty = factory.createSingleState();
        empty.setNominalEntries(DEFAULT_ENTRIES);
        empty.setSeed(DEFAULT_UPDATE_SEED);

        SketchState populated = factory.createSingleState();
        populated.setNominalEntries(DEFAULT_ENTRIES);
        populated.setSeed(DEFAULT_UPDATE_SEED);
        populated.addSketch(toSketchSlice(new int[] {1, 2, 3, 4}, DEFAULT_UPDATE_SEED, DEFAULT_ENTRIES));

        empty.merge(populated);

        double estimate = ThetaSketch.wrap(toMemory(empty.getSketch()), DEFAULT_UPDATE_SEED).getEstimate();
        assertThat(estimate).isEqualTo(4d);
    }

    @Test
    public void testUnionIgnoresNullInputs()
    {
        String sketch = toHexSketch(new int[] {1, 2, 3});

        double estimate = (double) computeScalar(
                """
                SELECT theta_sketch_cardinality(theta_sketch_union(sketch))
                FROM (VALUES
                        (CAST(NULL AS VARBINARY)),
                        (X'%s'),
                        (CAST(NULL AS VARBINARY))) t(sketch)
                """.formatted(sketch));

        assertThat(estimate).isEqualTo(3d);
    }

    @Test
    public void testCardinalityExactWithLargeNominalEntries()
    {
        int nominalEntries = 2 * DEFAULT_NOMINAL_ENTRIES;
        String hexSketch = toHexSketch(0, nominalEntries, nominalEntries);

        double estimate = (double) computeScalar(
                """
                SELECT theta_sketch_cardinality(theta_sketch_union(sketch, %d, CAST(%d AS BIGINT)))
                FROM (VALUES (X'%s')) t(sketch)
                """.formatted(nominalEntries, DEFAULT_UPDATE_SEED, hexSketch));

        assertThat(estimate).isEqualTo(nominalEntries);
    }

    @Test
    public void testUnionExactWithLargeNominalEntries()
    {
        // Two disjoint sketches, each with DEFAULT_NOMINAL_ENTRIES elements; unioning with K=2*DEFAULT_NOMINAL_ENTRIES
        // gives enough capacity to retain all values without sampling
        int unionNominalEntries = 2 * DEFAULT_NOMINAL_ENTRIES;
        String sketchA = toHexSketch(0, DEFAULT_NOMINAL_ENTRIES, DEFAULT_NOMINAL_ENTRIES);
        String sketchB = toHexSketch(DEFAULT_NOMINAL_ENTRIES, unionNominalEntries, DEFAULT_NOMINAL_ENTRIES);

        double estimate = (double) computeScalar(
                """
                SELECT theta_sketch_cardinality(theta_sketch_union(sketch, %d, CAST(%d AS BIGINT)))
                FROM (VALUES (X'%s'), (X'%s')) t(sketch)
                """.formatted(unionNominalEntries, DEFAULT_UPDATE_SEED, sketchA, sketchB));

        assertThat(estimate).isEqualTo(unionNominalEntries);
    }

    @Test
    public void testUnionWithNominalEntriesOutOfRange()
    {
        for (int nominalEntries : new int[] {Integer.MIN_VALUE, -1, 0, 1, 8, (1 << 26) + 1, Integer.MAX_VALUE}) {
            assertUnionArgumentsRejected(nominalEntries, DEFAULT_UPDATE_SEED, "Nominal Entries must be >= 16 and <= 67108864: " + nominalEntries);
        }
    }

    @Test
    public void testUnionWithNominalEntriesAtLimits()
    {
        String sketch = toHexSketch(new int[] {1, 2, 3});

        for (int nominalEntries : new int[] {9, 16, 1 << 26}) {
            assertThat(computeScalar("SELECT theta_sketch_cardinality(theta_sketch_union(X'%s', %s, BIGINT '%s'))".formatted(sketch, nominalEntries, DEFAULT_UPDATE_SEED)))
                    .isEqualTo(3d);
        }
    }

    @Test
    public void testUnionWithInvalidSeed()
    {
        assertUnionArgumentsRejected(DEFAULT_ENTRIES, -54949, "The given seed: -54949 produced a seedHash of zero. You must choose a different seed.");
    }

    @Test
    public void testUnionWithZeroSeed()
    {
        String first = base16().encode(toSketchSlice(new int[] {1, 2, 3}, 0, DEFAULT_ENTRIES).getBytes());
        String second = base16().encode(toSketchSlice(new int[] {3, 4}, 0, DEFAULT_ENTRIES).getBytes());

        assertThat(computeScalar("SELECT theta_sketch_cardinality(theta_sketch_union(sketch, %s, BIGINT '0'), 0) FROM (VALUES X'%s', X'%s') t(sketch)".formatted(DEFAULT_ENTRIES, first, second)))
                .isEqualTo(4d);
        assertThat(query(
                """
                SELECT category, theta_sketch_cardinality(theta_sketch_union(sketch, %1$s, BIGINT '0'), 0)
                FROM (VALUES ('a', X'%2$s'), ('a', X'%3$s'), ('b', X'%3$s')) t(category, sketch)
                GROUP BY category
                """.formatted(DEFAULT_ENTRIES, first, second)))
                .matches("VALUES ('a', 4e0), ('b', 2e0)");
    }

    @Test
    public void testGroupedUnionKeepsGroupsSeparate()
    {
        List<String> rows = IntStream.range(0, GROUPS)
                .mapToObj(group -> unionRow(group, 10 * group, 10 * group + 5, DEFAULT_ENTRIES, DEFAULT_UPDATE_SEED))
                .collect(toImmutableList());

        assertGroupedUnion(rows, IntStream.range(0, GROUPS)
                .mapToObj(group -> "(%s, 5e0)".formatted(group))
                .collect(joining(", ")));
    }

    @Test
    public void testGroupedUnionWithDifferentSeeds()
    {
        List<String> rows = IntStream.range(0, GROUPS)
                .mapToObj(group -> unionRow(group, 1, group + 2, DEFAULT_ENTRIES, group + 1))
                .collect(toImmutableList());

        assertGroupedUnion(rows, IntStream.range(0, GROUPS)
                .mapToObj(group -> "(%s, %se0)".formatted(group, group + 1))
                .collect(joining(", ")));
    }

    @Test
    public void testGroupedUnionWithDifferentNominalEntries()
    {
        List<String> rows = IntStream.range(0, GROUPS)
                .mapToObj(group -> unionRow(group, 0, 1000, group % 2 == 0 ? DEFAULT_ENTRIES : 16, DEFAULT_UPDATE_SEED))
                .collect(toImmutableList());

        double estimateWithFewEntries = (double) computeScalar(
                "SELECT theta_sketch_cardinality(theta_sketch_union(sketch, nominal_entries, seed)) FROM (VALUES %s) t(id, sketch, nominal_entries, seed)".formatted(rows.getLast()));
        assertThat(estimateWithFewEntries).isNotEqualTo(1000d);

        assertGroupedUnion(rows, IntStream.range(0, GROUPS)
                .mapToObj(group -> "(%s, DOUBLE '%s')".formatted(group, group % 2 == 0 ? 1000d : estimateWithFewEntries))
                .collect(joining(", ")));
    }

    private void assertGroupedUnion(List<String> rows, String expected)
    {
        @Language("SQL") String sql =
                """
                SELECT id, theta_sketch_cardinality(theta_sketch_union(sketch, nominal_entries, seed), seed)
                FROM (VALUES %1$s UNION ALL VALUES %1$s) t(id, sketch, nominal_entries, seed)
                GROUP BY id, seed
                """.formatted(String.join(", ", rows));
        assertThat((String) computeScalar("EXPLAIN " + sql)).contains("Aggregate[type = PARTIAL", "Aggregate[type = FINAL");
        assertThat(query(sql)).matches("VALUES " + expected);
    }

    private static String unionRow(int id, int from, int to, int nominalEntries, long seed)
    {
        Slice sketch = toSketchSlice(IntStream.range(from, to).toArray(), seed, DEFAULT_ENTRIES);
        return "(%s, X'%s', %s, BIGINT '%s')".formatted(id, base16().encode(sketch.getBytes()), nominalEntries, seed);
    }

    @Test
    public void testUnionWithInvalidArgumentsInOneOfRows()
    {
        String sketch = toHexSketch(new int[] {1, 2, 3});
        String validRow = "(X'%s', %s, BIGINT '%s')".formatted(sketch, DEFAULT_ENTRIES, DEFAULT_UPDATE_SEED);
        String invalidEntriesRow = "(X'%s', 1, BIGINT '%s')".formatted(sketch, DEFAULT_UPDATE_SEED);
        String invalidSeedRow = "(X'%s', %s, BIGINT '-54949')".formatted(sketch, DEFAULT_ENTRIES);

        assertUnionOfRowsRejected(validRow, invalidEntriesRow, "Nominal Entries must be >= 16 and <= 67108864: 1");
        assertUnionOfRowsRejected(invalidEntriesRow, validRow, "Nominal Entries must be >= 16 and <= 67108864: 1");
        assertUnionOfRowsRejected(validRow, invalidSeedRow, "The given seed: -54949 produced a seedHash of zero. You must choose a different seed.");
        assertUnionOfRowsRejected(invalidSeedRow, validRow, "The given seed: -54949 produced a seedHash of zero. You must choose a different seed.");
    }

    private void assertUnionOfRowsRejected(String firstRow, String secondRow, String expectedMessage)
    {
        assertThat(query("SELECT theta_sketch_union(sketch, nominal_entries, seed) FROM (VALUES %s, %s) t(sketch, nominal_entries, seed)".formatted(firstRow, secondRow)))
                .failure()
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage(expectedMessage);
    }

    private void assertUnionArgumentsRejected(int nominalEntries, long seed, String expectedMessage)
    {
        String sketch = toHexSketch(new int[] {1, 2, 3});

        assertThat(query("SELECT theta_sketch_union(X'%s', %s, BIGINT '%s')".formatted(sketch, nominalEntries, seed)))
                .failure()
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage(expectedMessage);

        assertThat(query(
                """
                SELECT category, theta_sketch_union(sketch, nominal_entries, seed)
                FROM (VALUES
                        ('a', X'%1$s', %2$s, BIGINT '%3$s'),
                        ('b', X'%1$s', %2$s, BIGINT '%3$s')) t(category, sketch, nominal_entries, seed)
                GROUP BY category
                """.formatted(sketch, nominalEntries, seed)))
                .failure()
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage(expectedMessage);
    }

    @Test
    public void testInvalidSketch()
    {
        byte[] sketch = toSketchSlice(new int[] {1, 2, 3}, DEFAULT_UPDATE_SEED, DEFAULT_ENTRIES).getBytes();
        byte[] singleItemSketch = toSketchSlice(new int[] {1}, DEFAULT_UPDATE_SEED, DEFAULT_ENTRIES).getBytes();
        byte[] otherSeedSketch = toSketchSlice(new int[] {1, 2, 3}, TEST_SEED, DEFAULT_ENTRIES).getBytes();
        // The first byte declares a zero-length preamble, so decoding runs past the end
        byte[] zeroLengthPreamble = base16().decode("00030300000ACC93");

        assertInvalidSketch(new byte[] {1, 2, 3}, "Cannot read theta sketch: Possible Corruption: Size of MemorySegment not large enough: Size: 3 < Required: 8");
        assertInvalidSketch(Arrays.copyOf(sketch, sketch.length - 1), "Cannot read theta sketch: Possible corruption: curCount 3 needs 40 bytes, MemorySegment has 39");
        assertInvalidSketch(zeroLengthPreamble, "Cannot read theta sketch: unexpected end of data");
        assertInvalidSketch(Arrays.copyOf(singleItemSketch, singleItemSketch.length - 1), "Cannot read theta sketch: unexpected end of data");
        assertInvalidSketch(otherSeedSketch, "Cannot read theta sketch: Incompatible Seed Hashes. a7a8, 93cc");
    }

    @Test
    public void testSketchWithNonPositiveTheta()
    {
        UpdatableThetaSketch updatableSketch = UpdatableThetaSketch.builder().setNominalEntries(16).build();
        IntStream.range(0, 200).forEach(updatableSketch::update);
        byte[] sketch = updatableSketch.toByteArray();

        // Bytes 16 to 23 are theta
        byte[] zeroTheta = sketch.clone();
        Arrays.fill(zeroTheta, 16, 24, (byte) 0);
        assertInvalidSketch(zeroTheta, "Cannot read theta sketch: Possible corruption: theta is not positive: 0");

        // Byte 23 is the top byte of theta
        byte[] negativeTheta = sketch.clone();
        negativeTheta[23] = (byte) 0xCD;
        assertInvalidSketch(negativeTheta, "Cannot read theta sketch: Possible corruption: theta is not positive: -3643553651172225439");
    }

    @Test
    public void testUnionOfSketchWithNegativeHash()
    {
        byte[] sketch = toSketchSlice(new int[] {1}, DEFAULT_UPDATE_SEED, DEFAULT_ENTRIES).getBytes();
        // The sign bit of the single hash
        sketch[sketch.length - 1] = (byte) 0x80;

        // Only the union is checked, because the cardinality of a single-item sketch never reads the hash
        assertUnionOfInvalidSketch(base16().encode(sketch), "Cannot read theta sketch: Data Corruption: hash was negative: Hash: -9177906415883388651");
    }

    @Test
    public void testEmptyVarbinary()
    {
        assertThat(computeScalar("SELECT theta_sketch_cardinality(X'')")).isEqualTo(0d);
        assertUnionOfInvalidSketch("", "Cannot read theta sketch: Possible Corruption: Given MemorySegment is empty.");
    }

    private void assertInvalidSketch(byte[] sketch, String expectedMessage)
    {
        String hexSketch = base16().encode(sketch);
        assertInvalidArgument("SELECT theta_sketch_cardinality(X'%s')".formatted(hexSketch), expectedMessage);
        assertInvalidArgument("SELECT theta_sketch_cardinality(X'%s', %s)".formatted(hexSketch, DEFAULT_UPDATE_SEED), expectedMessage);
        assertUnionOfInvalidSketch(hexSketch, expectedMessage);
    }

    private void assertUnionOfInvalidSketch(String hexSketch, String expectedMessage)
    {
        String validRow = "(1, X'%s')".formatted(toHexSketch(new int[] {1, 2}));
        String invalidRow = "(1, X'%s')".formatted(hexSketch);
        for (String rows : ImmutableList.of(validRow + ", " + invalidRow, invalidRow + ", " + validRow)) {
            for (String union : ImmutableList.of("theta_sketch_union(sketch)", "theta_sketch_union(sketch, %s, %s)".formatted(DEFAULT_ENTRIES, DEFAULT_UPDATE_SEED))) {
                assertInvalidArgument("SELECT %s FROM (VALUES %s) t(id, sketch)".formatted(union, rows), expectedMessage);
                assertInvalidArgument("SELECT id, %s FROM (VALUES %s) t(id, sketch) GROUP BY id".formatted(union, rows), expectedMessage);
            }
        }
    }

    private void assertInvalidArgument(@Language("SQL") String sql, String expectedMessage)
    {
        assertThat(query(sql))
                .failure()
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage(expectedMessage);
    }

    @Test
    public void testCardinalityWithInvalidSeed()
    {
        assertInvalidArgument(
                "SELECT theta_sketch_cardinality(X'%s', -54949)".formatted(toHexSketch(new int[] {1, 2, 3})),
                "The given seed: -54949 produced a seedHash of zero. You must choose a different seed.");
        assertThat(computeScalar("SELECT theta_sketch_cardinality(X'', -54949)")).isEqualTo(0d);
    }

    @Test
    public void testUnionWithDifferentSeedsInGroup()
    {
        assertUnionWithDifferentSeedsRejected(
                unionRow(1, 0, 3, DEFAULT_ENTRIES, 1),
                unionRow(1, 0, 3, DEFAULT_ENTRIES, 2),
                "Cannot union theta sketches with different seeds: (1 and 2|2 and 1)");
    }

    @Test
    public void testUnionWithDifferentSeedsOfSameHashInGroup()
    {
        assertThat(computeSeedHash(1)).isEqualTo(computeSeedHash(13482));

        assertUnionWithDifferentSeedsRejected(
                unionRow(1, 0, 3, DEFAULT_ENTRIES, 1),
                unionRow(1, 0, 3, DEFAULT_ENTRIES, 13482),
                "Cannot union theta sketches with different seeds: (1 and 13482|13482 and 1)");
    }

    @Test
    public void testUnionWithEmptySketchOfDifferentSeed()
    {
        assertUnionWithDifferentSeedsRejected(
                unionRow(1, 0, 3, DEFAULT_ENTRIES, 1),
                unionRow(1, 0, 0, DEFAULT_ENTRIES, 2),
                "Cannot union theta sketches with different seeds: (1 and 2|2 and 1)");
    }

    private void assertUnionWithDifferentSeedsRejected(String firstRow, String secondRow, @Language("RegExp") String expectedMessage)
    {
        assertUnionRejected("VALUES %s, %s".formatted(firstRow, secondRow), expectedMessage);
        assertUnionRejected("VALUES %s, %s".formatted(secondRow, firstRow), expectedMessage);

        String rowsInSeparatePartialAggregations = "VALUES %s UNION ALL VALUES %s".formatted(firstRow, secondRow);
        assertThat((String) computeScalar("EXPLAIN SELECT theta_sketch_union(sketch, nominal_entries, seed) FROM (%s) t(id, sketch, nominal_entries, seed)".formatted(rowsInSeparatePartialAggregations)))
                .contains("Aggregate[type = PARTIAL", "Aggregate[type = FINAL");
        assertThat((String) computeScalar("EXPLAIN SELECT id, theta_sketch_union(sketch, nominal_entries, seed) FROM (%s) t(id, sketch, nominal_entries, seed) GROUP BY id".formatted(rowsInSeparatePartialAggregations)))
                .contains("Aggregate[type = PARTIAL", "Aggregate[type = FINAL");
        assertUnionRejected(rowsInSeparatePartialAggregations, expectedMessage);
    }

    private void assertUnionRejected(@Language("SQL") String rows, @Language("RegExp") String expectedMessage)
    {
        for (String groupBy : ImmutableList.of("", "GROUP BY id")) {
            assertThat(query("SELECT theta_sketch_union(sketch, nominal_entries, seed) FROM (%s) t(id, sketch, nominal_entries, seed) %s".formatted(rows, groupBy)))
                    .failure()
                    .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                    .hasMessageMatching(expectedMessage);
        }
    }

    @Test
    public void testUnionIgnoresSeedOfNullSketch()
    {
        String nullRow = "(1, CAST(NULL AS varbinary), %s, BIGINT '%s')";
        String sketchRow = unionRow(1, 0, 3, DEFAULT_ENTRIES, 1);

        for (String rows : ImmutableList.of(
                "VALUES %s, %s, %s".formatted(nullRow.formatted(DEFAULT_ENTRIES, 2), sketchRow, nullRow.formatted(1, -54949)),
                "VALUES %s UNION ALL VALUES %s".formatted(nullRow.formatted(DEFAULT_ENTRIES, 2), sketchRow))) {
            for (String groupBy : ImmutableList.of("", "GROUP BY id")) {
                assertThat(query("SELECT theta_sketch_cardinality(theta_sketch_union(sketch, nominal_entries, seed), 1) FROM (%s) t(id, sketch, nominal_entries, seed) %s".formatted(rows, groupBy)))
                        .matches("VALUES 3e0");
            }
        }
    }

    private String toHexSketch(int[] data)
    {
        UpdatableThetaSketch sketch = UpdatableThetaSketch.builder()
                .setNominalEntries(DEFAULT_NOMINAL_ENTRIES)
                .setSeed(DEFAULT_UPDATE_SEED)
                .build();
        Arrays.stream(data).forEach(sketch::update);

        return base16().lowerCase().encode(sketch.compact().toByteArray());
    }

    private static String toHexSketch(int from, int to, int nominalEntries)
    {
        UpdatableThetaSketch sketch = UpdatableThetaSketch.builder()
                .setNominalEntries(nominalEntries)
                .setSeed(DEFAULT_UPDATE_SEED)
                .build();
        for (int i = from; i < to; i++) {
            sketch.update(i);
        }
        return base16().lowerCase().encode(sketch.compact().toByteArray());
    }

    private static Slice toSketchSlice(int[] data, long seed, int nominalEntries)
    {
        UpdatableThetaSketch sketch = UpdatableThetaSketch.builder()
                .setNominalEntries(nominalEntries)
                .setSeed(seed)
                .build();
        Arrays.stream(data).forEach(sketch::update);
        return Slices.wrappedBuffer(sketch.compact().toByteArray());
    }

    private static MemorySegment toMemory(Slice slice)
    {
        return MemorySegment.ofArray(slice.getBytes());
    }
}
