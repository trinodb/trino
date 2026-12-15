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
package io.trino.geospatial;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static io.trino.geospatial.KdbTree.Node.newInternal;
import static io.trino.geospatial.KdbTree.Node.newLeaf;
import static io.trino.geospatial.KdbTree.buildKdbTree;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestKdbTree
{
    @Test
    public void testSerde()
    {
        Rectangle extent = new Rectangle(0, 0, 9, 4);
        ImmutableList.Builder<Rectangle> rectangles = ImmutableList.builder();
        for (double x = 0; x < 10; x += 1) {
            for (double y = 0; y < 5; y += 1) {
                rectangles.add(new Rectangle(x, y, x + 0.1, y + 0.2));
            }
        }

        testSerializationRoundtrip(buildKdbTree(100, extent, rectangles.build()));
        testSerializationRoundtrip(buildKdbTree(20, extent, rectangles.build()));
        testSerializationRoundtrip(buildKdbTree(10, extent, rectangles.build()));
    }

    private void testSerializationRoundtrip(KdbTree tree)
    {
        KdbTree treeCopy = KdbTreeUtils.fromJson(KdbTreeUtils.toJson(tree));
        assertThat(treeCopy).isEqualTo(tree);
    }

    @Test
    public void testSinglePartition()
    {
        testSinglePartition(0, 0);
        testSinglePartition(1, 2);
    }

    private void testSinglePartition(double width, double height)
    {
        Rectangle extent = new Rectangle(0, 0, 9, 4);
        ImmutableList.Builder<Rectangle> rectangles = ImmutableList.builder();
        for (double x = 0; x < 10; x += 1) {
            for (double y = 0; y < 5; y += 1) {
                rectangles.add(new Rectangle(x, y, x + width, y + height));
            }
        }

        KdbTree tree = buildKdbTree(100, extent, rectangles.build());

        assertThat(tree.getLeaves()).hasSize(1);

        Map.Entry<Integer, Rectangle> entry = Iterables.getOnlyElement(tree.getLeaves().entrySet());
        assertThat(entry.getKey().intValue()).isEqualTo(0);
        assertThat(entry.getValue()).isEqualTo(extent);
    }

    @Test
    public void testSplitVertically()
    {
        testSplitVertically(0, 0);
        testSplitVertically(1, 2);
    }

    private void testSplitVertically(double width, double height)
    {
        Rectangle extent = new Rectangle(0, 0, 9, 4);
        ImmutableList.Builder<Rectangle> rectangles = ImmutableList.builder();
        for (int x = 0; x < 10; x++) {
            for (int y = 0; y < 5; y++) {
                rectangles.add(new Rectangle(x, y, x + width, y + height));
            }
        }

        KdbTree treeCopy = buildKdbTree(25, extent, rectangles.build());

        Map<Integer, Rectangle> leafNodes = treeCopy.getLeaves();
        assertThat(leafNodes).hasSize(2);
        assertThat(leafNodes.keySet()).isEqualTo(ImmutableSet.of(0, 1));
        assertThat(leafNodes).containsEntry(0, new Rectangle(0, 0, 4.5, 4));
        assertThat(leafNodes).containsEntry(1, new Rectangle(4.5, 0, 9, 4));

        assertPartitions(treeCopy, new Rectangle(1, 1, 2, 2), ImmutableSet.of(0));
        assertPartitions(treeCopy, new Rectangle(1, 1, 5, 2), ImmutableSet.of(0, 1));
    }

    @Test
    public void testSplitHorizontally()
    {
        testSplitHorizontally(0, 0);
        testSplitHorizontally(1, 2);
    }

    private void testSplitHorizontally(double width, double height)
    {
        Rectangle extent = new Rectangle(0, 0, 4, 9);
        ImmutableList.Builder<Rectangle> rectangles = ImmutableList.builder();
        for (int x = 0; x < 5; x++) {
            for (int y = 0; y < 10; y++) {
                rectangles.add(new Rectangle(x, y, x + width, y + height));
            }
        }

        KdbTree tree = buildKdbTree(25, extent, rectangles.build());

        Map<Integer, Rectangle> leafNodes = tree.getLeaves();
        assertThat(leafNodes).hasSize(2);
        assertThat(leafNodes.keySet()).isEqualTo(ImmutableSet.of(0, 1));
        assertThat(leafNodes).containsEntry(0, new Rectangle(0, 0, 4, 4.5));
        assertThat(leafNodes).containsEntry(1, new Rectangle(0, 4.5, 4, 9));

        // points inside and outside partitions
        assertPartitions(tree, new Rectangle(1, 1, 1, 1), ImmutableSet.of(0));
        assertPartitions(tree, new Rectangle(1, 6, 1, 6), ImmutableSet.of(1));
        assertPartitions(tree, new Rectangle(5, 1, 5, 1), ImmutableSet.of());

        // point on the border separating two partitions
        assertPartitions(tree, new Rectangle(1, 4.5, 1, 4.5), ImmutableSet.of(0, 1));

        // rectangles
        assertPartitions(tree, new Rectangle(1, 1, 2, 2), ImmutableSet.of(0));
        assertPartitions(tree, new Rectangle(1, 6, 2, 7), ImmutableSet.of(1));
        assertPartitions(tree, new Rectangle(1, 1, 2, 5), ImmutableSet.of(0, 1));
        assertPartitions(tree, new Rectangle(5, 1, 6, 2), ImmutableSet.of());
    }

    private void assertPartitions(KdbTree kdbTree, Rectangle envelope, Set<Integer> partitions)
    {
        Map<Integer, Rectangle> matchingNodes = kdbTree.findIntersectingLeaves(envelope);
        assertThat(matchingNodes).hasSize(partitions.size());
        assertThat(matchingNodes.keySet()).isEqualTo(partitions);
    }

    @Test
    public void testEvenDistribution()
    {
        testEvenDistribution(0, 0);
        testEvenDistribution(1, 2);
    }

    private void testEvenDistribution(double width, double height)
    {
        Rectangle extent = new Rectangle(0, 0, 9, 4);
        ImmutableList.Builder<Rectangle> rectangles = ImmutableList.builder();
        for (int x = 0; x < 10; x++) {
            for (int y = 0; y < 5; y++) {
                rectangles.add(new Rectangle(x, y, x + width, y + height));
            }
        }

        KdbTree tree = buildKdbTree(10, extent, rectangles.build());

        Map<Integer, Rectangle> leafNodes = tree.getLeaves();
        assertThat(leafNodes).hasSize(6);
        assertThat(leafNodes.keySet()).isEqualTo(ImmutableSet.of(0, 1, 2, 3, 4, 5));
        assertThat(leafNodes).containsEntry(0, new Rectangle(0, 0, 2.5, 2.5));
        assertThat(leafNodes).containsEntry(1, new Rectangle(0, 2.5, 2.5, 4));
        assertThat(leafNodes).containsEntry(2, new Rectangle(2.5, 0, 4.5, 4));
        assertThat(leafNodes).containsEntry(3, new Rectangle(4.5, 0, 7.5, 2.5));
        assertThat(leafNodes).containsEntry(4, new Rectangle(4.5, 2.5, 7.5, 4));
        assertThat(leafNodes).containsEntry(5, new Rectangle(7.5, 0, 9, 4));
    }

    @Test
    public void testSkewedDistribution()
    {
        testSkewedDistribution(0, 0);
        testSkewedDistribution(1, 2);
    }

    private void testSkewedDistribution(double width, double height)
    {
        Rectangle extent = new Rectangle(0, 0, 9, 4);
        ImmutableList.Builder<Rectangle> rectangles = ImmutableList.builder();
        for (int x = 0; x < 10; x++) {
            for (int y = 0; y < 5; y++) {
                rectangles.add(new Rectangle(x, y, x + width, y + height));
            }
        }

        for (double x = 5; x < 6; x += 0.2) {
            for (double y = 1; y < 2; y += 0.5) {
                rectangles.add(new Rectangle(x, y, x + width, y + height));
            }
        }

        KdbTree tree = buildKdbTree(10, extent, rectangles.build());

        Map<Integer, Rectangle> leafNodes = tree.getLeaves();
        assertThat(leafNodes).hasSize(9);
        assertThat(leafNodes.keySet()).isEqualTo(ImmutableSet.of(0, 1, 2, 3, 4, 5, 6, 7, 8));
        assertThat(leafNodes).containsEntry(0, new Rectangle(0, 0, 1.5, 2.5));
        assertThat(leafNodes).containsEntry(1, new Rectangle(1.5, 0, 3.5, 2.5));
        assertThat(leafNodes).containsEntry(2, new Rectangle(0, 2.5, 3.5, 4));
        assertThat(leafNodes).containsEntry(3, new Rectangle(3.5, 0, 5.1, 1.75));
        assertThat(leafNodes).containsEntry(4, new Rectangle(3.5, 1.75, 5.1, 4));
        assertThat(leafNodes).containsEntry(5, new Rectangle(5.1, 0, 5.9, 1.75));
        assertThat(leafNodes).containsEntry(6, new Rectangle(5.9, 0, 9, 1.75));
        assertThat(leafNodes).containsEntry(7, new Rectangle(5.1, 1.75, 7.5, 4));
        assertThat(leafNodes).containsEntry(8, new Rectangle(7.5, 1.75, 9, 4));
    }

    @Test
    public void testCantSplitVertically()
    {
        testCantSplitVertically(0, 0);
        testCantSplitVertically(1, 2);
    }

    private void testCantSplitVertically(double width, double height)
    {
        Rectangle extent = new Rectangle(0, 0, 9 + width, 4 + height);
        ImmutableList.Builder<Rectangle> rectangles = ImmutableList.builder();
        for (int y = 0; y < 5; y++) {
            for (int i = 0; i < 10; i++) {
                rectangles.add(new Rectangle(0, y, width, y + height));
                rectangles.add(new Rectangle(9, y, 9 + width, y + height));
            }
        }

        KdbTree tree = buildKdbTree(10, extent, rectangles.build());

        Map<Integer, Rectangle> leafNodes = tree.getLeaves();
        assertThat(leafNodes).hasSize(10);
        assertThat(leafNodes.keySet()).isEqualTo(ImmutableSet.of(0, 1, 2, 3, 4, 5, 6, 7, 8, 9));
        assertThat(leafNodes).containsEntry(0, new Rectangle(0, 0, 4.5, 0.5));
        assertThat(leafNodes).containsEntry(1, new Rectangle(0, 0.5, 4.5, 1.5));
        assertThat(leafNodes).containsEntry(2, new Rectangle(0, 1.5, 4.5, 2.5));
        assertThat(leafNodes).containsEntry(3, new Rectangle(0, 2.5, 4.5, 3.5));
        assertThat(leafNodes).containsEntry(4, new Rectangle(0, 3.5, 4.5, 4 + height));
        assertThat(leafNodes).containsEntry(5, new Rectangle(4.5, 0, 9 + width, 0.5));
        assertThat(leafNodes).containsEntry(6, new Rectangle(4.5, 0.5, 9 + width, 1.5));
        assertThat(leafNodes).containsEntry(7, new Rectangle(4.5, 1.5, 9 + width, 2.5));
        assertThat(leafNodes).containsEntry(8, new Rectangle(4.5, 2.5, 9 + width, 3.5));
        assertThat(leafNodes).containsEntry(9, new Rectangle(4.5, 3.5, 9 + width, 4 + height));
    }

    @Test
    public void testCantSplit()
    {
        testCantSplit(0, 0);
        testCantSplit(1, 2);
    }

    private void testCantSplit(double width, double height)
    {
        Rectangle extent = new Rectangle(0, 0, 9 + width, 4 + height);
        ImmutableList.Builder<Rectangle> rectangles = ImmutableList.builder();
        for (int i = 0; i < 10; i++) {
            for (int j = 0; j < 5; j++) {
                rectangles.add(new Rectangle(0, 0, width, height));
                rectangles.add(new Rectangle(9, 4, 9 + width, 4 + height));
            }
        }

        KdbTree tree = buildKdbTree(10, extent, rectangles.build());

        Map<Integer, Rectangle> leafNodes = tree.getLeaves();
        assertThat(leafNodes).hasSize(2);
        assertThat(leafNodes.keySet()).isEqualTo(ImmutableSet.of(0, 1));
        assertThat(leafNodes).containsEntry(0, new Rectangle(0, 0, 4.5, 4 + height));
        assertThat(leafNodes).containsEntry(1, new Rectangle(4.5, 0, 9 + width, 4 + height));
    }

    @Test
    public void testSplitLargeValues()
    {
        double base = Math.scalb(1.0, 1023);
        List<Rectangle> positive = ImmutableList.of(point(base, 0), point(1.5 * base, 0), point(1.75 * base, 0));
        KdbTree positiveTree = buildKdbTree(1, new Rectangle(base, 0, Math.nextUp(1.75 * base), 1), positive);
        assertThat(positiveTree.getLeaves()).isEqualTo(ImmutableMap.of(
                0, new Rectangle(base, 0, 1.25 * base, 1),
                1, new Rectangle(1.25 * base, 0, 1.625 * base, 1),
                2, new Rectangle(1.625 * base, 0, Math.nextUp(1.75 * base), 1)));

        List<Rectangle> negative = ImmutableList.of(point(-1.75 * base, 0), point(-1.5 * base, 0), point(-base, 0));
        KdbTree negativeTree = buildKdbTree(1, new Rectangle(-1.75 * base, 0, 0, 1), negative);
        assertThat(negativeTree.getLeaves()).isEqualTo(ImmutableMap.of(
                0, new Rectangle(-1.75 * base, 0, -1.625 * base, 1),
                1, new Rectangle(-1.625 * base, 0, -1.25 * base, 1),
                2, new Rectangle(-1.25 * base, 0, 0, 1)));
    }

    @Test
    public void testSplitAdjacentValues()
    {
        // The midpoint of adjacent(2) and adjacent(3) rounds to adjacent(2), so the split falls on adjacent(3)
        List<Rectangle> items = ImmutableList.of(point(adjacent(1), 0), point(adjacent(2), 0), point(adjacent(3), 0));
        KdbTree tree = buildKdbTree(1, new Rectangle(adjacent(1), 0, adjacent(4), 1), items);
        assertThat(tree.getLeaves()).isEqualTo(ImmutableMap.of(
                0, new Rectangle(adjacent(1), 0, adjacent(2), 1),
                1, new Rectangle(adjacent(2), 0, adjacent(3), 1),
                2, new Rectangle(adjacent(3), 0, adjacent(4), 1)));
    }

    @Test
    public void testNoSplitBetweenAdjacentValues()
    {
        // No coordinate lies strictly between adjacent(1) and adjacent(2), so the node stays a leaf
        Rectangle extent = new Rectangle(adjacent(1), 0, adjacent(2), 1);
        KdbTree tree = buildKdbTree(1, extent, ImmutableList.of(point(adjacent(1), 0), point(adjacent(2), 0)));
        assertThat(tree.getLeaves()).isEqualTo(ImmutableMap.of(0, extent));
    }

    @Test
    public void testSplitInfiniteValues()
    {
        // An infinite or NaN midpoint falls back to nextValue or the double above splitValue
        KdbTree positiveTree = buildKdbTree(1, new Rectangle(0, 0, Double.POSITIVE_INFINITY, 1), ImmutableList.of(point(0, 0), point(1, 0), point(Double.POSITIVE_INFINITY, 0)));
        assertThat(positiveTree.getLeaves()).isEqualTo(ImmutableMap.of(
                0, new Rectangle(0, 0, 0.5, 1),
                1, new Rectangle(0.5, 0, Math.nextUp(1.0), 1),
                2, new Rectangle(Math.nextUp(1.0), 0, Double.POSITIVE_INFINITY, 1)));

        KdbTree negativeTree = buildKdbTree(1, new Rectangle(Double.NEGATIVE_INFINITY, 0, 1, 1), ImmutableList.of(point(Double.NEGATIVE_INFINITY, 0), point(0, 0)));
        assertThat(negativeTree.getLeaves()).isEqualTo(ImmutableMap.of(
                0, new Rectangle(Double.NEGATIVE_INFINITY, 0, 0, 1),
                1, new Rectangle(0, 0, 1, 1)));

        KdbTree verticalTree = buildKdbTree(1, new Rectangle(0, 0, 1, Double.POSITIVE_INFINITY), ImmutableList.of(point(0, 0), point(0, 1), point(0, Double.POSITIVE_INFINITY)));
        assertThat(verticalTree.getLeaves()).isEqualTo(ImmutableMap.of(
                0, new Rectangle(0, 0, 1, 0.5),
                1, new Rectangle(0, 0.5, 1, Math.nextUp(1.0)),
                2, new Rectangle(0, Math.nextUp(1.0), 1, Double.POSITIVE_INFINITY)));

        KdbTree wholeAxisTree = buildKdbTree(1, new Rectangle(Double.NEGATIVE_INFINITY, 0, Double.POSITIVE_INFINITY, 1), ImmutableList.of(point(Double.NEGATIVE_INFINITY, 0), point(Double.POSITIVE_INFINITY, 0)));
        assertThat(wholeAxisTree.getLeaves()).isEqualTo(ImmutableMap.of(
                0, new Rectangle(Double.NEGATIVE_INFINITY, 0, Math.nextUp(-Double.MAX_VALUE), 1),
                1, new Rectangle(Math.nextUp(-Double.MAX_VALUE), 0, Double.POSITIVE_INFINITY, 1)));
    }

    @Test
    public void testNoSplitBetweenInfiniteAndLargestFiniteValue()
    {
        // spatial_partitions sees -Infinity at -Double.MAX_VALUE, so the tree splits on Y instead
        List<Rectangle> items = ImmutableList.of(point(Double.NEGATIVE_INFINITY, 0), point(-Double.MAX_VALUE, 1));
        KdbTree tree = buildKdbTree(1, new Rectangle(Double.NEGATIVE_INFINITY, 0, 1, 2), items);
        assertThat(tree.getLeaves()).isEqualTo(ImmutableMap.of(
                0, new Rectangle(Double.NEGATIVE_INFINITY, 0, 1, 0.5),
                1, new Rectangle(Double.NEGATIVE_INFINITY, 0.5, 1, 2)));
    }

    private static double adjacent(int steps)
    {
        return 1.0 + steps * Math.ulp(1.0);
    }

    private static Rectangle point(double x, double y)
    {
        return new Rectangle(x, y, x, y);
    }

    @Test
    public void testInvalidExtents()
    {
        assertThatThrownBy(() -> new KdbTree(newLeaf(new Rectangle(1, 0, 1, 4), 0)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Node extent must have positive width and height");
        assertThatThrownBy(() -> new KdbTree(newLeaf(new Rectangle(0, 4, 9, 4), 0)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Node extent must have positive width and height");
        assertThatThrownBy(() -> new KdbTree(newLeaf(new Rectangle(Double.POSITIVE_INFINITY, 0, Double.POSITIVE_INFINITY, 4), 0)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Node extent must have positive width and height");

        Rectangle extent = new Rectangle(0, 0, 9, 4);
        // gap between the children
        assertInvalidSplit(extent, new Rectangle(0, 0, 4, 4), new Rectangle(5, 0, 9, 4));
        // overlapping children
        assertInvalidSplit(extent, new Rectangle(0, 0, 5, 4), new Rectangle(4, 0, 9, 4));
        // children smaller than the node
        assertInvalidSplit(extent, new Rectangle(0, 0, 4.5, 3), new Rectangle(4.5, 0, 9, 3));
        // children larger than the node
        assertInvalidSplit(extent, new Rectangle(-1, 0, 4.5, 4), new Rectangle(4.5, 0, 9, 4));

        // unbounded extent with the upper child first
        Rectangle unbounded = new Rectangle(Double.NEGATIVE_INFINITY, Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY, Double.POSITIVE_INFINITY);
        KdbTree tree = new KdbTree(newInternal(
                unbounded,
                newLeaf(new Rectangle(Double.NEGATIVE_INFINITY, 0, Double.POSITIVE_INFINITY, Double.POSITIVE_INFINITY), 1),
                newLeaf(new Rectangle(Double.NEGATIVE_INFINITY, Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY, 0), 0)));
        assertThat(tree.getLeaves()).hasSize(2);
    }

    private static void assertInvalidSplit(Rectangle extent, Rectangle left, Rectangle right)
    {
        assertThatThrownBy(() -> new KdbTree(newInternal(extent, newLeaf(left, 0), newLeaf(right, 1))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must split the node extent");
    }
}
