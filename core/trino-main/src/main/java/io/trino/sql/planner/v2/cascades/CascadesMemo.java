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

import io.trino.sql.planner.v2.cascades.operator.LogicalOperator;
import io.trino.sql.planner.v2.cascades.operator.LogicalTableScan;
import io.trino.sql.planner.v2.cascades.operator.Operator;
import io.trino.sql.planner.v2.cascades.operator.PhysicalOperator;
import io.trino.sql.planner.v2.cascades.property.GroupProperties;
import it.unimi.dsi.fastutil.ints.IntImmutableList;
import it.unimi.dsi.fastutil.ints.IntList;

import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.OptionalInt;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.Objects.requireNonNull;

/**
 * The set of all plans under consideration, stored without repetition.
 * <p>
 * The memo is made of {@link Group}s. A group holds the equivalent {@link GroupExpression}s that
 * produce the same rows, and an expression refers to its inputs as groups rather than as plans. A
 * few expressions can therefore stand for a very large number of plans, and each group only has to
 * be optimized once, no matter how many plans it is a part of.
 * <p>
 * Three invariants hold between calls:
 * <ul>
 *     <li>A logical expression exists once in the whole memo. Adding it again finds the existing
 *     one. When a rule shows that an expression of one group also belongs to another group, the
 *     two groups produce the same rows and are merged.</li>
 *     <li>A group id stays valid until the group is removed, and is never used again. After a merge, both ids refer to
 *     the combined group.</li>
 *     <li>Groups never contain themselves, directly or through their inputs. A merge can violate this
 *     when a rule proves an operator to be redundant, so afterwards the expressions that lead back
 *     to the merged group are removed. The simpler expression that made the operator redundant remains.</li>
 * </ul>
 * A merge gives new expressions to the combined group, and makes them available to every group above it.
 * It therefore marks the whole memo as not explored. Expressions remember which rules have been applied to
 * them, but exploring them again still walks the whole memo, so a rule should not add operators that another
 * one merges away.
 * <p>
 * Groups and expressions live in flat arrays indexed by their ids, and duplicates are found with a
 * primitive hash table, because planning a join of many tables adds thousands of expressions.
 */
public final class CascadesMemo
{
    private static final int INITIAL_CAPACITY = 64;

    // null for a group that has been removed
    private Group[] groups = new Group[INITIAL_CAPACITY];
    // Union-find forest over group ids. A group that has not been merged away is its own parent.
    private int[] parents = new int[INITIAL_CAPACITY];
    private int groupCount;
    private int tableCount;

    private GroupExpression[] expressions = new GroupExpression[INITIAL_CAPACITY];
    private int[] expressionGroups = new int[INITIAL_CAPACITY];
    private int expressionCount;

    // Open addressing hash table with linear probing, at most half full. Slots hold expression id + 1, or 0 when free.
    private int[] hashTable = new int[INITIAL_CAPACITY * 2];
    private int[] expressionHashes = new int[INITIAL_CAPACITY];

    /**
     * Returns the group that produces the rows of a logical expression, creating it if the
     * expression is new.
     *
     * @param properties computes the properties of the group, and is only called for a new expression
     */
    public int findOrCreateGroup(LogicalOperator operator, Supplier<GroupProperties> properties, int... inputGroups)
    {
        requireNonNull(operator, "operator is null");
        IntImmutableList inputs = canonicalize(inputGroups);
        int hash = hash(operator, inputs);
        int existing = find(operator, inputs, hash);
        if (existing >= 0) {
            return groupOf(existing);
        }

        Group group = createGroup(properties.get(), baseTables(operator, inputs));
        addExpression(operator, inputs, hash, group.id());
        return group.id();
    }

    /**
     * Adds a logical expression that produces the same rows as a group. If the expression already
     * belongs to a different group, the two groups are merged.
     *
     * @return the id of the expression, or empty if it was already known
     */
    OptionalInt addLogicalExpression(LogicalOperator operator, int targetGroup, int... inputGroups)
    {
        requireNonNull(operator, "operator is null");
        int target = canonicalGroup(targetGroup);
        IntImmutableList inputs = canonicalize(inputGroups);
        int hash = hash(operator, inputs);
        int existing = find(operator, inputs, hash);
        if (existing >= 0) {
            if (groupOf(existing) != target) {
                merge(target, groupOf(existing));
            }
            return OptionalInt.empty();
        }
        if (reaches(inputs, target)) {
            // the operator does nothing for this group, so a plan that uses it can only be worse
            return OptionalInt.empty();
        }
        int id = addExpression(operator, inputs, hash, target);
        if (groups[target].addBaseTables(baseTables(inputs))) {
            propagateBaseTables();
        }
        return OptionalInt.of(id);
    }

    /**
     * Adds a physical expression to a group.
     *
     * @return the id of the expression, or empty if the group already has it
     */
    public OptionalInt addPhysicalExpression(PhysicalOperator operator, int targetGroup, int... inputGroups)
    {
        requireNonNull(operator, "operator is null");
        Group group = group(targetGroup);
        IntImmutableList inputs = canonicalize(inputGroups);
        for (int i = 0; i < group.physicalExpressions().size(); i++) {
            GroupExpression expression = expressions[group.physicalExpressions().getInt(i)];
            if (expression.matches(operator, inputs)) {
                return OptionalInt.empty();
            }
        }
        int id = createExpression(operator, inputs, group.id());
        group.addPhysicalExpression(id);
        return OptionalInt.of(id);
    }

    /**
     * Removes the new groups that neither the given group nor any older one can read, directly or through others.
     *
     * @param groupsBefore the {@link #groupCount} before the first new group was created
     */
    public void removeUnusedGroups(int groupsBefore, int usedGroup)
    {
        boolean[] used = new boolean[groupCount];
        findUsedGroups(canonicalGroup(usedGroup), used);
        List<Group> activeGroups = groups();
        for (Group group : activeGroups) {
            if (group.id() < groupsBefore) {
                findUsedGroups(group.id(), used);
            }
        }
        boolean removed = false;
        for (Group group : activeGroups) {
            if (!used[group.id()]) {
                group.logicalExpressions().forEach(expression -> expressions[expression] = null);
                group.physicalExpressions().forEach(expression -> expressions[expression] = null);
                groups[group.id()] = null;
                removed = true;
            }
        }
        if (removed) {
            // The remaining expressions have not changed, so neither have their hashes
            Arrays.fill(hashTable, 0);
            for (int id = 0; id < expressionCount; id++) {
                if (expressions[id] != null && expressions[id].operator() instanceof LogicalOperator) {
                    insert(id, expressionHashes[id]);
                }
            }
        }
    }

    private void findUsedGroups(int group, boolean[] used)
    {
        if (used[group]) {
            return;
        }
        used[group] = true;
        for (IntList expressionIds : List.of(groups[group].logicalExpressions(), groups[group].physicalExpressions())) {
            for (int expression : expressionIds) {
                for (int input : expressions[expression].inputGroups()) {
                    findUsedGroups(canonicalGroup(input), used);
                }
            }
        }
    }

    /**
     * Records that two groups produce the same rows.
     * <p>
     * This is only supported before the search looks for winners. One of the groups may read from the
     * other, and then a plan could contain itself.
     *
     * @return the id of the combined group
     */
    int merge(int left, int right)
    {
        int leftGroup = canonicalGroup(left);
        int rightGroup = canonicalGroup(right);
        if (leftGroup == rightGroup) {
            return leftGroup;
        }

        // The older group stays, so that the result does not depend on which rule found the match
        int merged = Math.min(leftGroup, rightGroup);
        unite(merged, Math.max(leftGroup, rightGroup));
        while (rehash()) {
            // Expressions that differed only in the merged groups are now equal, and rehash merged
            // their groups in turn
        }

        propagateBaseTables();
        List<Group> activeGroups = groups();
        activeGroups.forEach(this::removeCyclicExpressions);
        activeGroups.forEach(this::removeDuplicatePhysicalExpressions);
        checkState(!rehash(), "removing expressions made groups equal");

        activeGroups.forEach(Group::setUnexplored);
        for (int id = 0; id < expressionCount; id++) {
            if (expressions[id] != null) {
                expressions[id].setUnexplored();
            }
        }
        return canonicalGroup(merged);
    }

    private void unite(int target, int absorbed)
    {
        parents[absorbed] = target;
        groups[target].absorb(groups[absorbed]);
    }

    /**
     * Rebuilds the hash table after a merge. Merges are too rare to justify deleting single entries.
     *
     * @return whether another merge was needed, which makes this table stale again
     */
    private boolean rehash()
    {
        Arrays.fill(hashTable, 0);
        for (int id = 0; id < expressionCount; id++) {
            GroupExpression expression = expressions[id];
            if (expression == null) {
                continue;
            }
            IntImmutableList inputs = canonicalize(expression.inputGroups().toIntArray());
            expression.setInputGroups(inputs);
            if (!(expression.operator() instanceof LogicalOperator)) {
                continue;
            }
            int hash = hash(expression.operator(), inputs);
            int existing = find(expression.operator(), inputs, hash);
            if (existing < 0) {
                insert(id, hash);
                continue;
            }
            int group = groupOf(id);
            int existingGroup = groupOf(existing);
            removeExpression(id);
            if (group != existingGroup) {
                unite(Math.min(group, existingGroup), Math.max(group, existingGroup));
                return true;
            }
        }
        return false;
    }

    private void removeCyclicExpressions(Group group)
    {
        for (int expression : group.logicalExpressions().toIntArray()) {
            if (reaches(expressions[expression].inputGroups(), group.id())) {
                removeExpression(expression);
            }
        }
        for (int expression : group.physicalExpressions().toIntArray()) {
            if (reaches(expressions[expression].inputGroups(), group.id())) {
                removeExpression(expression);
            }
        }
    }

    private void removeDuplicatePhysicalExpressions(Group group)
    {
        Set<PhysicalExpression> seen = new HashSet<>();
        for (int id : group.physicalExpressions().toIntArray()) {
            if (!seen.add(new PhysicalExpression(expressions[id].operator(), expressions[id].inputGroups()))) {
                removeExpression(id);
            }
        }
    }

    private void removeExpression(int id)
    {
        groups[groupOf(id)].removeExpression(id);
        expressions[id] = null;
    }

    /**
     * Restores that the tables of a group include those of all groups below it, after a group has gained
     * tables.
     */
    private void propagateBaseTables()
    {
        boolean changed = true;
        while (changed) {
            changed = false;
            for (Group group : groups()) {
                for (int expression : group.logicalExpressions()) {
                    changed |= group.addBaseTables(baseTables(expressions[expression].inputGroups()));
                }
            }
        }
    }

    private long baseTables(LogicalOperator operator, IntImmutableList inputs)
    {
        if (operator instanceof LogicalTableScan) {
            long table = 1L << Math.min(tableCount, Long.SIZE - 1);
            tableCount++;
            return table;
        }
        return baseTables(inputs);
    }

    private long baseTables(IntImmutableList inputs)
    {
        long tables = 0;
        for (int i = 0; i < inputs.size(); i++) {
            tables |= group(inputs.getInt(i)).baseTables();
        }
        return tables;
    }

    /**
     * Returns whether a group can be found in or below the given ones.
     */
    private boolean reaches(IntImmutableList from, int target)
    {
        boolean[] visited = null;
        for (int i = 0; i < from.size(); i++) {
            int group = canonicalGroup(from.getInt(i));
            if (!readsAllTablesOf(group, target)) {
                // Decides almost every case of a join, and saves a walk over the memo for every join order
                continue;
            }
            if (visited == null) {
                visited = new boolean[groupCount];
            }
            if (reaches(group, target, visited)) {
                return true;
            }
        }
        return false;
    }

    private boolean readsAllTablesOf(int group, int other)
    {
        long missingTables = groups[other].baseTables() & ~groups[group].baseTables();
        return missingTables == 0;
    }

    private boolean reaches(int from, int target, boolean[] visited)
    {
        if (from == target) {
            return true;
        }
        if (visited[from]) {
            return false;
        }
        visited[from] = true;
        for (int i = 0; i < groups[from].logicalExpressions().size(); i++) {
            IntImmutableList inputs = expressions[groups[from].logicalExpressions().getInt(i)].inputGroups();
            for (int input = 0; input < inputs.size(); input++) {
                if (reaches(canonicalGroup(inputs.getInt(input)), target, visited)) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Returns all groups that have not been removed or merged into another one.
     */
    public List<Group> groups()
    {
        return IntStream.range(0, groupCount)
                .filter(id -> parents[id] == id && groups[id] != null)
                .mapToObj(id -> groups[id])
                .collect(toImmutableList());
    }

    public Group group(int id)
    {
        Group group = groups[canonicalGroup(id)];
        checkArgument(group != null, "group has been removed: %s", id);
        return group;
    }

    /**
     * Returns the id of the group that a group has been merged into, or the same id if it has not
     * been merged.
     */
    public int canonicalGroup(int id)
    {
        checkArgument(id >= 0 && id < groupCount, "unknown group: %s", id);
        int group = id;
        while (parents[group] != group) {
            // point to the grandparent, which halves the path for the next lookup
            parents[group] = parents[parents[group]];
            group = parents[group];
        }
        return group;
    }

    public GroupExpression expression(int id)
    {
        checkArgument(containsExpression(id), "unknown expression: %s", id);
        return expressions[id];
    }

    /**
     * Returns whether an expression still exists. A merge can remove expressions.
     */
    boolean containsExpression(int id)
    {
        return id >= 0 && id < expressionCount && expressions[id] != null;
    }

    /**
     * Returns the group an expression belongs to.
     */
    public int groupOf(int expression)
    {
        return canonicalGroup(expressionGroups[expression]);
    }

    /**
     * Returns the number of groups ever created, including those that were removed or merged into others.
     */
    public int groupCount()
    {
        return groupCount;
    }

    /**
     * Returns the number of expressions ever added, including those that were removed.
     */
    int expressionCount()
    {
        return expressionCount;
    }

    private Group createGroup(GroupProperties properties, long baseTables)
    {
        if (groupCount == groups.length) {
            groups = Arrays.copyOf(groups, groupCount * 2);
            parents = Arrays.copyOf(parents, groupCount * 2);
        }
        Group group = new Group(groupCount, properties, baseTables);
        groups[groupCount] = group;
        parents[groupCount] = groupCount;
        groupCount++;
        return group;
    }

    private int addExpression(LogicalOperator operator, IntImmutableList inputs, int hash, int group)
    {
        int id = createExpression(operator, inputs, group);
        groups[group].addLogicalExpression(id);
        if (expressionCount * 2 > hashTable.length) {
            growHashTable();
        }
        insert(id, hash);
        return id;
    }

    private int createExpression(Operator operator, IntImmutableList inputs, int group)
    {
        if (expressionCount == expressions.length) {
            expressions = Arrays.copyOf(expressions, expressionCount * 2);
            expressionGroups = Arrays.copyOf(expressionGroups, expressionCount * 2);
            expressionHashes = Arrays.copyOf(expressionHashes, expressionCount * 2);
        }
        int id = expressionCount;
        expressions[id] = new GroupExpression(operator, inputs);
        expressionGroups[id] = group;
        expressionCount++;
        return id;
    }

    private IntImmutableList canonicalize(int[] inputGroups)
    {
        int[] canonical = new int[inputGroups.length];
        for (int i = 0; i < inputGroups.length; i++) {
            canonical[i] = canonicalGroup(inputGroups[i]);
        }
        return new IntImmutableList(canonical);
    }

    private static int hash(Operator operator, IntImmutableList inputs)
    {
        int hash = 31 * operator.hashCode() + inputs.hashCode();
        return hash ^ (hash >>> 16);
    }

    private int find(Operator operator, IntImmutableList inputs, int hash)
    {
        int mask = hashTable.length - 1;
        for (int slot = hash & mask; hashTable[slot] != 0; slot = (slot + 1) & mask) {
            int id = hashTable[slot] - 1;
            if (expressionHashes[id] == hash && expressions[id].matches(operator, inputs)) {
                return id;
            }
        }
        return -1;
    }

    private void insert(int id, int hash)
    {
        expressionHashes[id] = hash;
        int mask = hashTable.length - 1;
        int slot = hash & mask;
        while (hashTable[slot] != 0) {
            slot = (slot + 1) & mask;
        }
        hashTable[slot] = id + 1;
    }

    private void growHashTable()
    {
        int[] previous = hashTable;
        hashTable = new int[previous.length * 2];
        for (int slot : previous) {
            if (slot != 0) {
                insert(slot - 1, expressionHashes[slot - 1]);
            }
        }
    }

    private record PhysicalExpression(Operator operator, IntImmutableList inputGroups)
    {
        private PhysicalExpression
        {
            requireNonNull(operator, "operator is null");
            requireNonNull(inputGroups, "inputGroups is null");
        }
    }
}
