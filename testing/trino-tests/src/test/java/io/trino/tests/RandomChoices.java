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
package io.trino.tests;

import java.util.Arrays;
import java.util.Random;
import java.util.function.Predicate;

/**
 * The decisions that lead to a random query. A query is a function of them, so a shorter or smaller sequence of decisions
 * that still shows a bug is a simpler query. This needs every generator to use its simplest option for a zero.
 */
final class RandomChoices
{
    private static final int MAX_CHOICES = 10_000;

    private final Random random;
    private int[] choices;
    private int count;

    private RandomChoices(Random random, int[] choices)
    {
        this.random = random;
        this.choices = choices;
    }

    public static RandomChoices ofSeed(long seed)
    {
        return new RandomChoices(new Random(seed), new int[64]);
    }

    /**
     * Returns choices that are all zero after the given ones
     */
    private static RandomChoices replay(int[] choices)
    {
        return new RandomChoices(null, choices.clone());
    }

    /**
     * Returns a number from zero to the bound, without the bound
     */
    public int next(int bound)
    {
        if (count == choices.length) {
            choices = Arrays.copyOf(choices, choices.length * 2 + 1);
        }
        if (random != null) {
            choices[count] = count < MAX_CHOICES ? random.nextInt(bound) : 0;
        }
        else {
            choices[count] %= bound;
        }
        int choice = choices[count];
        count++;
        return choice;
    }

    /**
     * Returns smaller choices that still fulfill the condition. The condition gets choices that nothing was read from.
     */
    public RandomChoices shrink(Predicate<RandomChoices> condition, int maxAttempts)
    {
        int[] best = Arrays.copyOf(choices, count);
        int attempts = 0;
        boolean progress = true;
        while (progress && attempts < maxAttempts) {
            progress = false;
            for (int size = Math.max(1, best.length / 2); size > 0; size /= 2) {
                for (int start = 0; start < best.length && attempts < maxAttempts; ) {
                    int end = Math.min(best.length, start + size);
                    int[] removed = new int[best.length - (end - start)];
                    System.arraycopy(best, 0, removed, 0, start);
                    System.arraycopy(best, end, removed, start, best.length - end);
                    attempts++;
                    if (condition.test(replay(removed))) {
                        best = removed;
                        progress = true;
                        continue;
                    }
                    int[] zeros = best.clone();
                    Arrays.fill(zeros, start, end, 0);
                    if (!Arrays.equals(zeros, best)) {
                        attempts++;
                        if (condition.test(replay(zeros))) {
                            best = zeros;
                            progress = true;
                        }
                    }
                    start = end;
                }
            }
            for (int i = 0; i < best.length && attempts < maxAttempts; i++) {
                while (best[i] > 0 && attempts < maxAttempts) {
                    int[] smaller = best.clone();
                    smaller[i]--;
                    attempts++;
                    if (!condition.test(replay(smaller))) {
                        break;
                    }
                    best = smaller;
                    progress = true;
                }
            }
        }
        return replay(best);
    }
}
