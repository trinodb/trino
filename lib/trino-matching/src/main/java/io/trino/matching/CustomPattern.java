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
package io.trino.matching;

import java.util.Optional;

public abstract non-sealed class CustomPattern<T>
        extends Pattern<T>
{
    protected CustomPattern(Pattern<?> previous)
    {
        super(previous);
    }

    public CustomPattern(Optional<Pattern<?>> previous)
    {
        super(previous);
    }

    public abstract <C> MatchCursor accept(Object object, Captures captures, C context);

    /**
     * Returns literal text for diagnostics. The text may span multiple lines
     * and include percent signs. The printer adds the enclosing indentation
     * to each line; implementations can indent lines relative to one another.
     */
    public abstract String print();
}
