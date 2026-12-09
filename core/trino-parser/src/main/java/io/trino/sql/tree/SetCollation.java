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
package io.trino.sql.tree;

import com.google.common.collect.ImmutableList;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

import static com.google.common.base.MoreObjects.toStringHelper;
import static java.util.Objects.requireNonNull;

/// `SET COLLATION collation`, which sets the SQL-session collation, or
/// `SET NO COLLATION`, which removes it (ISO/IEC 9075-2 19.10). The collation is a character
/// string whose value is the collation name, as the standard specifies, or an [Identifier] naming
/// it, as `COLLATE` does.
public final class SetCollation
        extends Statement
{
    private final Optional<Expression> collation;

    public SetCollation(NodeLocation location, Optional<Expression> collation)
    {
        super(location);
        this.collation = requireNonNull(collation, "collation is null");
    }

    /// The collation to set, or empty for `SET NO COLLATION`.
    public Optional<Expression> getCollation()
    {
        return collation;
    }

    @Override
    public List<? extends Node> getChildren()
    {
        return collation.map(ImmutableList::of).orElseGet(ImmutableList::of);
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        SetCollation that = (SetCollation) o;
        return Objects.equals(collation, that.collation);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(collation);
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("collation", collation.map(Object::toString).orElse("NO COLLATION"))
                .toString();
    }
}
