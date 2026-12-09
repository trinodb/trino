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
import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/// `SET COLLATION name [pad attribute]`, which sets the SQL-session collation, or
/// `SET NO COLLATION`, which removes it (ISO/IEC 9075-2 19.10).
public final class SetCollation
        extends Statement
{
    private final Optional<Identifier> collation;
    private final Optional<PadAttribute> padAttribute;

    public SetCollation(NodeLocation location, Optional<Identifier> collation, Optional<PadAttribute> padAttribute)
    {
        super(location);
        this.collation = requireNonNull(collation, "collation is null");
        this.padAttribute = requireNonNull(padAttribute, "padAttribute is null");
        checkArgument(collation.isPresent() || padAttribute.isEmpty(), "SET NO COLLATION has no pad attribute");
    }

    /// The collation to set, or empty for `SET NO COLLATION`.
    public Optional<Identifier> getCollation()
    {
        return collation;
    }

    public Optional<PadAttribute> getPadAttribute()
    {
        return padAttribute;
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
        return Objects.equals(collation, that.collation) &&
                Objects.equals(padAttribute, that.padAttribute);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(collation, padAttribute);
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("collation", collation.map(Identifier::getValue).orElse("NO COLLATION"))
                .add("padAttribute", padAttribute.orElse(null))
                .omitNullValues()
                .toString();
    }
}
