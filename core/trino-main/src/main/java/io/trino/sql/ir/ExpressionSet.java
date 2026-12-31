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
package io.trino.sql.ir;

import com.google.common.collect.ImmutableSet;
import jakarta.annotation.Nullable;

import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.function.Predicate;

/// Set of {@link Expression}s that tracks the concrete expression classes it contains so
/// {@link #contains} and {@link #containsClass} can skip probing or hashing expressions whose
/// class cannot match.
///
/// Expression records recompute {@code hashCode()} over the entire subtree, so probing a set
/// with a deep term costs its full size; skipping terms whose class has not been seen avoids
/// that traversal.
public final class ExpressionSet
{
    private final Set<Expression> expressions;
    @Nullable
    private Class<? extends Expression> singleClass;
    @Nullable
    private Set<Class<? extends Expression>> classes;

    public ExpressionSet()
    {
        this(new HashSet<>());
    }

    private ExpressionSet(Set<Expression> expressions)
    {
        this.expressions = expressions;
    }

    public static ExpressionSet ordered(Collection<Expression> initial)
    {
        ExpressionSet set = new ExpressionSet(new LinkedHashSet<>(initial.size()));
        for (Expression expression : initial) {
            set.add(expression);
        }
        return set;
    }

    public boolean add(Expression expression)
    {
        boolean added = expressions.add(expression);
        if (added) {
            Class<? extends Expression> expressionClass = expression.getClass();
            if (singleClass == null) {
                singleClass = expressionClass;
            }
            else if (classes != null) {
                classes.add(expressionClass);
            }
            else if (singleClass != expressionClass) {
                classes = new HashSet<>();
                classes.add(singleClass);
                classes.add(expressionClass);
            }
        }
        return added;
    }

    public boolean contains(Expression expression)
    {
        return containsClass(expression) && expressions.contains(expression);
    }

    public boolean containsClass(Expression expression)
    {
        if (classes != null) {
            return classes.contains(expression.getClass());
        }
        return expression.getClass() == singleClass;
    }

    public boolean isEmpty()
    {
        return expressions.isEmpty();
    }

    public int size()
    {
        return expressions.size();
    }

    public void removeIf(Predicate<Expression> filter)
    {
        expressions.removeIf(filter);
    }

    public void retainAll(Collection<Expression> retained)
    {
        expressions.retainAll(retained);
    }

    public ImmutableSet<Expression> toImmutableSet()
    {
        return ImmutableSet.copyOf(expressions);
    }
}
