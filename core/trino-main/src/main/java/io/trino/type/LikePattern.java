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
package io.trino.type;

import io.airlift.regulator.TrinoLikePattern;
import io.airlift.slice.Slice;
import io.trino.likematcher.LikeMatcher;
import jakarta.annotation.Nullable;

import java.util.Objects;
import java.util.Optional;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.trino.type.LikeLibrary.REGULATOR;
import static io.trino.type.LikeLibrary.TRINO;
import static java.util.Objects.requireNonNull;

/**
 * LikePattern can be a part of the cache key in projection/filter compiled class caches in ExpressionCompiler.
 * Equality depends on the pattern, escape and library, which determine the matcher.
 */
public class LikePattern
{
    private final String pattern;
    private final Optional<Character> escape;
    @Nullable
    private final LikeMatcher likeMatcher;
    // Readers can safely use either the original matcher or its generated equivalent.
    @Nullable
    private TrinoLikePattern regulatorMatcher;
    private boolean bytecodeRequested;

    public static LikePattern compile(String pattern, Optional<Character> escape)
    {
        return compile(pattern, escape, true);
    }

    public static LikePattern compile(String pattern, Optional<Character> escape, boolean optimize)
    {
        return new LikePattern(pattern, escape, LikeMatcher.compile(pattern, escape, optimize), null);
    }

    public static LikePattern compile(String pattern, Optional<Character> escape, LikeLibrary library)
    {
        return switch (library) {
            case TRINO -> compile(pattern, escape);
            case REGULATOR -> new LikePattern(pattern, escape, null, compileRegulatorPattern(pattern, escape, false));
        };
    }

    private static TrinoLikePattern compileRegulatorPattern(String pattern, Optional<Character> escape, boolean generateBytecode)
    {
        TrinoLikePattern.Options options = TrinoLikePattern.Options.defaults()
                .setGenerateBytecode(generateBytecode);
        escape.ifPresent(options::setEscape);
        return TrinoLikePattern.compile(utf8Slice(pattern), options);
    }

    private LikePattern(String pattern, Optional<Character> escape, @Nullable LikeMatcher likeMatcher, @Nullable TrinoLikePattern regulatorMatcher)
    {
        this.pattern = requireNonNull(pattern, "pattern is null");
        this.escape = requireNonNull(escape, "escape is null");
        checkArgument((likeMatcher != null) != (regulatorMatcher != null), "Exactly one matcher must be set");
        this.likeMatcher = likeMatcher;
        this.regulatorMatcher = regulatorMatcher;
    }

    public String getPattern()
    {
        return pattern;
    }

    public Optional<Character> getEscape()
    {
        return escape;
    }

    public LikeLibrary getLibrary()
    {
        return likeMatcher != null ? TRINO : REGULATOR;
    }

    boolean matches(byte[] value, int offset, int length)
    {
        if (likeMatcher != null) {
            return likeMatcher.match(value, offset, length);
        }
        return regulatorMatcher.matches(wrappedBuffer(value, offset, length));
    }

    boolean matches(Slice value, int offset, int length)
    {
        if (likeMatcher != null) {
            return likeMatcher.match(value.byteArray(), value.byteArrayOffset() + offset, length);
        }
        return regulatorMatcher.matches(value.slice(offset, length));
    }

    public synchronized TrinoLikePattern regulatorMatcherWithGeneratedBytecode()
    {
        if (regulatorMatcher == null) {
            throw new IllegalStateException("LIKE pattern does not use Regulator");
        }

        if (!bytecodeRequested) {
            regulatorMatcher = compileRegulatorPattern(pattern, escape, true);
            bytecodeRequested = true;
        }
        return regulatorMatcher;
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
        LikePattern that = (LikePattern) o;
        return Objects.equals(pattern, that.pattern) && Objects.equals(escape, that.escape) && getLibrary() == that.getLibrary();
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(pattern, escape, getLibrary());
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("pattern", pattern)
                .add("escape", escape)
                .add("library", getLibrary())
                .toString();
    }
}
