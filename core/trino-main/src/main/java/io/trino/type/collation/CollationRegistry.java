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
package io.trino.type.collation;

import com.google.common.base.CharMatcher;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.ibm.icu.text.Collator;
import com.ibm.icu.text.RuleBasedCollator;
import com.ibm.icu.util.ULocale;
import io.trino.spi.TrinoException;
import io.trino.spi.type.Collation;
import io.trino.spi.type.CollationComparison;
import io.trino.spi.type.CollationComparisons;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

import static com.google.common.base.Suppliers.memoize;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.spi.StandardErrorCode.COLLATION_NOT_FOUND;
import static io.trino.spi.type.Collation.UCS_BASIC;
import static java.util.Locale.ENGLISH;

/// The built-in collation catalog: a fixed set of well-known collations.
///
/// | Name | Ordering | Distinguishes |
/// | --- | --- | --- |
/// | `ucs_basic` | Unicode code points | every code point |
/// | `unicode` | the Unicode Collation Algorithm with ICU's root collation, the CLDR root order | base letters, accents, and case |
/// | `unicode_ci` | the same, case-insensitive | base letters and accents |
/// | `ucs_basic_pad`, `unicode_pad`, `unicode_ci_pad` | as the collation without `_pad`, with the shorter string compared as though padded with spaces | as that collation, except trailing spaces |
///
/// `ucs_basic` and `unicode` are the collations ISO/IEC 9075-2 defines for the UCS repertoire.
/// `unicode_ci` is the case-insensitive comparison that remote systems commonly offer, such as
/// MySQL's `_ci` collations. The `_pad` collations have the `PAD SPACE` characteristic, as remote
/// systems such as SQL Server compare `varchar` values; the others have `NO PAD`. A collation's
/// pad characteristic is part of the collation, so each has its own name.
public final class CollationRegistry
        implements CollationComparisons
{
    public static final String UNICODE_NAME = "unicode";
    public static final String UNICODE_CI_NAME = "unicode_ci";
    public static final String UCS_BASIC_PAD_NAME = "ucs_basic_pad";
    public static final String UNICODE_PAD_NAME = "unicode_pad";
    public static final String UNICODE_CI_PAD_NAME = "unicode_ci_pad";

    // the comparison of each collation other than the default, built on first use; the root
    // collations are ICU's root collation, the CLDR root order, which differs slightly from the
    // ISO/IEC 14651 common template table, at each catalog strength
    private static final Map<String, Supplier<CollationComparison>> COMPARISONS = ImmutableMap.of(
            UCS_BASIC_PAD_NAME, () -> BinaryPadSpaceComparison.BINARY_PAD_SPACE,
            UNICODE_NAME, memoize(() -> new IcuCollation(rootCollator(Collator.TERTIARY))),
            UNICODE_PAD_NAME, memoize(() -> new IcuPadSpaceCollation(rootCollator(Collator.TERTIARY))),
            UNICODE_CI_NAME, memoize(() -> new IcuCollation(rootCollator(Collator.SECONDARY))),
            UNICODE_CI_PAD_NAME, memoize(() -> new IcuPadSpaceCollation(rootCollator(Collator.SECONDARY))));

    private static final Set<String> PAD_SPACE_NAMES = ImmutableSet.of(UCS_BASIC_PAD_NAME, UNICODE_PAD_NAME, UNICODE_CI_PAD_NAME);

    private static final CollationRegistry INSTANCE = new CollationRegistry();

    /// The process-wide catalog. Collations are immutable and the catalog is fixed, so every
    /// type factory shares one instance.
    public static CollationRegistry collationRegistry()
    {
        return INSTANCE;
    }

    private CollationRegistry() {}

    /// Resolves a canonical collation name, failing with
    /// [io.trino.spi.StandardErrorCode#COLLATION_NOT_FOUND] when the name is not in the catalog.
    /// A name in SQL is an identifier, canonicalized before it is resolved.
    public Collation getCollation(String name)
    {
        return findCollation(name).orElseThrow(() -> new TrinoException(COLLATION_NOT_FOUND, "Collation not found: " + name));
    }

    /// Resolves a collation as a client spells it: its name, in any case, with surrounding
    /// white space ignored, as the `X-Trino-Collation` header and the JDBC `collation` property
    /// carry it.
    public Collation parseCollation(String value)
    {
        String name = CharMatcher.whitespace().trimFrom(value).toLowerCase(ENGLISH);
        if (name.isEmpty()) {
            throw new IllegalArgumentException("Collation is empty");
        }
        return getCollation(name);
    }

    public Optional<Collation> findCollation(String name)
    {
        if (name.equals(UCS_BASIC.name())) {
            return Optional.of(UCS_BASIC);
        }
        if (!COMPARISONS.containsKey(name)) {
            return Optional.empty();
        }
        return Optional.of(Collation.of(name));
    }

    /// The comparison a collation in the catalog names.
    ///
    /// @throws IllegalArgumentException if the collation is not in the catalog
    @Override
    public CollationComparison comparison(Collation collation)
    {
        if (collation.isDefault()) {
            return BinaryComparison.BINARY;
        }
        Supplier<CollationComparison> comparison = COMPARISONS.get(collation.name());
        if (comparison == null) {
            throw new IllegalArgumentException("Collation not found: " + collation);
        }
        return comparison.get();
    }

    /// Whether a collation in the catalog has the `PAD SPACE` characteristic: it compares the
    /// shorter of two strings as though it were extended with spaces to the length of the longer.
    /// Every other collation has the `NO PAD` characteristic.
    public boolean isPadSpace(Collation collation)
    {
        return PAD_SPACE_NAMES.contains(collation.name());
    }

    /// The names of every collation in the catalog, sorted.
    public List<String> collationNames()
    {
        return ImmutableList.<String>builder()
                .add(UCS_BASIC.name())
                .addAll(COMPARISONS.keySet())
                .build().stream()
                .sorted()
                .collect(toImmutableList());
    }

    static RuleBasedCollator rootCollator(int strength)
    {
        // getInstance can return a shared instance, so configure a private thawed copy
        RuleBasedCollator collator = (RuleBasedCollator) Collator.getInstance(ULocale.ROOT).cloneAsThawed();
        collator.setStrength(strength);
        // Spaces and punctuation are significant, so that trailing spaces are governed only by
        // whether the collation pads
        collator.setAlternateHandlingShifted(false);
        // ISO/IEC 14651 compares canonically equivalent strings as equal, which ICU does only for
        // input in FCD form unless it normalizes
        collator.setDecomposition(Collator.CANONICAL_DECOMPOSITION);
        return (RuleBasedCollator) collator.freeze();
    }
}
