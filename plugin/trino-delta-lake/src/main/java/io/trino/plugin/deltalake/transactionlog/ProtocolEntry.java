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
package io.trino.plugin.deltalake.transactionlog;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.airlift.log.Logger;
import io.airlift.slice.SizeOf;

import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.primitives.Ints.max;
import static io.airlift.slice.SizeOf.SIZE_OF_INT;
import static io.airlift.slice.SizeOf.estimatedSizeOf;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.plugin.deltalake.DeltaLakeMetadata.CDF_SUPPORTED_WRITER_VERSION;
import static io.trino.plugin.deltalake.DeltaLakeMetadata.COLUMN_MAPPING_MODE_SUPPORTED_READER_VERSION;
import static io.trino.plugin.deltalake.DeltaLakeMetadata.COLUMN_MAPPING_MODE_SUPPORTED_WRITER_VERSION;
import static io.trino.plugin.deltalake.DeltaLakeMetadata.DELETION_VECTORS_SUPPORTED_READER_VERSION;
import static io.trino.plugin.deltalake.DeltaLakeMetadata.DELETION_VECTORS_SUPPORTED_WRITER_VERSION;
import static io.trino.plugin.deltalake.DeltaLakeMetadata.TIMESTAMP_NTZ_SUPPORTED_READER_VERSION;
import static io.trino.plugin.deltalake.DeltaLakeMetadata.TIMESTAMP_NTZ_SUPPORTED_WRITER_VERSION;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeTableFeatures.APPEND_ONLY_FEATURE_NAME;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeTableFeatures.CHANGE_DATA_FEED_FEATURE_NAME;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeTableFeatures.CHECK_CONSTRAINTS_FEATURE_NAME;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeTableFeatures.COLUMN_MAPPING_FEATURE_NAME;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeTableFeatures.DELETION_VECTORS_FEATURE_NAME;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeTableFeatures.GENERATED_COLUMNS_FEATURE_NAME;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeTableFeatures.IDENTITY_COLUMNS_FEATURE_NAME;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeTableFeatures.INVARIANTS_FEATURE_NAME;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeTableFeatures.MIN_VERSION_SUPPORTS_READER_FEATURES;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeTableFeatures.MIN_VERSION_SUPPORTS_WRITER_FEATURES;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeTableFeatures.TIMESTAMP_NTZ_FEATURE_NAME;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeTableFeatures.V2_CHECKPOINT_FEATURE_NAME;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeTableFeatures.VARIANT_TYPE_FEATURE_NAME;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeTableFeatures.VARIANT_TYPE_PREVIEW_FEATURE_NAME;
import static java.util.Objects.requireNonNull;

public record ProtocolEntry(
        int minReaderVersion,
        int minWriterVersion,
        // The delta protocol documentation mentions that readerFeatures & writerFeatures is Array[String], but their actual implementation is Set
        Optional<Set<String>> readerFeatures,
        Optional<Set<String>> writerFeatures)
{
    private static final Logger log = Logger.get(ProtocolEntry.class);
    private static final int INSTANCE_SIZE = instanceSize(ProtocolEntry.class);

    // Features implicitly supported by legacy protocol versions, which must be listed when upgrading a table to use table features.
    // https://github.com/delta-io/delta/blob/master/PROTOCOL.md#writer-version-requirements
    // https://github.com/delta-io/delta/blob/master/PROTOCOL.md#reader-version-requirements
    // Reference implementation: https://github.com/delta-io/delta/blob/master/spark/src/main/scala/org/apache/spark/sql/delta/actions/TableFeatureSupport.scala
    private static final List<LegacyFeature> LEGACY_FEATURES = ImmutableList.of(
            new LegacyFeature(APPEND_ONLY_FEATURE_NAME, OptionalInt.empty(), OptionalInt.of(2)),
            new LegacyFeature(INVARIANTS_FEATURE_NAME, OptionalInt.empty(), OptionalInt.of(2)),
            new LegacyFeature(CHECK_CONSTRAINTS_FEATURE_NAME, OptionalInt.empty(), OptionalInt.of(3)),
            new LegacyFeature(CHANGE_DATA_FEED_FEATURE_NAME, OptionalInt.empty(), OptionalInt.of(CDF_SUPPORTED_WRITER_VERSION)),
            new LegacyFeature(GENERATED_COLUMNS_FEATURE_NAME, OptionalInt.empty(), OptionalInt.of(4)),
            new LegacyFeature(COLUMN_MAPPING_FEATURE_NAME, OptionalInt.of(COLUMN_MAPPING_MODE_SUPPORTED_READER_VERSION), OptionalInt.of(COLUMN_MAPPING_MODE_SUPPORTED_WRITER_VERSION)),
            new LegacyFeature(IDENTITY_COLUMNS_FEATURE_NAME, OptionalInt.empty(), OptionalInt.of(6)));

    public ProtocolEntry
    {
        if (minReaderVersion < MIN_VERSION_SUPPORTS_READER_FEATURES && readerFeatures.isPresent()) {
            throw new IllegalArgumentException("readerFeatures must not exist when minReaderVersion is less than " + MIN_VERSION_SUPPORTS_READER_FEATURES);
        }
        // When reader version is 3, readerFeatures must exist in protocol - https://github.com/delta-io/delta/blob/master/PROTOCOL.md#table-features
        //
        // Spark done the similar logic here:
        // https://github.com/delta-io/delta/blob/f5ebfbb10bda87b6b2b7c9032e86edaf40d446bc/spark/src/main/scala/org/apache/spark/sql/delta/actions/actions.scala#L155-L157
        if (minReaderVersion >= MIN_VERSION_SUPPORTS_READER_FEATURES && readerFeatures.isEmpty()) {
            log.debug("readerFeatures must exist when minReaderVersion is greater than or equal to %s", MIN_VERSION_SUPPORTS_READER_FEATURES);
        }
        if (minWriterVersion < MIN_VERSION_SUPPORTS_WRITER_FEATURES && writerFeatures.isPresent()) {
            throw new IllegalArgumentException("writerFeatures must not exist when minWriterVersion is less than " + MIN_VERSION_SUPPORTS_WRITER_FEATURES);
        }

        // when writer version is 7, writerFeatures must exist in protocol - https://github.com/delta-io/delta/blob/master/PROTOCOL.md#table-features
        //
        // Spark done the similar logic here:
        // https://github.com/delta-io/delta/blob/f5ebfbb10bda87b6b2b7c9032e86edaf40d446bc/spark/src/main/scala/org/apache/spark/sql/delta/actions/actions.scala#L158-L160
        if (minWriterVersion >= MIN_VERSION_SUPPORTS_WRITER_FEATURES && writerFeatures.isEmpty()) {
            log.debug("writerFeatures must exist when minWriterVersion is greater than or equal to %s", MIN_VERSION_SUPPORTS_WRITER_FEATURES);
        }

        // Spark done the similar logic here:
        // https://github.com/delta-io/delta/blob/f5ebfbb10bda87b6b2b7c9032e86edaf40d446bc/spark/src/main/scala/org/apache/spark/sql/delta/actions/actions.scala#L162-L166
        if (minReaderVersion >= MIN_VERSION_SUPPORTS_READER_FEATURES && minWriterVersion < MIN_VERSION_SUPPORTS_WRITER_FEATURES) {
            log.debug("When reader is on table features, writer must be on table features too");
        }

        readerFeatures = requireNonNull(readerFeatures, "readerFeatures is null").map(ImmutableSet::copyOf);
        writerFeatures = requireNonNull(writerFeatures, "writerFeatures is null").map(ImmutableSet::copyOf);
    }

    public boolean supportsReaderFeatures()
    {
        return minReaderVersion >= MIN_VERSION_SUPPORTS_READER_FEATURES;
    }

    public boolean readerFeaturesContains(String featureName)
    {
        return readerFeatures.map(features -> features.contains(featureName)).orElse(false);
    }

    public boolean supportsWriterFeatures()
    {
        return minWriterVersion >= MIN_VERSION_SUPPORTS_WRITER_FEATURES;
    }

    public boolean writerFeaturesContains(String featureName)
    {
        return writerFeatures.map(features -> features.contains(featureName)).orElse(false);
    }

    public long getRetainedSizeInBytes()
    {
        return INSTANCE_SIZE
                + SIZE_OF_INT
                + SIZE_OF_INT
                + sizeOf(readerFeatures, features -> estimatedSizeOf(features, SizeOf::estimatedSizeOf))
                + sizeOf(writerFeatures, features -> estimatedSizeOf(features, SizeOf::estimatedSizeOf));
    }

    public static Builder builder(ProtocolEntry protocolEntry)
    {
        Builder builder = new Builder(protocolEntry.minReaderVersion, protocolEntry.minWriterVersion, protocolEntry.readerFeatures, protocolEntry.writerFeatures);
        builder.writerFeatures.addAll(impliedWriterFeatures(protocolEntry.minReaderVersion, protocolEntry.minWriterVersion));
        return builder;
    }

    public static Builder builder(int readerVersion, int writerVersion)
    {
        return new Builder(readerVersion, writerVersion, Optional.empty(), Optional.empty());
    }

    private static Set<String> impliedWriterFeatures(int readerVersion, int writerVersion)
    {
        if (writerVersion >= MIN_VERSION_SUPPORTS_WRITER_FEATURES) {
            return ImmutableSet.of();
        }

        return LEGACY_FEATURES.stream()
                .filter(feature -> feature.minWriterVersion().isPresent()
                        && writerVersion >= feature.minWriterVersion().orElseThrow()
                        && readerVersion >= feature.minReaderVersion().orElse(0))
                .map(LegacyFeature::name)
                .collect(toImmutableSet());
    }

    public static class Builder
    {
        private int readerVersion;
        private int writerVersion;
        private final Set<String> readerFeatures = new HashSet<>();
        private final Set<String> writerFeatures = new HashSet<>();

        private Builder(int readerVersion, int writerVersion, Optional<Set<String>> readerFeatures, Optional<Set<String>> writerFeatures)
        {
            this.readerVersion = readerVersion;
            this.writerVersion = writerVersion;
            requireNonNull(readerFeatures, "readerFeatures is null").ifPresent(this.readerFeatures::addAll);
            requireNonNull(writerFeatures, "writerFeatures is null").ifPresent(this.writerFeatures::addAll);
        }

        public Builder enableChangeDataFeed()
        {
            writerVersion = max(writerVersion, CDF_SUPPORTED_WRITER_VERSION);
            writerFeatures.add(CHANGE_DATA_FEED_FEATURE_NAME);
            return this;
        }

        public Builder enableColumnMapping()
        {
            readerVersion = max(readerVersion, COLUMN_MAPPING_MODE_SUPPORTED_READER_VERSION);
            writerVersion = max(writerVersion, COLUMN_MAPPING_MODE_SUPPORTED_WRITER_VERSION);
            readerFeatures.add(COLUMN_MAPPING_FEATURE_NAME);
            writerFeatures.add(COLUMN_MAPPING_FEATURE_NAME);
            return this;
        }

        public Builder enableTimestampNtz()
        {
            readerVersion = max(readerVersion, TIMESTAMP_NTZ_SUPPORTED_READER_VERSION);
            writerVersion = max(writerVersion, TIMESTAMP_NTZ_SUPPORTED_WRITER_VERSION);
            readerFeatures.add(TIMESTAMP_NTZ_FEATURE_NAME);
            writerFeatures.add(TIMESTAMP_NTZ_FEATURE_NAME);
            return this;
        }

        public Builder enableVariantType()
        {
            // The preview feature has the same specification, so like Delta Lake, keep using it for tables which already have it
            if (readerFeatures.contains(VARIANT_TYPE_PREVIEW_FEATURE_NAME) && writerFeatures.contains(VARIANT_TYPE_PREVIEW_FEATURE_NAME)) {
                return this;
            }
            readerVersion = max(readerVersion, MIN_VERSION_SUPPORTS_READER_FEATURES);
            writerVersion = max(writerVersion, MIN_VERSION_SUPPORTS_WRITER_FEATURES);
            readerFeatures.add(VARIANT_TYPE_FEATURE_NAME);
            writerFeatures.add(VARIANT_TYPE_FEATURE_NAME);
            return this;
        }

        public Builder enableDeletionVector()
        {
            readerVersion = max(readerVersion, DELETION_VECTORS_SUPPORTED_READER_VERSION);
            writerVersion = max(writerVersion, DELETION_VECTORS_SUPPORTED_WRITER_VERSION);
            readerFeatures.add(DELETION_VECTORS_FEATURE_NAME);
            writerFeatures.add(DELETION_VECTORS_FEATURE_NAME);
            return this;
        }

        public Builder enableV2Checkpoint()
        {
            // https://github.com/delta-io/delta/blob/master/PROTOCOL.md#v2-checkpoint-table-feature
            readerVersion = max(readerVersion, MIN_VERSION_SUPPORTS_READER_FEATURES);
            writerVersion = max(writerVersion, MIN_VERSION_SUPPORTS_WRITER_FEATURES);
            readerFeatures.add(V2_CHECKPOINT_FEATURE_NAME);
            writerFeatures.add(V2_CHECKPOINT_FEATURE_NAME);
            return this;
        }

        public ProtocolEntry build()
        {
            // Legacy reader-writer features in writerFeatures must also be listed in readerFeatures
            // https://github.com/delta-io/delta/blob/07119d9aa22f2e3ab60013ea0ce2538573652410/PROTOCOL.md#L961
            if (readerVersion >= MIN_VERSION_SUPPORTS_READER_FEATURES) {
                LEGACY_FEATURES.stream()
                        .filter(feature -> feature.minReaderVersion().isPresent())
                        .map(LegacyFeature::name)
                        .filter(writerFeatures::contains)
                        .forEach(readerFeatures::add);
            }

            return new ProtocolEntry(
                    readerVersion,
                    writerVersion,
                    readerVersion < MIN_VERSION_SUPPORTS_READER_FEATURES ? Optional.empty() : Optional.of(readerFeatures),
                    writerVersion < MIN_VERSION_SUPPORTS_WRITER_FEATURES ? Optional.empty() : Optional.of(writerFeatures));
        }
    }

    private record LegacyFeature(String name, OptionalInt minReaderVersion, OptionalInt minWriterVersion) {}
}
