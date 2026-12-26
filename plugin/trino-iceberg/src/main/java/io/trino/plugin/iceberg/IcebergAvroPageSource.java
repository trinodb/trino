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
package io.trino.plugin.iceberg;

import com.google.common.collect.ImmutableList;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.Type;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.Schema;
import org.apache.iceberg.avro.Avro;
import org.apache.iceberg.avro.AvroIterable;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.avro.PlannedDataReader;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.mapping.NameMapping;
import org.apache.iceberg.types.Types;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.plugin.iceberg.IcebergAvroDataConversion.serializeToTrinoBlock;
import static io.trino.spi.type.BigintType.BIGINT;
import static java.util.Objects.requireNonNull;
import static org.apache.iceberg.MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER;
import static org.apache.iceberg.MetadataColumns.ROW_ID;
import static org.apache.iceberg.MetadataColumns.ROW_POSITION;

public class IcebergAvroPageSource
        implements ConnectorPageSource
{
    private static final Set<String> ROW_LINEAGE_COLUMN_NAMES = Set.of(
            ROW_ID.name(),
            LAST_UPDATED_SEQUENCE_NUMBER.name());

    private final CloseableIterator<Record> recordIterator;

    private final List<String> columnNames;
    private final List<Type> columnTypes;
    private final Map<String, org.apache.iceberg.types.Type> icebergTypes;
    private final boolean appendRowNumberColumn;
    private final int rowPositionIndex;
    private final PageBuilder pageBuilder;
    private final MemoryContext memoryContext;

    private long readBytes;
    private long readTimeNanos;

    public IcebergAvroPageSource(
            InputFile file,
            long start,
            long length,
            Schema fileSchema,
            Optional<NameMapping> nameMapping,
            Set<String> fileFieldNames,
            List<String> columnNames,
            List<Type> columnTypes,
            boolean appendRowNumberColumn,
            OptionalLong fileFirstRowId,
            OptionalLong dataSequenceNumber,
            MemoryContext memoryContext)
    {
        this.columnNames = ImmutableList.copyOf(requireNonNull(columnNames, "columnNames is null"));
        this.columnTypes = ImmutableList.copyOf(requireNonNull(columnTypes, "columnTypes is null"));
        this.appendRowNumberColumn = appendRowNumberColumn;
        this.memoryContext = requireNonNull(memoryContext, "memoryContext is null");
        checkArgument(
                columnNames.size() == columnTypes.size(),
                "names and types must correspond one-to-one-to-one");

        // Build idToConstant map for row lineage columns so PlannedDataReader can properly
        // skip these fields when they exist in the file but are not being projected
        Map<Integer, Object> idToConstant = new HashMap<>();
        if (fileFirstRowId.isPresent()) {
            idToConstant.put(ROW_ID.fieldId(), fileFirstRowId.orElseThrow());
            idToConstant.put(LAST_UPDATED_SEQUENCE_NUMBER.fieldId(), dataSequenceNumber.orElseThrow(() ->
                    new IllegalArgumentException("dataSequenceNumber is required when fileFirstRowId is present")));
        }

        // Metadata row-lineage columns are not part of table schema JSON, but can be physically present in v3 files.
        Schema schemaForProjection = columnNames.stream().anyMatch(ROW_LINEAGE_COLUMN_NAMES::contains)
                ? MetadataColumns.schemaWithRowLineage(fileSchema)
                : fileSchema;
        // The column orders in the generated schema might be different from the original order
        Schema dataSchema = schemaForProjection.select(columnNames);
        // The reader gives the position of the row in the file, even when the split does not start at the beginning of the file
        Schema readSchema = appendRowNumberColumn ? withRowPosition(dataSchema, fileFieldNames) : dataSchema;
        rowPositionIndex = dataSchema.columns().size();
        Avro.ReadBuilder builder = Avro.read(file)
                .project(readSchema)
                .createReaderFunc(_ -> PlannedDataReader.create(readSchema, idToConstant));
        // Without a split, the reader starts at row position 0 and does not scan for it
        if (start != 0 || length != file.getLength()) {
            builder.split(start, length);
        }
        nameMapping.ifPresent(builder::withNameMapping);
        AvroIterable<Record> avroReader = builder.build();
        icebergTypes = dataSchema.columns().stream()
                .collect(toImmutableMap(Types.NestedField::name, Types.NestedField::type));
        pageBuilder = new PageBuilder(appendRowNumberColumn ? ImmutableList.<Type>builder().addAll(columnTypes).add(BIGINT).build() : columnTypes);
        recordIterator = avroReader.iterator();
    }

    @Override
    public long getCompletedBytes()
    {
        return readBytes;
    }

    @Override
    public long getReadTimeNanos()
    {
        return readTimeNanos;
    }

    @Override
    public boolean isFinished()
    {
        return !recordIterator.hasNext();
    }

    @Override
    public SourcePage getNextSourcePage()
    {
        if (!recordIterator.hasNext()) {
            return null;
        }
        long start = System.nanoTime();

        pageBuilder.reset();

        while (!pageBuilder.isFull() && recordIterator.hasNext()) {
            pageBuilder.declarePosition();
            Record record = recordIterator.next();
            for (int channel = 0; channel < columnTypes.size(); channel++) {
                String name = columnNames.get(channel);
                serializeToTrinoBlock(columnTypes.get(channel), icebergTypes.get(name), pageBuilder.getBlockBuilder(channel), record.getField(name));
            }
            if (appendRowNumberColumn) {
                BIGINT.writeLong(pageBuilder.getBlockBuilder(columnTypes.size()), record.get(rowPositionIndex, Long.class));
            }
        }

        Page page = pageBuilder.build();
        // The page builder retains the blocks of the page until it is reset for the next page
        memoryContext.setBytes(pageBuilder.getRetainedSizeInBytes());
        readBytes += page.getSizeInBytes();
        readTimeNanos += System.nanoTime() - start;

        return SourcePage.create(page);
    }

    @Override
    public void close()
    {
        try {
            recordIterator.close();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        memoryContext.setBytes(0);
    }

    private static Schema withRowPosition(Schema schema, Set<String> fileFieldNames)
    {
        // The name must differ from the projected columns, and from the file fields,
        // which the reader matches by name in a file without field IDs
        String name = ROW_POSITION.name();
        while (schema.findField(name) != null || fileFieldNames.contains(name)) {
            name = "_" + name;
        }
        return new Schema(ImmutableList.<Types.NestedField>builder()
                .addAll(schema.columns())
                .add(Types.NestedField.required(ROW_POSITION.fieldId(), name, ROW_POSITION.type()))
                .build());
    }
}
