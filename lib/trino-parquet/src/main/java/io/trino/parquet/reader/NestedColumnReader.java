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
package io.trino.parquet.reader;

import io.airlift.log.Logger;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.parquet.PrimitiveField;
import io.trino.parquet.reader.NestedLevelReader.IntegersBuffer;
import io.trino.parquet.reader.NestedLevelReader.ValueCount;
import io.trino.parquet.reader.decoders.ValueDecoder;
import io.trino.parquet.reader.decoders.ValueDecoder.LevelsDecoderProvider;
import io.trino.parquet.reader.decoders.ValueDecoder.ValueDecodersProvider;
import io.trino.parquet.reader.flat.ColumnAdapter;
import io.trino.parquet.reader.flat.DictionaryDecoder;
import io.trino.parquet.reader.flat.DictionaryDecoder.DictionaryDecoderProvider;
import io.trino.spi.block.RunLengthEncodedBlock;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkState;
import static io.trino.parquet.ParquetReaderUtils.castToByte;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.isSet;
import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.block.Bitmap.wordsForBits;

/**
 * This class works similarly to FlatColumnReader. The difference is that the resulting number
 * of values might (and usually is) different from the number of chunks. Therefore the output buffers
 * are dynamically sized and some repetition/definition levels logic is added.
 * This reader is universal i.e. it will properly read flat data, yet flat readers are preferred
 * due to better performance.
 *
 * @see NestedLevelReader for a worked example of reading repetition and definition levels
 */
public class NestedColumnReader<BufferType>
        extends AbstractColumnReader<BufferType>
{
    private static final Logger log = Logger.get(NestedColumnReader.class);

    private final NestedLevelReader levelReader;
    private ValueDecoder<BufferType> valueDecoder;

    public NestedColumnReader(
            PrimitiveField field,
            ValueDecodersProvider<BufferType> decodersProvider,
            LevelsDecoderProvider levelsDecoderProvider,
            DictionaryDecoderProvider<BufferType> dictionaryDecoderProvider,
            ColumnAdapter<BufferType> columnAdapter,
            LocalMemoryContext memoryContext)
    {
        super(field, decodersProvider, dictionaryDecoderProvider, columnAdapter);
        this.levelReader = new NestedLevelReader(
                field.getDescriptor(),
                field.getDefinitionLevel(),
                field.getRepetitionLevel(),
                levelsDecoderProvider,
                memoryContext,
                true);
    }

    @Override
    public void setPageReader(PageReader pageReader, Optional<FilteredRowRanges> rowRanges)
    {
        super.setPageReader(pageReader, rowRanges);
        levelReader.setPageReader(pageReader, this.rowRanges);
    }

    @Override
    public boolean hasPageReader()
    {
        return levelReader.hasPageReader();
    }

    @Override
    public int getDataPageReadCount()
    {
        return levelReader.getDataPageReadCount();
    }

    @Override
    protected boolean isNonNull()
    {
        return field.isRequired();
    }

    private boolean hasRepetitionLevels()
    {
        return levelReader.hasRepetitionLevels();
    }

    @Override
    public ColumnChunk readPrimitive()
    {
        levelReader.seek(this::readNextPage, this::skipValues, dictionarySizeInBytes());
        ColumnChunk columnChunk;
        if (isNonNull()) {
            columnChunk = readNonNull();
        }
        else {
            columnChunk = readNullable();
        }

        levelReader.finishRead();
        levelReader.updateMemoryUsage(dictionarySizeInBytes());
        return columnChunk;
    }

    @Override
    public void prepareNextRead(int batchSize)
    {
        levelReader.prepareNextRead(batchSize);
    }

    private ColumnChunk readNullable()
    {
        int remainingInBatch = levelReader.getNextBatchSize();
        log.debug("readNullable field %s, nextBatchSize %d", field, remainingInBatch);
        NullableValuesBuffer<BufferType> data = createNullableValuesBuffer();
        ValidityBuffer valueIsValid = new ValidityBuffer();
        IntegersBuffer outputRepetitionLevels = new IntegersBuffer();
        IntegersBuffer outputDefinitionLevels = new IntegersBuffer();

        while (remainingInBatch > 0) {
            if (levelReader.getRemainingPageValueCount() == 0) {
                if (!readNextPage()) {
                    if (levelReader.isPageLastRowUnfinished() && remainingInBatch == 1) {
                        break; // No more data so the last row is closed
                    }
                    throwEndOfBatchException(remainingInBatch);
                }

                if (levelReader.isPageLastRowUnfinished()) {
                    int pageIndex = levelReader.readUnfinishedRow();
                    if (levelReader.isPageLastRowSkipped()) {
                        levelReader.consumePageValues(pageIndex);
                        skipValues(pageIndex);
                    }
                    else {
                        if (pageIndex > 0) {
                            int[] definitionLevels = new int[pageIndex];
                            int existingValueCount = readDefinitionLevels(outputDefinitionLevels, definitionLevels);
                            readNullableValues(data, valueIsValid, outputRepetitionLevels, 0, pageIndex, definitionLevels, existingValueCount);
                        }
                        if (pageIndex == levelReader.getPageValueCount()) { // Current row spans more than two Parquet pages
                            checkState(levelReader.isPageLastRowUnfinished(), "pageLastRowUnfinished not set when run out of values to read");
                            continue;
                        }
                        remainingInBatch--;
                    }
                }
            }

            if (levelReader.skip(this::skipValues)) {
                continue;
            }
            ValueCount valueCount = levelReader.nextBatchPositions(remainingInBatch);
            int pageValuesIndex = levelReader.getPageValuesIndex();

            int[] definitionLevels = new int[valueCount.values()];
            int existingValueCount = readDefinitionLevels(outputDefinitionLevels, definitionLevels);
            readNullableValues(data, valueIsValid, outputRepetitionLevels, pageValuesIndex, valueCount.values(), definitionLevels, existingValueCount);

            remainingInBatch -= valueCount.rows();
        }

        int[] definitionLevels = outputDefinitionLevels.getMergedBuffer();
        int[] repetitionLevels = hasRepetitionLevels() ? outputRepetitionLevels.getMergedBuffer() : new int[definitionLevels.length];
        return data.createNullableBlock(valueIsValid, definitionLevels, repetitionLevels);
    }

    private ColumnChunk readNonNull()
    {
        int remainingInBatch = levelReader.getNextBatchSize();
        log.debug("readNonNull field %s, nextBatchSize %d", field, remainingInBatch);
        NonNullValuesBuffer<BufferType> data = createNonNullValuesBuffer();
        IntegersBuffer outputRepetitionLevels = new IntegersBuffer();
        IntegersBuffer outputDefinitionLevels = new IntegersBuffer();
        while (remainingInBatch > 0) {
            if (levelReader.getRemainingPageValueCount() == 0) {
                if (!readNextPage()) {
                    if (levelReader.isPageLastRowUnfinished() && remainingInBatch == 1) {
                        break; // No more data so the last row is closed
                    }
                    throwEndOfBatchException(remainingInBatch);
                }

                if (levelReader.isPageLastRowUnfinished()) {
                    int pageIndex = levelReader.readUnfinishedRow();
                    if (levelReader.isPageLastRowSkipped()) {
                        levelReader.consumePageValues(pageIndex);
                        skipValues(pageIndex);
                        if (pageIndex == levelReader.getPageValueCount()) { // Current row spans more than two Parquet pages
                            continue;
                        }
                    }
                    else {
                        if (pageIndex > 0) {
                            readNonNullValues(data, outputRepetitionLevels, outputDefinitionLevels, 0, pageIndex);
                        }
                        if (pageIndex == levelReader.getPageValueCount()) { // Current row spans more than two Parquet pages
                            continue;
                        }
                        remainingInBatch--;
                    }
                }
            }

            if (levelReader.skip(this::skipValues)) {
                continue;
            }
            ValueCount valueCount = levelReader.nextBatchPositions(remainingInBatch);
            int pageValuesIndex = levelReader.getPageValuesIndex();
            readNonNullValues(data, outputRepetitionLevels, outputDefinitionLevels, pageValuesIndex, valueCount.values());

            remainingInBatch -= valueCount.rows();
        }

        int[] definitionLevels = outputDefinitionLevels.getMergedBuffer();
        int[] repetitionLevels = hasRepetitionLevels() ? outputRepetitionLevels.getMergedBuffer() : new int[definitionLevels.length];
        return data.createNonNullBlock(definitionLevels, repetitionLevels);
    }

    private int readDefinitionLevels(IntegersBuffer outputDefinitionLevels, int[] definitionLevels)
    {
        levelReader.readDefinitionLevels(definitionLevels, 0, definitionLevels.length);
        outputDefinitionLevels.add(definitionLevels);
        return countExistingValues(field.getDefinitionLevel() - 1, definitionLevels);
    }

    private void readNullableValues(
            NullableValuesBuffer<BufferType> data,
            ValidityBuffer valueIsValid,
            IntegersBuffer outputRepetitionLevels,
            int pageValuesIndex,
            int valueCount,
            int[] definitionLevels,
            int existingValueCount)
    {
        long[] valueIsValidChunk;
        int nonNullCount;
        if (levelReader.isPageAllValuesDefined()) {
            valueIsValidChunk = allocateWords(existingValueCount, true);
            nonNullCount = existingValueCount;
        }
        else {
            valueIsValidChunk = new long[wordsForBits(existingValueCount)];
            nonNullCount = getValidities(definitionLevels, field.getDefinitionLevel(), valueIsValidChunk);
        }
        valueIsValid.add(valueIsValidChunk, existingValueCount);
        checkState(
                nonNullCount <= existingValueCount,
                "nonNullCount %s cannot be greater than existingValueCount %s, field %s",
                nonNullCount,
                existingValueCount,
                field);

        levelReader.addRepetitionLevels(outputRepetitionLevels, pageValuesIndex, valueCount);

        data.readNullableValues(valueDecoder, valueIsValidChunk, nonNullCount, existingValueCount);
        levelReader.consumePageValues(valueCount);
    }

    private void readNonNullValues(NonNullValuesBuffer<BufferType> data, IntegersBuffer outputRepetitionLevels, IntegersBuffer outputDefinitionLevels, int pageValuesIndex, int valueCount)
    {
        int[] definitionLevels = new int[valueCount];
        levelReader.readDefinitionLevels(definitionLevels, 0, definitionLevels.length);
        int existingValueCount = countExistingValues(field.getDefinitionLevel(), definitionLevels);

        levelReader.addRepetitionLevels(outputRepetitionLevels, pageValuesIndex, valueCount);
        outputDefinitionLevels.add(definitionLevels);

        if (existingValueCount > 0) {
            data.readNonNullValues(valueDecoder, existingValueCount);
        }
        levelReader.consumePageValues(valueCount);
    }

    private int getValidities(int[] definitionLevels, int maxDefinitionLevel, long[] localValueIsValid)
    {
        // Value is null if its definition level is equal to (max def level - 1)
        int outputIndex = 0;
        int nonNullCount = 0;
        for (int definitionLevel : definitionLevels) {
            boolean isValueNull = definitionLevel == maxDefinitionLevel - 1;
            boolean isValueNonNull = definitionLevel == maxDefinitionLevel;
            if (isValueNonNull) {
                set(localValueIsValid, 0, outputIndex);
            }
            outputIndex += castToByte(isValueNull | isValueNonNull);
            nonNullCount += castToByte(isValueNonNull);
        }
        return nonNullCount;
    }

    private int countExistingValues(int minDefinitionLevel, int[] definitionLevels)
    {
        if (levelReader.isPageAllValuesDefined()) {
            return definitionLevels.length;
        }
        int valueCount = 0;
        for (int definitionLevel : definitionLevels) {
            valueCount += castToByte(definitionLevel >= minDefinitionLevel);
        }
        return valueCount;
    }

    private void skipValues(int valueCount)
    {
        if (levelReader.isPageAllValuesDefined()) {
            levelReader.skipDefinitionLevels(valueCount);
            valueDecoder.skip(valueCount);
            return;
        }
        int[] definitionLevels = new int[valueCount];
        levelReader.readDefinitionLevels(definitionLevels, 0, valueCount);
        valueDecoder.skip(countExistingValues(field.getDefinitionLevel(), definitionLevels));
    }

    private boolean readNextPage()
    {
        return levelReader.readNextPage(
                this::dictionarySizeInBytes,
                (encoding, valueBuffer) -> valueDecoder = createValueDecoder(decodersProvider, encoding, valueBuffer));
    }

    private long dictionarySizeInBytes()
    {
        return dictionaryDecoder == null ? 0 : dictionaryDecoder.getRetainedSizeInBytes();
    }

    /**
     * The reader will attempt to produce dictionary Trino pages using shared dictionary.
     * In case of data not being dictionary-encoded it falls back to normal decoding.
     */
    private NonNullValuesBuffer<BufferType> createNonNullValuesBuffer()
    {
        if (produceDictionaryBlock()) {
            return new DictionaryValuesBuffer<>(field, dictionaryDecoder);
        }
        return new DataValuesBuffer<>(field, columnAdapter);
    }

    private NullableValuesBuffer<BufferType> createNullableValuesBuffer()
    {
        if (produceDictionaryBlock()) {
            return new DictionaryValuesBuffer<>(field, dictionaryDecoder);
        }
        return new DataValuesBuffer<>(field, columnAdapter);
    }

    private interface NonNullValuesBuffer<T>
    {
        void readNonNullValues(ValueDecoder<T> valueDecoder, int existingValueCount);

        ColumnChunk createNonNullBlock(int[] definitions, int[] repetitions);
    }

    private interface NullableValuesBuffer<T>
    {
        void readNullableValues(ValueDecoder<T> valueDecoder, long[] valueIsValid, int nonNullCount, int existingValueCount);

        ColumnChunk createNullableBlock(ValidityBuffer valueIsValid, int[] definitions, int[] repetitions);
    }

    private static final class DataValuesBuffer<T>
            implements NonNullValuesBuffer<T>, NullableValuesBuffer<T>
    {
        private final PrimitiveField field;
        private final ColumnAdapter<T> columnAdapter;
        private final List<T> valueBuffers = new ArrayList<>();
        private int totalExistingValueCount;
        private int totalNonNullsCount;

        private DataValuesBuffer(PrimitiveField field, ColumnAdapter<T> columnAdapter)
        {
            this.field = field;
            this.columnAdapter = columnAdapter;
        }

        @Override
        public void readNonNullValues(ValueDecoder<T> valueDecoder, int existingValueCount)
        {
            T valueBuffer = columnAdapter.createBuffer(existingValueCount);
            valueDecoder.read(valueBuffer, 0, existingValueCount);
            valueBuffers.add(valueBuffer);
            totalNonNullsCount += existingValueCount;
            totalExistingValueCount += existingValueCount;
        }

        @Override
        public void readNullableValues(ValueDecoder<T> valueDecoder, long[] valueIsValid, int nonNullCount, int existingValueCount)
        {
            // No nulls
            if (nonNullCount > 0 && nonNullCount == existingValueCount) {
                readNonNullValues(valueDecoder, existingValueCount);
                return;
            }

            T outBuffer = columnAdapter.createBuffer(existingValueCount);
            // With only nulls there is nothing to read
            if (nonNullCount > 0) {
                if (valueDecoder instanceof DictionaryDecoder<T> dictionaryDecoder) {
                    dictionaryDecoder.readNullable(outBuffer, valueIsValid, 0, nonNullCount, existingValueCount);
                }
                else {
                    // Read data values to a temporary array and unpack the nulls to the actual destination
                    T tmpBuffer = columnAdapter.createTemporaryBuffer(0, nonNullCount, outBuffer);
                    valueDecoder.read(tmpBuffer, 0, nonNullCount);
                    columnAdapter.unpackNullValues(tmpBuffer, outBuffer, valueIsValid, 0, nonNullCount, existingValueCount);
                }
            }
            valueBuffers.add(outBuffer);
            totalNonNullsCount += nonNullCount;
            totalExistingValueCount += existingValueCount;
        }

        @Override
        public ColumnChunk createNonNullBlock(int[] definitions, int[] repetitions)
        {
            checkState(
                    totalNonNullsCount == totalExistingValueCount,
                    "totalNonNullsCount %s should be equal to totalExistingValueCount %s when creating non-null block",
                    totalNonNullsCount,
                    totalExistingValueCount);
            log.debug("DataValuesBuffer createNonNullBlock field %s, totalNonNullsCount %d, totalExistingValueCount %d", field, totalNonNullsCount, totalExistingValueCount);
            return new ColumnChunk(columnAdapter.createNonNullBlock(getMergedValues()), definitions, repetitions);
        }

        @Override
        public ColumnChunk createNullableBlock(ValidityBuffer valueIsValid, int[] definitions, int[] repetitions)
        {
            log.debug("DataValuesBuffer createNullableBlock field %s, totalNonNullsCount %d, totalExistingValueCount %d", field, totalNonNullsCount, totalExistingValueCount);
            if (totalNonNullsCount == 0) {
                return new ColumnChunk(RunLengthEncodedBlock.create(field.getType(), null, totalExistingValueCount), definitions, repetitions);
            }
            if (totalNonNullsCount == totalExistingValueCount) {
                return new ColumnChunk(columnAdapter.createNonNullBlock(getMergedValues()), definitions, repetitions);
            }
            return new ColumnChunk(columnAdapter.createNullableBlock(valueIsValid.getMergedBuffer(), getMergedValues()), definitions, repetitions);
        }

        private T getMergedValues()
        {
            if (valueBuffers.size() == 1) {
                return valueBuffers.get(0);
            }
            return columnAdapter.merge(valueBuffers);
        }
    }

    private static final class DictionaryValuesBuffer<T>
            implements NonNullValuesBuffer<T>, NullableValuesBuffer<T>
    {
        private final PrimitiveField field;
        private final DictionaryDecoder<T> dictionaryDecoder;
        private final IntegersBuffer ids;
        private int totalExistingValueCount;
        private int totalNonNullsCount;

        private DictionaryValuesBuffer(PrimitiveField field, DictionaryDecoder<T> dictionaryDecoder)
        {
            this.ids = new IntegersBuffer();
            this.field = field;
            this.dictionaryDecoder = dictionaryDecoder;
        }

        @Override
        public void readNonNullValues(ValueDecoder<T> valueDecoder, int existingValueCount)
        {
            int[] positionsBuffer = new int[existingValueCount];
            dictionaryDecoder.readDictionaryIds(positionsBuffer, 0, existingValueCount);
            ids.add(positionsBuffer);
            totalNonNullsCount += existingValueCount;
            totalExistingValueCount += existingValueCount;
        }

        @Override
        public void readNullableValues(ValueDecoder<T> valueDecoder, long[] valueIsValid, int nonNullCount, int existingValueCount)
        {
            // No nulls
            if (nonNullCount > 0 && nonNullCount == existingValueCount) {
                readNonNullValues(valueDecoder, existingValueCount);
                return;
            }

            // Parquet dictionary encodes only non-null values
            // Dictionary size is used as the id to denote nulls for Trino dictionary block
            if (nonNullCount == 0) {
                // Only nulls were encountered in existingValueCount, add empty values for nulls
                int[] dummy = new int[existingValueCount];
                Arrays.fill(dummy, dictionaryDecoder.getDictionarySize());
                ids.add(dummy);
            }
            else {
                int[] positionsBuffer = new int[existingValueCount];
                dictionaryDecoder.readNullableDictionaryIds(positionsBuffer, valueIsValid, 0, nonNullCount, existingValueCount);
                ids.add(positionsBuffer);
            }
            totalNonNullsCount += nonNullCount;
            totalExistingValueCount += existingValueCount;
        }

        @Override
        public ColumnChunk createNonNullBlock(int[] definitions, int[] repetitions)
        {
            // This will return a nullable dictionary even if we are returning a batch of non-null values
            // for a nullable column. We avoid creating a new non-nullable dictionary to allow the engine
            // to optimize for the unchanged dictionary case.
            checkState(
                    totalNonNullsCount == totalExistingValueCount,
                    "totalNonNullsCount %s should be equal to totalExistingValueCount %s when creating non-null block",
                    totalNonNullsCount,
                    totalExistingValueCount);
            log.debug("DictionaryValuesBuffer createNonNullBlock field %s, totalNonNullsCount %d, totalExistingValueCount %d", field, totalNonNullsCount, totalExistingValueCount);
            return createDictionaryBlock(ids.getMergedBuffer(), dictionaryDecoder.getDictionaryBlock(), definitions, repetitions);
        }

        @Override
        public ColumnChunk createNullableBlock(ValidityBuffer valueIsValid, int[] definitions, int[] repetitions)
        {
            log.debug("DictionaryValuesBuffer createNullableBlock field %s, totalNonNullsCount %d, totalExistingValueCount %d", field, totalNonNullsCount, totalExistingValueCount);
            if (totalNonNullsCount == 0) {
                return new ColumnChunk(RunLengthEncodedBlock.create(field.getType(), null, totalExistingValueCount), definitions, repetitions);
            }
            return createDictionaryBlock(ids.getMergedBuffer(), dictionaryDecoder.getDictionaryBlock(), definitions, repetitions);
        }
    }

    private static class ValidityBuffer
    {
        private final List<ValidityChunk> buffers = new ArrayList<>();
        private int bitCount;

        private void add(long[] buffer, int chunkBitCount)
        {
            buffers.add(new ValidityChunk(buffer, chunkBitCount));
            bitCount += chunkBitCount;
        }

        private long[] getMergedBuffer()
        {
            if (buffers.size() == 1) {
                return buffers.get(0).bitmap();
            }
            long[] merged = new long[wordsForBits(bitCount)];
            int offset = 0;
            for (ValidityChunk buffer : buffers) {
                for (int position = 0; position < buffer.bitCount(); position++) {
                    if (isSet(buffer.bitmap(), 0, position)) {
                        set(merged, 0, offset + position);
                    }
                }
                offset += buffer.bitCount();
            }
            return merged;
        }
    }

    private record ValidityChunk(long[] bitmap, int bitCount) {}
}
