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
package io.trino.parquet.metadata;

import com.google.common.collect.ImmutableList;
import io.trino.parquet.ParquetDataSourceId;
import io.trino.parquet.ParquetMetadataConverter;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.format.ColumnChunk;
import org.apache.parquet.format.ColumnMetaData;
import org.apache.parquet.format.ColumnOrder;
import org.apache.parquet.format.CompressionCodec;
import org.apache.parquet.format.Encoding;
import org.apache.parquet.format.FieldRepetitionType;
import org.apache.parquet.format.FileMetaData;
import org.apache.parquet.format.RowGroup;
import org.apache.parquet.format.SchemaElement;
import org.apache.parquet.format.Type;
import org.apache.parquet.format.TypeDefinedOrder;
import org.apache.parquet.schema.ColumnOrder.ColumnOrderName;
import org.apache.parquet.schema.PrimitiveType;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import static io.trino.parquet.ParquetMetadataConverter.isMinMaxStatsSupported;
import static org.assertj.core.api.Assertions.assertThat;

class TestParquetMetadata
{
    @Test
    void testUnknownColumnOrderDisablesMinMaxStatistics()
            throws Exception
    {
        // An empty ColumnOrder union is what Thrift reads for an order added to parquet.thrift after this reader was built
        FileMetaData fileMetaData = new FileMetaData(
                1,
                ImmutableList.of(
                        new SchemaElement("schema").setNum_children(2),
                        new SchemaElement("known").setType(Type.INT32).setRepetition_type(FieldRepetitionType.OPTIONAL),
                        new SchemaElement("unknown").setType(Type.INT32).setRepetition_type(FieldRepetitionType.OPTIONAL)),
                1,
                ImmutableList.of(new RowGroup(ImmutableList.of(columnChunk("known", 4), columnChunk("unknown", 104)), 200, 1)));
        fileMetaData.setColumn_orders(ImmutableList.of(ColumnOrder.TYPE_ORDER(new TypeDefinedOrder()), new ColumnOrder()));

        ParquetMetadata metadata = new ParquetMetadata(fileMetaData, new ParquetDataSourceId("test"), Optional.empty());

        List<PrimitiveType> schemaTypes = metadata.getFileMetaData().getSchema().getColumns().stream()
                .map(ColumnDescriptor::getPrimitiveType)
                .toList();
        assertThat(schemaTypes).extracting(type -> type.columnOrder().getColumnOrderName())
                .containsExactly(ColumnOrderName.TYPE_DEFINED_ORDER, ColumnOrderName.UNDEFINED);
        assertThat(schemaTypes).extracting(ParquetMetadataConverter::isMinMaxStatsSupported)
                .containsExactly(true, false);

        List<ColumnChunkMetadata> columns = metadata.getBlocks().getFirst().columns();
        assertThat(columns).extracting(column -> isMinMaxStatsSupported(column.getPrimitiveType()))
                .containsExactly(true, false);
    }

    private static ColumnChunk columnChunk(String name, long offset)
    {
        ColumnChunk columnChunk = new ColumnChunk(offset);
        columnChunk.setMeta_data(new ColumnMetaData(
                Type.INT32,
                ImmutableList.of(Encoding.PLAIN),
                ImmutableList.of(name),
                CompressionCodec.UNCOMPRESSED,
                1,
                100,
                100,
                offset));
        return columnChunk;
    }
}
