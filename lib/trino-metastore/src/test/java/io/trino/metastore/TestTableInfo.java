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
package io.trino.metastore;

import io.trino.metastore.TableInfo.ExtendedRelationType;
import org.junit.jupiter.api.Test;

import static io.trino.metastore.TableInfo.ExtendedRelationType.OTHER_MATERIALIZED_VIEW;
import static io.trino.metastore.TableInfo.ExtendedRelationType.OTHER_VIEW;
import static io.trino.metastore.TableInfo.ExtendedRelationType.TABLE;
import static io.trino.metastore.TableInfo.ExtendedRelationType.TRINO_MATERIALIZED_VIEW;
import static io.trino.metastore.TableInfo.ExtendedRelationType.TRINO_VIEW;
import static io.trino.metastore.TableInfo.ICEBERG_MATERIALIZED_VIEW_COMMENT;
import static io.trino.metastore.TableInfo.PRESTO_VIEW_COMMENT;
import static org.assertj.core.api.Assertions.assertThat;

final class TestTableInfo
{
    @Test
    void testFromTableTypeAndComment()
    {
        assertThat(ExtendedRelationType.fromTableTypeAndComment("VIRTUAL_VIEW", PRESTO_VIEW_COMMENT)).isEqualTo(TRINO_VIEW);
        assertThat(ExtendedRelationType.fromTableTypeAndComment("VIRTUAL_VIEW", "presto view")).isEqualTo(TRINO_VIEW);
        assertThat(ExtendedRelationType.fromTableTypeAndComment("VIRTUAL_VIEW", "PRESTO VIEW")).isEqualTo(TRINO_VIEW);

        assertThat(ExtendedRelationType.fromTableTypeAndComment("VIRTUAL_VIEW", ICEBERG_MATERIALIZED_VIEW_COMMENT)).isEqualTo(TRINO_MATERIALIZED_VIEW);
        assertThat(ExtendedRelationType.fromTableTypeAndComment("VIRTUAL_VIEW", "presto materialized view")).isEqualTo(TRINO_MATERIALIZED_VIEW);
        assertThat(ExtendedRelationType.fromTableTypeAndComment("VIRTUAL_VIEW", "PRESTO MATERIALIZED VIEW")).isEqualTo(TRINO_MATERIALIZED_VIEW);

        assertThat(ExtendedRelationType.fromTableTypeAndComment("VIRTUAL_VIEW", null)).isEqualTo(OTHER_VIEW);
        assertThat(ExtendedRelationType.fromTableTypeAndComment("VIRTUAL_VIEW", "")).isEqualTo(OTHER_VIEW);
        assertThat(ExtendedRelationType.fromTableTypeAndComment("VIRTUAL_VIEW", "Hive view")).isEqualTo(OTHER_VIEW);

        assertThat(ExtendedRelationType.fromTableTypeAndComment("MATERIALIZED_VIEW", ICEBERG_MATERIALIZED_VIEW_COMMENT)).isEqualTo(TRINO_MATERIALIZED_VIEW);
        assertThat(ExtendedRelationType.fromTableTypeAndComment("MATERIALIZED_VIEW", "presto materialized view")).isEqualTo(TRINO_MATERIALIZED_VIEW);
        assertThat(ExtendedRelationType.fromTableTypeAndComment("MATERIALIZED_VIEW", "PRESTO MATERIALIZED VIEW")).isEqualTo(TRINO_MATERIALIZED_VIEW);
        assertThat(ExtendedRelationType.fromTableTypeAndComment("MATERIALIZED_VIEW", null)).isEqualTo(OTHER_MATERIALIZED_VIEW);
        assertThat(ExtendedRelationType.fromTableTypeAndComment("MATERIALIZED_VIEW", "Hive materialized view")).isEqualTo(OTHER_MATERIALIZED_VIEW);

        assertThat(ExtendedRelationType.fromTableTypeAndComment("MANAGED_TABLE", null)).isEqualTo(TABLE);
        assertThat(ExtendedRelationType.fromTableTypeAndComment("EXTERNAL_TABLE", PRESTO_VIEW_COMMENT)).isEqualTo(TABLE);
    }
}
