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
package io.trino.tests.product.postgresql;

import io.trino.testing.containers.environment.ProductTest;
import io.trino.testing.containers.environment.RequiresEnvironment;
import io.trino.testing.containers.environment.TpchTableResults;
import io.trino.tests.product.TestGroup;
import org.junit.jupiter.api.Test;

import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Smoke tests for PostgreSQL and PostGIS/geospatial integration.
 */
@ProductTest
@RequiresEnvironment(PostgresqlBasicEnvironment.class)
@TestGroup.Postgresql
@TestGroup.ProfileSpecificTests
class TestPostgresqlSqlTests
{
    @Test
    void testCreateTableAsSelect(PostgresqlBasicEnvironment env)
    {
        env.executeTrinoUpdate("DROP TABLE IF EXISTS postgresql.public.nation");
        int count = env.executeTrinoUpdate("CREATE TABLE postgresql.public.nation AS SELECT * FROM tpch.tiny.nation");
        try {
            assertThat(count).isEqualTo(TpchTableResults.NATION_ROW_COUNT);
            assertThat(env.executeTrino("SELECT * FROM postgresql.public.nation"))
                    .containsOnly(TpchTableResults.NATION_ROWS);
        }
        finally {
            env.executeTrinoUpdate("DROP TABLE IF EXISTS postgresql.public.nation");
        }
    }

    @Test
    void testGeometryType(PostgresqlBasicEnvironment env)
    {
        env.executePostgresqlUpdate("DROP TABLE IF EXISTS public.areas");
        env.executeTrinoUpdate("CREATE TABLE postgresql.public.areas AS SELECT ST_GeometryFromText('POINT (3 4)') AS geom");
        try {
            assertThat(env.executePostgresql("SELECT ST_AsText(geom) FROM public.areas"))
                    .containsOnly(row("POINT(3 4)"));
            assertThat(env.executeTrino("SELECT ST_AsText(geom) FROM postgresql.public.areas"))
                    .containsOnly(row("POINT (3 4)"));
        }
        finally {
            env.executePostgresqlUpdate("DROP TABLE IF EXISTS public.areas");
        }
    }
}
