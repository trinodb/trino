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
package io.trino.operator.scalar;

import com.google.common.collect.ImmutableMap;
import io.airlift.slice.Slice;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.scalar.PartialEvaluationAssertions.Typed;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.type.Type;
import io.trino.sql.gen.PageFunctionCompiler;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.optimizer.IrExpressionOptimizer;
import io.trino.sql.planner.Symbol;
import io.trino.sql.query.QueryAssertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.operator.scalar.PartialEvaluationAssertions.project;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.TestingSymbolAllocator.emptySymbolAllocator;
import static io.trino.testing.TestingSession.testSession;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.type.IpAddressOperators.castFromVarcharToIpAddress;
import static io.trino.type.IpAddressType.IPADDRESS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestIpAddressFunctions
{
    private QueryAssertions assertions;

    @BeforeAll
    public void init()
    {
        assertions = new QueryAssertions();
    }

    @AfterAll
    public void teardown()
    {
        assertions.close();
        assertions = null;
    }

    @Test
    public void testIpAddressContains()
    {
        // Class A (prefix length is between 1 and 8)
        assertThat(assertions.function("contains", "'0.0.0.0/0'", "IPADDRESS '0.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.0.0.0/0'", "IPADDRESS '255.255.255.255'"))
                .isEqualTo(true);

        assertThat(assertions.function("contains", "'0.0.0.0/1'", "IPADDRESS '0.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'128.0.0.0/1'", "IPADDRESS '128.0.0.0'"))
                .isEqualTo(true);

        assertThat(assertions.function("contains", "'0.0.0.0/2'", "IPADDRESS '0.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'64.0.0.0/2'", "IPADDRESS '64.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'128.0.0.0/2'", "IPADDRESS '128.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'192.0.0.0/2'", "IPADDRESS '192.0.0.0'"))
                .isEqualTo(true);

        assertThat(assertions.function("contains", "'0.0.0.0/3'", "IPADDRESS '0.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'32.0.0.0/3'", "IPADDRESS '32.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'224.0.0.0/3'", "IPADDRESS '224.0.0.0'"))
                .isEqualTo(true);

        assertThat(assertions.function("contains", "'0.0.0.0/4'", "IPADDRESS '0.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'16.0.0.0/4'", "IPADDRESS '16.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'240.0.0.0/4'", "IPADDRESS '240.0.0.0'"))
                .isEqualTo(true);

        assertThat(assertions.function("contains", "'0.0.0.0/5'", "IPADDRESS '0.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'8.0.0.0/5'", "IPADDRESS '8.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'248.0.0.0/5'", "IPADDRESS '248.0.0.0'"))
                .isEqualTo(true);

        assertThat(assertions.function("contains", "'0.0.0.0/6'", "IPADDRESS '0.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'4.0.0.0/6'", "IPADDRESS '4.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'252.0.0.0/6'", "IPADDRESS '252.0.0.0'"))
                .isEqualTo(true);

        assertThat(assertions.function("contains", "'0.0.0.0/7'", "IPADDRESS '0.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'2.0.0.0/7'", "IPADDRESS '2.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'254.0.0.0/7'", "IPADDRESS '254.0.0.0'"))
                .isEqualTo(true);

        assertThat(assertions.function("contains", "'0.0.0.0/8'", "IPADDRESS '0.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'255.0.0.0/8'", "IPADDRESS '255.0.0.0'"))
                .isEqualTo(true);

        // Class B (prefix length is between 9 and 16)
        assertThat(assertions.function("contains", "'0.0.0.0/9'", "IPADDRESS '0.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.128.0.0/9'", "IPADDRESS '0.128.0.0'"))
                .isEqualTo(true);

        assertThat(assertions.function("contains", "'0.0.0.0/10'", "IPADDRESS '0.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.64.0.0/10'", "IPADDRESS '0.64.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.128.0.0/10'", "IPADDRESS '0.128.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.192.0.0/10'", "IPADDRESS '0.192.0.0'"))
                .isEqualTo(true);

        assertThat(assertions.function("contains", "'0.0.0.0/11'", "IPADDRESS '0.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.32.0.0/11'", "IPADDRESS '0.32.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.224.0.0/11'", "IPADDRESS '0.224.0.0'"))
                .isEqualTo(true);

        assertThat(assertions.function("contains", "'0.0.0.0/12'", "IPADDRESS '0.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.16.0.0/12'", "IPADDRESS '0.16.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.240.0.0/12'", "IPADDRESS '0.240.0.0'"))
                .isEqualTo(true);

        assertThat(assertions.function("contains", "'0.0.0.0/13'", "IPADDRESS '0.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.8.0.0/13'", "IPADDRESS '0.8.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.248.0.0/13'", "IPADDRESS '0.248.0.0'"))
                .isEqualTo(true);

        assertThat(assertions.function("contains", "'0.0.0.0/14'", "IPADDRESS '0.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.4.0.0/14'", "IPADDRESS '0.4.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.252.0.0/14'", "IPADDRESS '0.252.0.0'"))
                .isEqualTo(true);

        assertThat(assertions.function("contains", "'0.0.0.0/15'", "IPADDRESS '0.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.2.0.0/15'", "IPADDRESS '0.2.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.254.0.0/15'", "IPADDRESS '0.254.0.0'"))
                .isEqualTo(true);

        assertThat(assertions.function("contains", "'0.0.0.0/16'", "IPADDRESS '0.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.255.0.0/16'", "IPADDRESS '0.255.0.0'"))
                .isEqualTo(true);

        // Class C (prefix length is between 17 and 24)
        assertThat(assertions.function("contains", "'0.0.0.0/17'", "IPADDRESS '0.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.0.128.0/17'", "IPADDRESS '0.0.128.0'"))
                .isEqualTo(true);

        assertThat(assertions.function("contains", "'0.0.0.0/18'", "IPADDRESS '0.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.0.64.0/18'", "IPADDRESS '0.0.64.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.0.128.0/18'", "IPADDRESS '0.0.128.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.0.192.0/18'", "IPADDRESS '0.0.192.0'"))
                .isEqualTo(true);

        assertThat(assertions.function("contains", "'0.0.0.0/19'", "IPADDRESS '0.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.0.32.0/19'", "IPADDRESS '0.0.32.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.0.224.0/19'", "IPADDRESS '0.0.224.0'"))
                .isEqualTo(true);

        assertThat(assertions.function("contains", "'0.0.0.0/20'", "IPADDRESS '0.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.0.16.0/20'", "IPADDRESS '0.0.16.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.0.240.0/20'", "IPADDRESS '0.0.240.0'"))
                .isEqualTo(true);

        assertThat(assertions.function("contains", "'0.0.0.0/21'", "IPADDRESS '0.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.0.8.0/21'", "IPADDRESS '0.0.8.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.0.248.0/21'", "IPADDRESS '0.0.248.0'"))
                .isEqualTo(true);

        assertThat(assertions.function("contains", "'0.0.0.0/22'", "IPADDRESS '0.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.0.4.0/22'", "IPADDRESS '0.0.4.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.0.252.0/22'", "IPADDRESS '0.0.252.0'"))
                .isEqualTo(true);

        assertThat(assertions.function("contains", "'0.0.0.0/23'", "IPADDRESS '0.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.0.2.0/23'", "IPADDRESS '0.0.2.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.0.254.0/23'", "IPADDRESS '0.0.254.0'"))
                .isEqualTo(true);

        assertThat(assertions.function("contains", "'0.0.0.0/24'", "IPADDRESS '0.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.0.255.0/24'", "IPADDRESS '0.0.255.0'"))
                .isEqualTo(true);

        // Class C (prefix length is between 25 and 32)
        assertThat(assertions.function("contains", "'0.0.0.0/25'", "IPADDRESS '0.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.0.0.128/25'", "IPADDRESS '0.0.0.128'"))
                .isEqualTo(true);

        assertThat(assertions.function("contains", "'0.0.0.0/26'", "IPADDRESS '0.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.0.0.64/26'", "IPADDRESS '0.0.0.64'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.0.0.128/26'", "IPADDRESS '0.0.0.128'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.0.0.192/26'", "IPADDRESS '0.0.0.192'"))
                .isEqualTo(true);

        assertThat(assertions.function("contains", "'0.0.0.0/27'", "IPADDRESS '0.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.0.0.32/27'", "IPADDRESS '0.0.0.32'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.0.0.224/27'", "IPADDRESS '0.0.0.224'"))
                .isEqualTo(true);

        assertThat(assertions.function("contains", "'0.0.0.0/28'", "IPADDRESS '0.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.0.0.16/28'", "IPADDRESS '0.0.0.16'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.0.0.240/28'", "IPADDRESS '0.0.0.240'"))
                .isEqualTo(true);

        assertThat(assertions.function("contains", "'0.0.0.0/29'", "IPADDRESS '0.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.0.0.8/29'", "IPADDRESS '0.0.0.8'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.0.0.248/29'", "IPADDRESS '0.0.0.248'"))
                .isEqualTo(true);

        assertThat(assertions.function("contains", "'0.0.0.0/30'", "IPADDRESS '0.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.0.0.4/30'", "IPADDRESS '0.0.0.4'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.0.0.252/30'", "IPADDRESS '0.0.0.252'"))
                .isEqualTo(true);

        assertThat(assertions.function("contains", "'0.0.0.0/31'", "IPADDRESS '0.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.0.0.2/31'", "IPADDRESS '0.0.0.2'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.0.0.254/31'", "IPADDRESS '0.0.0.254'"))
                .isEqualTo(true);

        assertThat(assertions.function("contains", "'0.0.0.0/32'", "IPADDRESS '0.0.0.0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.0.0.255/32'", "IPADDRESS '0.0.0.255'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0.0.0.255/32'", "IPADDRESS '255.0.0.0'"))
                .isEqualTo(false);

        // IPv6
        assertThat(assertions.function("contains", "'::ffff:0000:0000/0'", "IPADDRESS '::ffff:0000:0000'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'::ffff:0000:0000/0'", "IPADDRESS '::ffff:ffff:ffff'"))
                .isEqualTo(true);

        assertThat(assertions.function("contains", "'64:ff9b::10.0.0.0/64'", "IPADDRESS '64:ff9a:f:f:f:f:f:f'"))
                .isEqualTo(false);
        assertThat(assertions.function("contains", "'64:ff9b::10.0.0.0/64'", "IPADDRESS '64:ff9b:0:0:0:0:0:0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'64:ff9b::10.0.0.0/64'", "IPADDRESS '64:ff9b:0:0:f:f:f:f'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'64:ff9b::10.0.0.0/64'", "IPADDRESS '64:ff9b:0:1:0:0:0:0'"))
                .isEqualTo(false);

        assertThat(assertions.function("contains", "'2001:0DB8:0000:CD30:0000:0000:0000:0000/60'", "IPADDRESS '2001:0DB8::CD30:0:0:0:0'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'2620:109:c003:104::/64'", "IPADDRESS '2620:109:c003:104::C01'"))
                .isEqualTo(true);

        assertThat(assertions.function("contains", "'2001:0db8:0:0:0:ff00:0042:8329/128'", "IPADDRESS '2001:0db8:0:0:0:ff00:0042:8328'"))
                .isEqualTo(false);
        assertThat(assertions.function("contains", "'2001:0db8:0:0:0:ff00:0042:8329/128'", "IPADDRESS '2001:0db8:0:0:0:ff00:0042:8329'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'2001:0db8:0:0:0:ff00:0042:8329/128'", "IPADDRESS '2001:0db8:0:0:0:ff00:0042:8330'"))
                .isEqualTo(false);

        assertThat(assertions.function("contains", "'::/0'", "IPADDRESS '::'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'::/0'", "IPADDRESS '::1'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'::/0'", "IPADDRESS '2001::'"))
                .isEqualTo(true);

        assertThat(assertions.function("contains", "'::1/128'", "IPADDRESS '::1'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'::1/128'", "IPADDRESS '::'"))
                .isEqualTo(false);
        assertThat(assertions.function("contains", "'::1/128'", "IPADDRESS '2001::'"))
                .isEqualTo(false);

        assertThat(assertions.function("contains", "'2001:abcd:ef01:2345:6789:abcd:ef01:234/64'", "IPADDRESS '2001:abcd:ef01:2345::1'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'2001:abcd:ef01:2345:6789:abcd:ef01:234/64'", "IPADDRESS '2001:abcd:ef01:2345::'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'2001:abcd:ef01:2345:6789:abcd:ef01:234/64'", "IPADDRESS '2001::'"))
                .isEqualTo(false);
        assertThat(assertions.function("contains", "'2001:abcd:ef01:2345:6789:abcd:ef01:234/64'", "IPADDRESS '2001:abcd::'"))
                .isEqualTo(false);
        assertThat(assertions.function("contains", "'2001:abcd:ef01:2345:6789:abcd:ef01:234/64'", "IPADDRESS '2001:abcd:ef01:2340::'"))
                .isEqualTo(false);
        assertThat(assertions.function("contains", "'2001:abcd:ef01:2345:6789:abcd:ef01:234/64'", "IPADDRESS '2002::'"))
                .isEqualTo(false);

        assertThat(assertions.function("contains", "'2001:abcd:ef01:2345:6789:abcd:ef01:234/60'", "IPADDRESS '2001:abcd:ef01:2345::'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'2001:abcd:ef01:2345:6789:abcd:ef01:234/60'", "IPADDRESS '2001:abcd:ef01:2340::'"))
                .isEqualTo(true);

        assertThat(assertions.function("contains", "'2001:abcd:ef01:2345:6789:abcd:ef01:234/60'", "IPADDRESS '2001:abcd:ef01:2330::'"))
                .isEqualTo(false);
        assertThat(assertions.function("contains", "'2001:abcd:ef01:2345:6789:abcd:ef01:234/60'", "IPADDRESS '2001:abcd::'"))
                .isEqualTo(false);
        assertThat(assertions.function("contains", "'2001:abcd:ef01:2345:6789:abcd:ef01:234/60'", "IPADDRESS '2001:abcd:ef00::'"))
                .isEqualTo(false);
        assertThat(assertions.function("contains", "'2001:abcd:ef01:2345:6789:abcd:ef01:234/60'", "IPADDRESS '2001::'"))
                .isEqualTo(false);
        assertThat(assertions.function("contains", "'2001:abcd:ef01:2345:6789:abcd:ef01:234/60'", "IPADDRESS '2002::'"))
                .isEqualTo(false);

        // conflicting IP address versions
        assertThat(assertions.function("contains", "'127.0.0.1/32'", "IPADDRESS '64:ff9a:f:f:f:f:f:f'"))
                .isEqualTo(false);
        assertThat(assertions.function("contains", "'2001:abcd:ef01:2345:6789:abcd:ef01:234/60'", "IPADDRESS '127.0.0.0'"))
                .isEqualTo(false);

        // NULL argument
        assertThat(assertions.function("contains", "'10.0.0.1/0'", "cast(NULL as IPADDRESS)"))
                .isNull(BOOLEAN);
        assertThat(assertions.function("contains", "'::ffff:1.2.3.4/0'", "cast(NULL as IPADDRESS)"))
                .isNull(BOOLEAN);

        assertThat(assertions.function("contains", "NULL", "IPADDRESS '10.0.0.1'"))
                .isNull(BOOLEAN);
        assertThat(assertions.function("contains", "NULL", "IPADDRESS '::ffff:1.2.3.4'"))
                .isNull(BOOLEAN);

        assertThat(assertions.function("contains", "NULL", "cast(NULL as IPADDRESS)"))
                .isNull(BOOLEAN);

        // Invalid prefix length
        assertTrinoExceptionThrownBy(assertions.function("contains", "'0.0.0.0/-1'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid prefix length");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'64:ff9b::10.0.0.0/-1'", "IPADDRESS '64:ff9b::10.0.0.0'")::evaluate)
                .hasMessage("Invalid prefix length");

        // Invalid CIDR format
        assertTrinoExceptionThrownBy(assertions.function("contains", "'0.0.0.1/0'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'1.0.0.0/1'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'128.1.1.1/1'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'129.0.0.0/1'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'192.1.1.1/2'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'193.0.0.0/2'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'224.1.1.1/3'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'225.0.0.0/3'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'240.1.1.1/4'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'241.0.0.0/4'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'248.1.1.1/5'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'249.0.0.0/5'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'252.1.1.1/6'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'253.0.0.0/6'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'254.1.1.1/7'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'255.0.0.0/7'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'255.1.1.1/8'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'255.0.1.1/9'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'255.129.0.0/9'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'255.0.1.1/10'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'255.193.0.0/10'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'255.0.1.1/11'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'255.225.0.0/11'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'255.240.1.1/12'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'255.241.0.0/12'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'255.248.1.1/13'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'255.249.1.1/13'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'255.252.1.1/14'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'255.253.0.0/14'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'255.254.1.1/15'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'255.255.1.1/15'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'255.255.0.1/16'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'255.255.1.0/16'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'255.255.0.1/17'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'255.255.129.0/17'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'255.255.0.1/18'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'255.255.193.0/18'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'255.255.0.1/19'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'255.255.225.0/19'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'255.255.240.1/20'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'255.255.241.0/20'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'255.255.248.1/21'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'255.255.249.1/21'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'255.255.252.1/22'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'255.255.253.0/22'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'255.255.254.1/23'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'255.255.255.1/23'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'255.255.255.1/24'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");

        assertTrinoExceptionThrownBy(assertions.function("contains", "'10.0.0.1/33'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'64:ff9b::10.0.0.0/129'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'2620:109:c006:104::/250'", "IPADDRESS '2620:109:c006:104::'")::evaluate)
                .hasMessage("Invalid CIDR");

        assertTrinoExceptionThrownBy(assertions.function("contains", "'x.x.x.x'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'x:x:x:10.0.0.0'", "IPADDRESS '64:ff9b::10.0.0.0'")::evaluate)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'x.x.x.x/1'", "IPADDRESS '0.0.0.0'")::evaluate)
                .hasMessage("Invalid network IP address");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'x:x:x:10.0.0.0/1'", "IPADDRESS '64:ff9b::10.0.0.0'")::evaluate)
                .hasMessage("Invalid network IP address");
        assertTrinoExceptionThrownBy(assertions.function("contains", "'2001:0DB8:0:CD3/60'", "IPADDRESS '2001:0DB8::CD30:0:0:0:0'")::evaluate)
                .hasMessage("Invalid network IP address");
    }

    @Test
    public void testIPv4MappedAddresses()
    {
        assertThat(assertions.function("contains", "'0:0:0:0:0:ffff:aabb:ccdd/96'", "IPADDRESS '170.187.204.221'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'0:0:0:0:0:ffff::/96'", "IPADDRESS '170.187.204.221'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'::aabb:ccdd/96'", "IPADDRESS '170.187.204.221'"))
                .isEqualTo(false);
        assertThat(assertions.function("contains", "'1:2:3:4:5:6:aabb:ccdd/96'", "IPADDRESS '170.187.204.221'"))
                .isEqualTo(false);

        assertThat(assertions.function("contains", "'170.0.0.0/8'", "IPADDRESS '0:0:0:0:0:ffff:aa01:0203'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'170.187.0.0/16'", "IPADDRESS '0:0:0:0:0:ffff:aabb:0203'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'170.187.204.0/24'", "IPADDRESS '0:0:0:0:0:ffff:aabb:cc03'"))
                .isEqualTo(true);

        assertThat(assertions.function("contains", "'170.187.204.0/24'", "IPADDRESS '0:0:0:0:0:0:aabb:cc03'"))
                .isEqualTo(false);

        // 127.0.0.1 equals ::ffff:7f00:0001 in IPv6
        assertThat(assertions.function("contains", "'127.0.0.1/32'", "IPADDRESS '127.0.0.0'"))
                .isEqualTo(false);
        assertThat(assertions.function("contains", "'127.0.0.1/32'", "IPADDRESS '127.0.0.1'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'127.0.0.1/32'", "IPADDRESS '127.0.0.2'"))
                .isEqualTo(false);

        assertThat(assertions.function("contains", "'::ffff:7f00:0001/128'", "IPADDRESS '127.0.0.0'"))
                .isEqualTo(false);
        assertThat(assertions.function("contains", "'::ffff:7f00:0001/128'", "IPADDRESS '127.0.0.1'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'::ffff:7f00:0001/128'", "IPADDRESS '127.0.0.2'"))
                .isEqualTo(false);

        assertThat(assertions.function("contains", "'127.0.0.1/32'", "IPADDRESS '::ffff:7f00:0000'"))
                .isEqualTo(false);
        assertThat(assertions.function("contains", "'127.0.0.1/32'", "IPADDRESS '::ffff:7f00:0001'"))
                .isEqualTo(true);
        assertThat(assertions.function("contains", "'127.0.0.1/32'", "IPADDRESS '::ffff:7f00:0002'"))
                .isEqualTo(false);
    }

    @Test
    public void testContainsPartialEvaluation()
    {
        PartialEvaluationAssertions parity = new PartialEvaluationAssertions(new TestingFunctionResolution(assertions.getQueryRunner()));
        List<String> cidrs = List.of(
                "0.0.0.0/0",
                "10.0.0.0/8",
                "172.16.0.0/12",
                "192.168.1.0/24",
                "127.0.0.1/32",
                "::/0",
                "::/1",
                "8000::/1",
                "2001:db8::/32",
                "2001:db8:0:1::/63",
                "2001:db8:0:1::/64",
                "2001:db8:0:1:8000::/65",
                "fe80::/10",
                "ff00::/8",
                "::ffff:0:0/96",
                "::ffff:10.0.0.0/104",
                "2001:db8::1/128");
        List<String> addresses = List.of(
                "0.0.0.0",
                "10.1.2.3",
                "172.16.5.4",
                "172.32.0.1",
                "192.168.1.42",
                "192.168.2.1",
                "127.0.0.1",
                "127.0.0.2",
                "255.255.255.255",
                "::",
                "2001:db8::1",
                "2001:db8:0:1::1",
                "2001:db8:0:1:8000::1",
                "fe80::1",
                "ff02::1",
                "::ffff:10.0.0.1");

        for (String cidr : cidrs) {
            Typed cidrValue = new Typed(VARCHAR, utf8Slice(cidr));
            for (String address : addresses) {
                parity.assertParity("contains", Set.of(0), cidrValue, new Typed(IPADDRESS, castFromVarcharToIpAddress(utf8Slice(address))));
            }
            parity.assertParity("contains", Set.of(0), cidrValue, new Typed(IPADDRESS, null));
        }

        // Invalid constant CIDR must not fail at planning time when address is NULL,
        // and must fail at runtime when evaluated on a non-NULL address
        assertThat(assertions.expression("contains('invalid', addr)")
                .binding("addr", "CAST(NULL AS IPADDRESS)"))
                .isNull(BOOLEAN);
        assertTrinoExceptionThrownBy(assertions.expression("contains('invalid', addr)")
                .binding("addr", "IPADDRESS '10.0.0.1'")::evaluate)
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage("Invalid CIDR");
        assertTrinoExceptionThrownBy(assertions.expression("contains('10.0.0.1/24', addr)")
                .binding("addr", "IPADDRESS '10.0.0.1'")::evaluate)
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage("Invalid CIDR");
    }

    @Test
    public void testContainsSharesTemplateAcrossDifferentCidrs()
    {
        TestingFunctionResolution functions = new TestingFunctionResolution(assertions.getQueryRunner());
        IrExpressionOptimizer optimizer = IrExpressionOptimizer.newOptimizer(functions.getPlannerContext());
        PageFunctionCompiler compiler = functions.getPageFunctionCompiler(100);

        Reference addressColumn = new Reference(IPADDRESS, "addr");
        Map<Symbol, Integer> layout = Map.of(new Symbol(IPADDRESS, "addr"), 0);
        Slice address = castFromVarcharToIpAddress(utf8Slice("10.1.2.3"));
        Block input = writeNativeValue(IPADDRESS, address);

        record Case(String cidr, boolean expected) {}

        List<Case> cases = List.of(
                new Case("10.0.0.0/8", true),
                new Case("192.168.1.0/24", false),
                new Case("2001:db8::/32", false),
                new Case("::/0", true));

        for (Case testCase : cases) {
            Type cidrType = createVarcharType(testCase.cidr().length());
            ResolvedFunction contains = functions.resolveFunction("contains", fromTypes(cidrType, IPADDRESS));
            Expression cidrArgument = new Cast(new Constant(cidrType, utf8Slice(testCase.cidr())), VARCHAR);
            Expression expr = new Call(contains, List.of(cidrArgument, addressColumn));
            Expression optimized = optimizer.process(expr, testSession(), emptySymbolAllocator(), ImmutableMap.of()).orElseThrow();
            assertThat(optimized).isInstanceOfSatisfying(Call.class, call -> {
                assertThat(call.function().neverFails()).isTrue();
                assertThat(call.function().partialApplication())
                        .hasValueSatisfying(partial -> assertThat(partial.boundArguments().keySet()).containsExactly(0));
            });
            Block result = project(compiler, optimized, layout, new Page(input));
            assertThat(BOOLEAN.getBoolean(result, 0)).isEqualTo(testCase.expected());
        }

        assertThat(compiler.getProjectionTemplateCache().size()).isEqualTo(1);
        assertThat(compiler.getProjectionTemplateCache().getRequestCount()).isEqualTo(cases.size());
        assertThat(compiler.getProjectionTemplateCache().getHitRate()).isEqualTo(0.75);
    }
}
