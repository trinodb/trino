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
package io.trino.server.protocol;

import com.google.common.collect.ImmutableList;
import io.airlift.log.Logger;
import io.airlift.units.Duration;
import io.trino.client.ClientStandardTypes;
import io.trino.client.ClientTypeSignature;
import io.trino.client.ClientTypeSignatureParameter;
import io.trino.client.Column;
import io.trino.client.FailureInfo;
import io.trino.client.NamedClientTypeSignature;
import io.trino.client.ProgressEstimate;
import io.trino.client.QueryError;
import io.trino.client.RowFieldName;
import io.trino.client.StageStats;
import io.trino.client.StatementStats;
import io.trino.client.Warning;
import io.trino.execution.BasicStageInfo;
import io.trino.execution.BasicStageStats;
import io.trino.execution.BasicStagesInfo;
import io.trino.execution.ExecutionFailureInfo;
import io.trino.execution.QueryState;
import io.trino.execution.StageId;
import io.trino.execution.TaskInfo;
import io.trino.execution.progress.QueryProgressEstimate;
import io.trino.server.BasicQueryStats;
import io.trino.server.ResultQueryInfo;
import io.trino.spi.ErrorCode;
import io.trino.spi.TrinoWarning;
import io.trino.spi.WarningCode;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeDescriptor;
import io.trino.spi.type.TypeParameter;
import io.trino.sql.ExpressionFormatter;
import io.trino.sql.analyzer.TypeDescriptorTranslator;
import io.trino.sql.tree.DataType;
import io.trino.sql.tree.DateTimeDataType;
import io.trino.sql.tree.GenericDataType;
import io.trino.sql.tree.IntervalDataType;
import io.trino.sql.tree.NumericParameter;
import io.trino.sql.tree.RowDataType;

import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.stream.Collectors;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.execution.QueryState.FAILED;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.type.StandardTypes.INTERVAL_DAY_TO_SECOND;
import static io.trino.spi.type.StandardTypes.INTERVAL_YEAR_TO_MONTH;
import static io.trino.spi.type.StandardTypes.JSON;
import static io.trino.spi.type.StandardTypes.NUMBER;
import static io.trino.spi.type.StandardTypes.ROW;
import static io.trino.spi.type.StandardTypes.TIME;
import static io.trino.spi.type.StandardTypes.TIMESTAMP;
import static io.trino.spi.type.StandardTypes.TIMESTAMP_WITH_TIME_ZONE;
import static io.trino.spi.type.StandardTypes.TIME_WITH_TIME_ZONE;
import static io.trino.spi.type.StandardTypes.VARCHAR;
import static io.trino.spi.type.StandardTypes.VARIANT;
import static io.trino.util.Failures.toFailure;
import static java.lang.String.format;
import static java.util.HashSet.newHashSet;
import static java.util.Objects.requireNonNullElse;

public final class ProtocolUtil
{
    private static final Logger log = Logger.get(ProtocolUtil.class);

    private ProtocolUtil() {}

    public static Column createColumn(String name, Type type, boolean supportsParametricDateTime, boolean supportsNumberType, boolean supportsVariant, boolean supportsVariantBinary, boolean supportsParametricInterval)
    {
        String formatted = formatType(TypeDescriptorTranslator.toSqlType(type), supportsParametricDateTime, supportsNumberType, supportsVariant, supportsVariantBinary, supportsParametricInterval);

        return new Column(name, formatted, toClientTypeSignature(type.getTypeDescriptor(), supportsParametricDateTime, supportsNumberType, supportsVariant, supportsVariantBinary, supportsParametricInterval));
    }

    public static String formatType(Type type, boolean supportsParametricInterval)
    {
        if (supportsParametricInterval) {
            return type.getDisplayName();
        }
        String base = type.getTypeDescriptor().getBase();
        if (base.equalsIgnoreCase(INTERVAL_DAY_TO_SECOND) || base.equalsIgnoreCase(INTERVAL_YEAR_TO_MONTH)) {
            return toClientBase(base);
        }
        return switch (type) {
            case ArrayType array -> "array(" + formatType(array.getElementType(), false) + ")";
            case MapType map -> "map(" + formatType(map.getKeyType(), false) + ", " + formatType(map.getValueType(), false) + ")";
            case RowType row -> row.getFields().stream()
                    .map(field -> field.getName().map(name -> "\"" + name.replace("\"", "\"\"") + "\" ").orElse("") + formatType(field.getType(), false))
                    .collect(Collectors.joining(", ", "row(", ")"));
            default -> type.getDisplayName();
        };
    }

    private static String formatType(DataType type, boolean supportsParametricDateTime, boolean supportsNumberType, boolean supportsVariant, boolean supportsVariantBinary, boolean supportsParametricInterval)
    {
        return switch (type) {
            case DateTimeDataType dataTimeType -> {
                if (!supportsParametricDateTime) {
                    if (dataTimeType.getType() == DateTimeDataType.Type.TIMESTAMP && dataTimeType.isWithTimeZone()) {
                        yield ClientStandardTypes.TIMESTAMP_WITH_TIME_ZONE;
                    }
                    if (dataTimeType.getType() == DateTimeDataType.Type.TIMESTAMP && !dataTimeType.isWithTimeZone()) {
                        yield TIMESTAMP;
                    }
                    if (dataTimeType.getType() == DateTimeDataType.Type.TIME && !dataTimeType.isWithTimeZone()) {
                        yield TIME;
                    }
                    if (dataTimeType.getType() == DateTimeDataType.Type.TIME && dataTimeType.isWithTimeZone()) {
                        yield ClientStandardTypes.TIME_WITH_TIME_ZONE;
                    }
                }

                yield ExpressionFormatter.formatExpression(type);
            }
            case RowDataType rowDataType -> rowDataType.getFields().stream()
                    .map(field -> field.getName().map(name -> name + " ").orElse("") +
                            formatType(field.getType(), supportsParametricDateTime, supportsNumberType, supportsVariant, supportsVariantBinary, supportsParametricInterval))
                    .collect(Collectors.joining(", ", ROW + "(", ")"));
            case GenericDataType dataType -> {
                if (!supportsNumberType && dataType.getName().getValue().equalsIgnoreCase(NUMBER)) {
                    yield VARCHAR;
                }
                if (!supportsVariant && !supportsVariantBinary && dataType.getName().getValue().equalsIgnoreCase(VARIANT)) {
                    yield JSON;
                }
                if (dataType.getArguments().isEmpty()) {
                    yield dataType.getName().getValue();
                }

                yield dataType.getArguments().stream()
                        .map(parameter -> {
                            if (parameter instanceof NumericParameter numericParameter) {
                                return numericParameter.getValue();
                            }
                            if (parameter instanceof io.trino.sql.tree.TypeParameter typeParameter) {
                                return formatType(typeParameter.getValue(), supportsParametricDateTime, supportsNumberType, supportsVariant, supportsVariantBinary, supportsParametricInterval);
                            }
                            throw new IllegalArgumentException("Unsupported parameter type: " + parameter.getClass().getName());
                        })
                        .collect(Collectors.joining(", ", dataType.getName().getValue() + "(", ")"));
            }
            case IntervalDataType intervalType -> supportsParametricInterval
                    ? ExpressionFormatter.formatExpression(type)
                    : toClientBase(TypeDescriptorTranslator.toTypeDescriptor(intervalType).getBase());
        };
    }

    private static ClientTypeSignature toClientTypeSignature(TypeDescriptor descriptor, boolean supportsParametricDateTime, boolean supportsNumberType, boolean supportsVariant, boolean supportsVariantBinary, boolean supportsParametricInterval)
    {
        if (!supportsParametricInterval && (descriptor.getBase().equalsIgnoreCase(INTERVAL_DAY_TO_SECOND) || descriptor.getBase().equalsIgnoreCase(INTERVAL_YEAR_TO_MONTH))) {
            return new ClientTypeSignature(toClientBase(descriptor.getBase()));
        }
        if (!supportsParametricDateTime) {
            if (descriptor.getBase().equalsIgnoreCase(TIMESTAMP)) {
                return new ClientTypeSignature(TIMESTAMP);
            }
            if (descriptor.getBase().equalsIgnoreCase(TIMESTAMP_WITH_TIME_ZONE)) {
                return new ClientTypeSignature(ClientStandardTypes.TIMESTAMP_WITH_TIME_ZONE);
            }
            if (descriptor.getBase().equalsIgnoreCase(TIME)) {
                return new ClientTypeSignature(TIME);
            }
            if (descriptor.getBase().equalsIgnoreCase(TIME_WITH_TIME_ZONE)) {
                return new ClientTypeSignature(ClientStandardTypes.TIME_WITH_TIME_ZONE);
            }
        }
        if (!supportsNumberType && descriptor.getBase().equalsIgnoreCase(NUMBER)) {
            return new ClientTypeSignature(VARCHAR);
        }
        if (!supportsVariant && !supportsVariantBinary && descriptor.getBase().equalsIgnoreCase(VARIANT)) {
            return new ClientTypeSignature(JSON);
        }

        return new ClientTypeSignature(toClientBase(descriptor.getBase()), descriptor.getParameters().stream()
                .map(parameter -> toClientTypeSignatureParameter(descriptor.getBase(), parameter, supportsParametricDateTime, supportsNumberType, supportsVariant, supportsVariantBinary, supportsParametricInterval))
                .collect(toImmutableList()));
    }

    /// The wire protocol identifies the time-zone and interval types by their SQL name, not the internal
    /// `$timestamp_tz`/`$time_tz`/`$interval_*` base, so map those back when building the client signature.
    /// Every other base is already its own SQL spelling.
    private static String toClientBase(String base)
    {
        if (base.equalsIgnoreCase(TIMESTAMP_WITH_TIME_ZONE)) {
            return ClientStandardTypes.TIMESTAMP_WITH_TIME_ZONE;
        }
        if (base.equalsIgnoreCase(TIME_WITH_TIME_ZONE)) {
            return ClientStandardTypes.TIME_WITH_TIME_ZONE;
        }
        if (base.equalsIgnoreCase(INTERVAL_DAY_TO_SECOND)) {
            return ClientStandardTypes.INTERVAL_DAY_TO_SECOND;
        }
        if (base.equalsIgnoreCase(INTERVAL_YEAR_TO_MONTH)) {
            return ClientStandardTypes.INTERVAL_YEAR_TO_MONTH;
        }
        return base;
    }

    private static ClientTypeSignatureParameter toClientTypeSignatureParameter(String base, TypeParameter parameter, boolean supportsParametricDateTime, boolean supportsNumberType, boolean supportsVariant, boolean supportsVariantBinary, boolean supportsParametricInterval)
    {
        return switch (parameter) {
            case TypeParameter.Type(Optional<String> name, TypeDescriptor type) -> {
                if (base.equalsIgnoreCase(ROW)) { // for backward compatibility with old clients, which expect NAMED_TYPE for row fields
                    yield ClientTypeSignatureParameter.ofNamedType(new NamedClientTypeSignature(
                            name.map(RowFieldName::new),
                            toClientTypeSignature(type, supportsParametricDateTime, supportsNumberType, supportsVariant, supportsVariantBinary, supportsParametricInterval)));
                }
                yield ClientTypeSignatureParameter.ofType(toClientTypeSignature(type, supportsParametricDateTime, supportsNumberType, supportsVariant, supportsVariantBinary, supportsParametricInterval));
            }
            case TypeParameter.Numeric number -> ClientTypeSignatureParameter.ofLong(number.value());
        };
    }

    public static StatementStats toStatementStats(ResultQueryInfo queryInfo)
    {
        BasicQueryStats queryStats = queryInfo.queryStats();
        BasicStagesInfo stages = queryInfo.stages().orElse(null);

        Set<String> globalUniqueNodes = new HashSet<>();
        StageStats rootStageStats = toStageStats(stages, globalUniqueNodes);
        return StatementStats.builder()
                .setState(queryInfo.state().toString())
                .setQueued(queryInfo.state() == QueryState.QUEUED)
                .setScheduled(queryInfo.scheduled())
                .setProgressPercentage(queryStats.getProgressPercentage())
                .setRunningPercentage(queryStats.getRunningPercentage())
                .setNodes(globalUniqueNodes.size())
                .setTotalSplits(queryStats.getTotalDrivers())
                .setQueuedSplits(queryStats.getQueuedDrivers())
                .setRunningSplits(queryStats.getRunningDrivers() + queryStats.getBlockedDrivers())
                .setCompletedSplits(queryStats.getCompletedDrivers())
                .setPlanningTimeMillis(queryStats.getPlanningTime().toMillis())
                .setAnalysisTimeMillis(queryStats.getAnalysisTime().toMillis())
                .setCpuTimeMillis(queryStats.getTotalCpuTime().toMillis())
                .setWallTimeMillis(queryStats.getTotalScheduledTime().toMillis())
                .setQueuedTimeMillis(queryStats.getQueuedTime().toMillis())
                .setElapsedTimeMillis(queryStats.getElapsedTime().toMillis())
                .setFinishingTimeMillis(queryStats.getFinishingTime().toMillis())
                .setPhysicalInputTimeMillis(queryStats.getPhysicalInputReadTime().toMillis())
                .setProcessedRows(queryStats.getProcessedInputPositions())
                .setProcessedBytes(queryStats.getPhysicalInputDataSize().toBytes() + queryStats.getInternalNetworkInputDataSize().toBytes())
                .setPhysicalInputBytes(queryStats.getPhysicalInputDataSize().toBytes())
                .setPhysicalWrittenBytes(queryStats.getPhysicalWrittenDataSize().toBytes())
                .setInternalNetworkInputBytes(queryStats.getInternalNetworkInputDataSize().toBytes())
                .setPeakMemoryBytes(queryStats.getPeakUserMemoryReservation().toBytes())
                .setSpilledBytes(queryStats.getSpilledDataSize().toBytes())
                .setRootStage(rootStageStats)
                .setProgressEstimate(queryStats.getProgressEstimate()
                        .map(ProtocolUtil::toProgressEstimate)
                        .orElse(null))
                .build();
    }

    public static ProgressEstimate toProgressEstimate(QueryProgressEstimate estimate)
    {
        return new ProgressEstimate(
                estimate.state().toString(),
                estimate.progressPercentage(),
                estimate.confidenceLevel(),
                toMillis(estimate.remainingTimeLow()),
                toMillis(estimate.remainingTimeMedian()),
                toMillis(estimate.remainingTimeHigh()),
                estimate.statusFlags().stream()
                        .map(Enum::toString)
                        .collect(toImmutableList()));
    }

    private static OptionalLong toMillis(Optional<Duration> duration)
    {
        return duration.stream()
                .mapToLong(Duration::toMillis)
                .findFirst();
    }

    private static StageStats toStageStats(BasicStagesInfo stages, Set<String> globalUniqueNodes)
    {
        if (stages == null) {
            return null;
        }

        return toStageStats(stages.getOutputStageId(), stages, globalUniqueNodes, new HashSet<>());
    }

    private static StageStats toStageStats(StageId stageId, BasicStagesInfo stages, Set<String> globalUniqueNodes, Set<StageId> visitedStages)
    {
        BasicStageInfo stageInfo = stages.getStagesById().get(stageId);
        BasicStageStats stageStats = stageInfo.getStageStats();

        // Store current stage details into a builder
        StageStats.Builder builder = StageStats.builder()
                .setStageId(String.valueOf(stageInfo.getStageId().id()))
                .setState(stageInfo.getState().toString())
                .setDone(stageInfo.getState().isDone())
                .setTotalSplits(stageStats.getTotalDrivers())
                .setQueuedSplits(stageStats.getQueuedDrivers())
                .setRunningSplits(stageStats.getRunningDrivers() + stageStats.getBlockedDrivers())
                .setCompletedSplits(stageStats.getCompletedDrivers())
                .setCpuTimeMillis(stageStats.getTotalCpuTime().toMillis())
                .setWallTimeMillis(stageStats.getTotalScheduledTime().toMillis())
                .setProcessedRows(stageStats.getProcessedInputPositions())
                .setProcessedBytes(stageStats.getPhysicalInputDataSize().toBytes() + stageStats.getInternalNetworkInputDataSize().toBytes())
                .setPhysicalInputBytes(stageStats.getPhysicalInputDataSize().toBytes())
                .setFailedTasks(stageStats.getFailedTasks())
                .setCoordinatorOnly(stageInfo.isCoordinatorOnly())
                .setNodes(countStageAndAddGlobalUniqueNodes(stageInfo, globalUniqueNodes));

        // Recurse into child stages to create their StageStats
        List<StageId> subStages = stageInfo.getSubStages();
        if (subStages.isEmpty()) {
            builder.setSubStages(ImmutableList.of());
        }
        else {
            ImmutableList.Builder<StageStats> subStagesBuilder = ImmutableList.builderWithExpectedSize(subStages.size());
            for (StageId subStage : subStages) {
                // a stage read by several consumers is listed under the first one only
                if (visitedStages.add(subStage)) {
                    subStagesBuilder.add(toStageStats(subStage, stages, globalUniqueNodes, visitedStages));
                }
            }
            builder.setSubStages(subStagesBuilder.build());
        }

        return builder.build();
    }

    private static int countStageAndAddGlobalUniqueNodes(BasicStageInfo stageInfo, Set<String> globalUniqueNodes)
    {
        List<TaskInfo> tasks = stageInfo.getTasks();
        Set<String> stageUniqueNodes = newHashSet(tasks.size());
        for (TaskInfo task : tasks) {
            String nodeId = task.taskStatus().nodeId();
            stageUniqueNodes.add(nodeId);
            globalUniqueNodes.add(nodeId);
        }
        return stageUniqueNodes.size();
    }

    public static Warning toClientWarning(TrinoWarning warning)
    {
        WarningCode code = warning.getWarningCode();
        return new Warning(new Warning.Code(code.getCode(), code.getName()), warning.getMessage());
    }

    public static QueryError toQueryError(ResultQueryInfo queryInfo)
    {
        QueryState state = queryInfo.state();
        if (state != FAILED) {
            return null;
        }

        ExecutionFailureInfo executionFailure;
        if (queryInfo.failureInfo() != null) {
            executionFailure = queryInfo.failureInfo();
        }
        else {
            log.warn("Query %s in state %s has no failure info", queryInfo.queryId(), state);
            executionFailure = toFailure(new RuntimeException(format("Query is %s (reason unknown)", state)));
        }
        FailureInfo failure = executionFailure.toFailureInfo();

        ErrorCode errorCode;
        if (queryInfo.errorCode() != null) {
            errorCode = queryInfo.errorCode();
        }
        else {
            errorCode = GENERIC_INTERNAL_ERROR.toErrorCode();
            log.warn("Failed query %s has no error code", queryInfo.queryId());
        }
        return new QueryError(
                requireNonNullElse(failure.getMessage(), "Internal error"),
                null,
                errorCode.getCode(),
                errorCode.getName(),
                errorCode.getType().toString(),
                failure.getErrorLocation(),
                failure);
    }
}
