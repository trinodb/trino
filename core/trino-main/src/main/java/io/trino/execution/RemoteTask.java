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
package io.trino.execution;

import com.google.common.collect.Multimap;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.slice.Slice;
import io.trino.execution.JoinKeySalting.ExtractedKey;
import io.trino.execution.JoinKeySalting.InstallationStatus;
import io.trino.execution.StateMachine.StateChangeListener;
import io.trino.execution.buffer.CheckpointSegment;
import io.trino.execution.buffer.OutputBuffers;
import io.trino.execution.buffer.SpoolingOutputStats;
import io.trino.metadata.Split;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;

public interface RemoteTask
{
    TaskId getTaskId();

    String getNodeId();

    String getNodeInstanceId();

    TaskInfo getTaskInfo();

    TaskStatus getTaskStatus();

    void start();

    void addSplits(Multimap<PlanNodeId, Split> splits);

    void noMoreSplits(PlanNodeId sourceId);

    void setOutputBuffers(OutputBuffers outputBuffers);

    /**
     * Sends the keys the task is to salt. Only a higher version replaces the current keys, so calls can be repeated or arrive out of order.
     */
    void setSaltedKeys(SaltedKeys saltedKeys);

    /**
     * Sets the listener for the hot keys the task reports. Reports are cumulative, may repeat, and may arrive out of order.
     * The listener runs on a request thread and must not block. The reports are not part of the task status or info here,
     * because they hold values of the user's data.
     */
    void setOutputSkewListener(Consumer<OutputSkewReport> listener);

    /**
     * Gets the build rows of a key from a join of the task, see {@link JoinKeySalting#extractKey}.
     * The request is sent once. If it fails, the future fails, but the task does not.
     */
    ListenableFuture<ExtractedKey> extractJoinKey(PlanNodeId joinId, Slice key, List<Integer> keyOrder, long maxBytes);

    /**
     * Installs the build rows of a key in a join of the task, see {@link JoinKeySalting#installKey}.
     * The request is sent once. If it fails, the future fails, but the task does not.
     */
    ListenableFuture<InstallationStatus> installJoinKey(PlanNodeId joinId, Slice rows);

    void setSpeculative(boolean speculative);

    /**
     * Listener is always notified asynchronously using a dedicated notification thread pool so, care should
     * be taken to avoid leaking {@code this} when adding a listener in a constructor. Additionally, it is
     * possible notifications are observed out of order due to the asynchronous execution.
     */
    void addStateChangeListener(StateChangeListener<TaskStatus> stateChangeListener);

    /**
     * Add a listener for the final task info.  This notification is guaranteed to be fired only once.
     * Listener is always notified asynchronously using a dedicated notification thread pool so, care should
     * be taken to avoid leaking {@code this} when adding a listener in a constructor. Additionally, it is
     * possible notifications are observed out of order due to the asynchronous execution.
     */
    void addFinalTaskInfoListener(StateChangeListener<TaskInfo> stateChangeListener);

    ListenableFuture<Void> whenSplitQueueHasSpace(long weightThreshold);

    void cancel();

    void abort();

    PartitionedSplitsInfo getPartitionedSplitsInfo();

    /**
     * Fails task from the coordinator perspective immediately, without waiting for acknowledgement from the remote task
     */
    void failLocallyImmediately(Throwable cause);

    /**
     * Fails task remotely; transitions to failed state once the remote node confirms or the termination timeout expires.
     */
    void failRemotely(Throwable cause);

    /**
     * Forces the task info to a done state using the current task status,
     * so that finalTaskInfo listeners fire even if the remote worker never delivered
     * the final TaskInfo.
     */
    void forceFinalizationUsingTaskStatus();

    PartitionedSplitsInfo getQueuedPartitionedSplitsInfo();

    int getUnacknowledgedPartitionedSplitCount();

    /**
     * Retrieves spooling output stats. Stats are available only for tasks that are in the {@link TaskState#FINISHED} state
     * and have received the final task info (see {@link #addFinalTaskInfoListener(StateChangeListener)}.
     * Stats can be retrieved only once and are discarded upon retrieval. Subsequent calls to the method after initial retrieval will fail.
     * <p>
     * The retrieve-and-drop semantics is necessary to avoid unnecessary memory overhead of keeping the {@link SpoolingOutputStats.Snapshot}
     * for every task as usually only the total output of the entire stage is of interest.
     *
     * @return spooling output statistics
     */
    Optional<SpoolingOutputStats.Snapshot> retrieveAndDropSpoolingOutputStats();

    /**
     * Returns the segments of the checkpoint that the task writes. The future completes when the worker reports them, which is
     * normally before {@link #addFinalTaskInfoListener(StateChangeListener)} notifies. It never completes if the task writes no
     * checkpoint or the worker does not report one.
     */
    ListenableFuture<List<CheckpointSegment>> getCheckpointSegments();
}
