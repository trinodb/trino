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
package io.trino.execution.v2.control;

import io.airlift.configuration.Config;
import io.airlift.configuration.ConfigDescription;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.airlift.units.MinDuration;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;

import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;

public class V2ControlPlaneConfig
{
    private Duration heartbeatInterval = new Duration(1, SECONDS);
    private Duration leaseDuration = new Duration(2, MINUTES);
    private Duration maxErrorDuration = new Duration(1, MINUTES);
    private Duration sessionRotationInterval = new Duration(3, MINUTES);
    private Duration creditRefreshInterval = new Duration(50, MILLISECONDS);
    private Duration taskInfoUpdateInterval = new Duration(3, SECONDS);
    private Duration tombstoneDuration = new Duration(15, MINUTES);
    private int splitsPerTask = 16;
    private Duration admissionWait = new Duration(5, SECONDS);
    private DataSize maxStoredPayloadSize = DataSize.of(256, MEGABYTE);

    @NotNull
    @MinDuration("10ms")
    public Duration getHeartbeatInterval()
    {
        return heartbeatInterval;
    }

    @Config("experimental.v2-control-plane-heartbeat-interval")
    @ConfigDescription("Interval at which both ends of a control session send a heartbeat")
    public V2ControlPlaneConfig setHeartbeatInterval(Duration heartbeatInterval)
    {
        this.heartbeatInterval = heartbeatInterval;
        return this;
    }

    @NotNull
    @MinDuration("100ms")
    public Duration getLeaseDuration()
    {
        return leaseDuration;
    }

    @Config("experimental.v2-control-plane-lease-duration")
    @ConfigDescription("Time a worker keeps the tasks of a coordinator whose control session is gone, before it aborts them")
    public V2ControlPlaneConfig setLeaseDuration(Duration leaseDuration)
    {
        this.leaseDuration = leaseDuration;
        return this;
    }

    // a worker that misses a few heartbeats must not abort the tasks of a healthy coordinator
    @AssertTrue(message = "experimental.v2-control-plane-lease-duration must be at least three times experimental.v2-control-plane-heartbeat-interval")
    public boolean isLeaseDurationValid()
    {
        return heartbeatInterval == null || leaseDuration == null || leaseDuration.toMillis() >= 3 * heartbeatInterval.toMillis();
    }

    @NotNull
    @MinDuration("100ms")
    public Duration getMaxErrorDuration()
    {
        return maxErrorDuration;
    }

    @Config("experimental.v2-control-plane-max-error-duration")
    @ConfigDescription("Time a coordinator tries again to open a control session to a worker, or to upload a command to it, before it fails the tasks on the worker")
    public V2ControlPlaneConfig setMaxErrorDuration(Duration maxErrorDuration)
    {
        this.maxErrorDuration = maxErrorDuration;
        return this;
    }

    @NotNull
    @MinDuration("1s")
    public Duration getSessionRotationInterval()
    {
        return sessionRotationInterval;
    }

    @Config("experimental.v2-control-plane-session-rotation-interval")
    @ConfigDescription("Interval at which a coordinator replaces the stream of a control session, so the stream is never older than its internal authentication token")
    public V2ControlPlaneConfig setSessionRotationInterval(Duration sessionRotationInterval)
    {
        this.sessionRotationInterval = sessionRotationInterval;
        return this;
    }

    @NotNull
    @MinDuration("1ms")
    public Duration getCreditRefreshInterval()
    {
        return creditRefreshInterval;
    }

    @Config("experimental.v2-control-plane-credit-refresh-interval")
    @ConfigDescription("Interval at which a worker checks whether a task can take more splits")
    public V2ControlPlaneConfig setCreditRefreshInterval(Duration creditRefreshInterval)
    {
        this.creditRefreshInterval = creditRefreshInterval;
        return this;
    }

    @NotNull
    @MinDuration("1ms")
    public Duration getTaskInfoUpdateInterval()
    {
        return taskInfoUpdateInterval;
    }

    @Config("experimental.v2-control-plane-task-info-update-interval")
    @ConfigDescription("Interval at which a coordinator fetches the statistics of a running task")
    public V2ControlPlaneConfig setTaskInfoUpdateInterval(Duration taskInfoUpdateInterval)
    {
        this.taskInfoUpdateInterval = taskInfoUpdateInterval;
        return this;
    }

    @NotNull
    @MinDuration("1s")
    public Duration getTombstoneDuration()
    {
        return tombstoneDuration;
    }

    @Config("experimental.v2-control-plane-tombstone-duration")
    @ConfigDescription("Time a worker remembers an ended task, so that a late command cannot create it again")
    public V2ControlPlaneConfig setTombstoneDuration(Duration tombstoneDuration)
    {
        this.tombstoneDuration = tombstoneDuration;
        return this;
    }

    @Min(1)
    public int getSplitsPerTask()
    {
        return splitsPerTask;
    }

    @Config("experimental.v2-control-plane-splits-per-task")
    @ConfigDescription("Standard splits a task holds queued or running before it needs more")
    public V2ControlPlaneConfig setSplitsPerTask(int splitsPerTask)
    {
        this.splitsPerTask = splitsPerTask;
        return this;
    }

    @NotNull
    @MinDuration("0ms")
    public Duration getAdmissionWait()
    {
        return admissionWait;
    }

    @Config("experimental.v2-control-plane-admission-wait")
    @ConfigDescription("Time a query waits for the control sessions of the nodes it runs on, before it runs on the default scheduler")
    public V2ControlPlaneConfig setAdmissionWait(Duration admissionWait)
    {
        this.admissionWait = admissionWait;
        return this;
    }

    @NotNull
    public DataSize getMaxStoredPayloadSize()
    {
        return maxStoredPayloadSize;
    }

    @Config("experimental.v2-control-plane-max-stored-payload-size")
    @ConfigDescription("Total size of the large control commands a worker keeps until they are applied, beyond which it refuses new uploads")
    public V2ControlPlaneConfig setMaxStoredPayloadSize(DataSize maxStoredPayloadSize)
    {
        this.maxStoredPayloadSize = maxStoredPayloadSize;
        return this;
    }
}
