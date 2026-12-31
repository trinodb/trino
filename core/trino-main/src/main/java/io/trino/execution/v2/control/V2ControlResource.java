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

import com.google.inject.Inject;
import io.trino.execution.TaskId;
import io.trino.execution.TaskInfo;
import io.trino.execution.v2.control.WorkerControlService.ServedStream;
import io.trino.execution.v2.control.WorkerControlService.StaleStreamException;
import io.trino.server.security.ResourceSecurity;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.DefaultValue;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.HeaderParam;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.PUT;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.Response.Status;
import jakarta.ws.rs.core.StreamingOutput;

import java.io.InputStream;
import java.util.Optional;

import static io.trino.server.security.ResourceSecurity.AccessType.INTERNAL_ONLY;
import static java.util.Objects.requireNonNull;

/**
 * The worker end of the control session: {@code POST /v2/control} opens a stream whose request
 * body carries the coordinator's frames and whose response carries the worker's. Payloads too
 * large for a frame travel on their own requests, so they never delay the frames of the stream.
 */
@Path("/v2/control")
@ResourceSecurity(INTERNAL_ONLY)
public class V2ControlResource
{
    public static final String CONTROL_STREAM_TYPE = "application/x-trino-v2-control";

    public static final String VERSION_HEADER = "X-Trino-Control-Version";
    public static final String COORDINATOR_ID_HEADER = "X-Trino-Control-Coordinator";
    public static final String COORDINATOR_INSTANCE_HEADER = "X-Trino-Control-Coordinator-Instance";
    public static final String GENERATION_HEADER = "X-Trino-Control-Generation";
    public static final String WORKER_INSTANCE_HEADER = "X-Trino-Control-Worker-Instance";
    public static final String WORKER_NODE_HEADER = "X-Trino-Control-Worker-Node";

    // the status a stream addressed to another node gets, which the coordinator takes for a node that moved
    public static final int MISDIRECTED_REQUEST = 421;

    private final WorkerControlService service;
    private final ControlCodecs codecs;

    @Inject
    public V2ControlResource(WorkerControlService service, ControlCodecs codecs)
    {
        this.service = requireNonNull(service, "service is null");
        this.codecs = requireNonNull(codecs, "codecs is null");
    }

    @POST
    @Consumes(CONTROL_STREAM_TYPE)
    @Produces(CONTROL_STREAM_TYPE)
    public Response openStream(
            @HeaderParam(VERSION_HEADER) Integer version,
            @HeaderParam(COORDINATOR_ID_HEADER) String coordinatorId,
            @HeaderParam(COORDINATOR_INSTANCE_HEADER) String coordinatorInstanceId,
            @HeaderParam(GENERATION_HEADER) Long generation,
            @HeaderParam(WORKER_NODE_HEADER) String expectedWorkerNodeId,
            @HeaderParam(WORKER_INSTANCE_HEADER) String expectedWorkerInstanceId,
            InputStream input)
    {
        if (version == null || version != ControlFrames.PROTOCOL_VERSION) {
            throw error(Status.BAD_REQUEST, "Control protocol version %s is not supported, this node supports version %s".formatted(version, ControlFrames.PROTOCOL_VERSION));
        }
        if (coordinatorId == null || coordinatorInstanceId == null || generation == null || generation <= 0) {
            throw error(Status.BAD_REQUEST, "Missing or invalid control session headers");
        }
        // a coordinator that still dials the old address of a node that moved must not take over the session of the node that has the address now
        if (expectedWorkerNodeId != null && !expectedWorkerNodeId.equals(service.nodeId())) {
            throw error(MISDIRECTED_REQUEST, "Control stream is addressed to node %s, but this is node %s".formatted(expectedWorkerNodeId, service.nodeId()));
        }
        // a stream names the worker instance that has its tasks, so a restarted worker is noticed at once
        if (expectedWorkerInstanceId != null && !expectedWorkerInstanceId.equals(service.instanceId())) {
            throw new WebApplicationException(Response.status(Status.PRECONDITION_FAILED)
                    .header(WORKER_INSTANCE_HEADER, service.instanceId())
                    .type(MediaType.TEXT_PLAIN)
                    .entity("Control stream is addressed to worker instance %s, but this is worker instance %s".formatted(expectedWorkerInstanceId, service.instanceId()))
                    .build());
        }
        ServedStream stream;
        try {
            stream = service.openStream(coordinatorId, coordinatorInstanceId, generation);
        }
        catch (StaleStreamException e) {
            throw error(Status.CONFLICT, e.getMessage());
        }
        return Response.ok()
                .header(WORKER_INSTANCE_HEADER, stream.workerInstanceId())
                .type(CONTROL_STREAM_TYPE)
                .entity((StreamingOutput) output -> stream.serve(input, output))
                .build();
    }

    @PUT
    @Path("payload/{payloadId}")
    @Consumes(MediaType.APPLICATION_OCTET_STREAM)
    public Response storePayload(
            @PathParam("payloadId") String payloadId,
            @HeaderParam(COORDINATOR_ID_HEADER) String coordinatorId,
            @HeaderParam(COORDINATOR_INSTANCE_HEADER) String coordinatorInstanceId,
            byte[] payload)
    {
        if (coordinatorId == null || coordinatorInstanceId == null) {
            throw error(Status.BAD_REQUEST, "Missing %s or %s header".formatted(COORDINATOR_ID_HEADER, COORDINATOR_INSTANCE_HEADER));
        }
        if (!service.storePayload(coordinatorId, coordinatorInstanceId, payloadId, payload)) {
            // the payloads of applied commands are dropped, so the coordinator can upload again later
            throw error(Status.SERVICE_UNAVAILABLE, "Worker holds too many control payloads to store payload %s".formatted(payloadId));
        }
        return Response.noContent().build();
    }

    @GET
    @Path("payload/{payloadId}")
    @Produces(MediaType.APPLICATION_OCTET_STREAM)
    public Response fetchPayload(
            @PathParam("payloadId") String payloadId,
            @HeaderParam(COORDINATOR_ID_HEADER) String coordinatorId)
    {
        if (coordinatorId == null) {
            throw error(Status.BAD_REQUEST, "Missing %s header".formatted(COORDINATOR_ID_HEADER));
        }
        Optional<byte[]> payload = service.takePayload(coordinatorId, payloadId);
        if (payload.isEmpty()) {
            throw error(Status.NOT_FOUND, "Control payload %s does not exist".formatted(payloadId));
        }
        return Response.ok(payload.get(), MediaType.APPLICATION_OCTET_STREAM_TYPE).build();
    }

    @GET
    @Path("task/{taskId}")
    @Produces(MediaType.APPLICATION_JSON)
    public Response taskInfo(
            @PathParam("taskId") TaskId taskId,
            @QueryParam("summarize") @DefaultValue("false") boolean summarize)
    {
        // never creates a task, unlike a lookup on the task resource
        Optional<TaskInfo> taskInfo = service.host().taskInfo(taskId, summarize);
        if (taskInfo.isEmpty()) {
            throw error(Status.NOT_FOUND, "Task %s is not a controlled task of this worker".formatted(taskId));
        }
        return Response.ok(codecs.taskInfoCodec().toJsonBytes(taskInfo.get()), MediaType.APPLICATION_JSON_TYPE).build();
    }

    private static WebApplicationException error(Status status, String message)
    {
        return error(status.getStatusCode(), message);
    }

    private static WebApplicationException error(int status, String message)
    {
        return new WebApplicationException(Response.status(status)
                .type(MediaType.TEXT_PLAIN)
                .entity(message)
                .build());
    }
}
