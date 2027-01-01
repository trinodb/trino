# Coordinator high availability

By default, a Trino cluster has one coordinator, and the cluster is unavailable
when the coordinator fails or restarts. With coordinator high availability,
several coordinators are active at the same time on the same pool of workers.
Every coordinator accepts queries, and any coordinator can answer requests for
any query.

Place the coordinators behind an HTTP load balancer. The load balancer does not
need to understand the Trino protocol, and does not need sticky sessions.

## Configuration

Set the following properties in `config.properties` on every node, coordinators
and workers:

```properties
coordinator.high-availability.enabled=true
discovery.uri=http://coordinator1.example.net:8080,http://coordinator2.example.net:8080
```

`discovery.uri` must list the address of every coordinator itself, not the
address of the load balancer, because every node announces itself to every
coordinator. A coordinator that is starting or shutting down must be reachable
at its address as well. In Kubernetes, set `publishNotReadyAddresses` on the
headless service that provides the addresses, because the health check fails in
these phases.

The following requirements apply:

- All nodes use the same `node.environment` and the same
  `internal-communication.shared-secret`.
- All nodes run the same version of Trino, except during a
  [rolling upgrade](/admin/rolling-upgrade).
- All nodes use static catalogs. Nodes of the same version have the same catalog
  files. A node with `catalog.management=dynamic` does not start.
- All coordinators use the same authentication, access control, and resource
  group configuration.
- When the Web UI uses form or OAuth 2.0 authentication, all coordinators use
  the same `web-ui.shared-secret`. An OAuth 2.0 login additionally needs a load
  balancer that sends the requests of one login to one coordinator.
- When the spooling protocol is enabled, all nodes use the same
  `protocol.spooling.shared-secret-key`.

Enabling high availability changes the following defaults. Values that you set
explicitly are kept:

:::{list-table}
:widths: 50, 25, 25
:header-rows: 1

* - Property
  - Default
  - Default with high availability
* - `task.client.timeout`
  - `2m`
  - `15s`
* - `experimental.v2-control-plane-lease-duration`
  - `2m`
  - `15s`
* - `node-scheduler.include-coordinator`
  - `true`
  - `false`
:::

`task.client.timeout` is the time after which a worker aborts the tasks of a
coordinator it no longer hears from, and frees their memory. Increase it if
coordinators pause for longer than that, for example for garbage collection.

### `coordinator.high-availability.enabled`

- **Type:** {ref}`prop-type-boolean`
- **Default value:** `false`

Run several active coordinators on one pool of workers.

### `coordinator.high-availability.peer-request-timeout`

- **Type:** {ref}`prop-type-duration`
- **Default value:** `2s`

Time that a cluster-wide view, such as the query list in the Web UI, waits for
the other coordinators. A coordinator that does not answer in time is left out
of the view. The [cohort API](/admin/rolling-upgrade) waits for the same time.

### `coordinator.high-availability.admission-lease-duration`

- **Type:** {ref}`prop-type-duration`
- **Default value:** `10s`
- **Minimum value:** `3s`

Time after which the queries of a coordinator that does not respond no longer
count against the limits of the [resource groups](/admin/resource-groups).

## How requests find a query

Each query runs on one coordinator. The last part of a query ID
identifies this coordinator. A coordinator that receives a request for a query
of another coordinator forwards the request, and returns the response to the
client. This includes reading results, query details in the Web UI, and
canceling or killing a query. A load balancer that understands the query ID can
send requests to the right coordinator directly, which only saves the forwarding.

The list of queries and the statistics in the Web UI, the `/v1/query` endpoint,
and the `system.runtime.queries` table cover the queries of all coordinators.

## Resource groups

The limits of [resource groups](/admin/resource-groups) apply to the queries of
all coordinators together. One coordinator, the active one with the lowest
`node.id`, decides for all of them which queries run and which wait. Every query
still runs on its own coordinator.

When the deciding coordinator fails or shuts down, or a coordinator with a lower
`node.id` starts, another one takes over within some seconds. Running and
waiting queries are not affected. More queries than configured can run for a
short time while the coordinators cannot reach each other. CPU and scan usage
that counted against a quota starts from zero when another coordinator takes
over.

## Failure of a coordinator

The queries of a coordinator that fails are lost. A client that asks for the
results of a lost query receives the HTTP status `410 Gone` with the error
`COORDINATOR_UNAVAILABLE`, and must run the query again. While a coordinator
only does not respond, the client receives `503 Service Unavailable`, and Trino
clients try again.

The other coordinators continue to run their queries and to accept new ones. The
workers free the resources of the lost queries after `task.client.timeout`.

## Shutting down a coordinator

Use the [graceful shutdown](/admin/graceful-shutdown) API on a coordinator to
stop it without losing queries. The coordinator sends new queries to another
coordinator, finishes the queries it runs, and then stops. Only if no other
coordinator accepts queries, it rejects them with the HTTP status `503`.

Configure the health check of the load balancer to request
`/v1/info/coordinator`, which returns `200` only while a coordinator accepts new
queries. A coordinator that starts returns `200` after it knows another
coordinator, or after 15 seconds if there is none.

## Limitations

- A transaction that a client starts with `START TRANSACTION` exists on one
  coordinator only. Clients that use explicit transactions need a load balancer
  with sticky sessions. A coordinator that shuts down does not wait for
  transactions that run no query, and they are lost when it stops.
