# Rolling upgrade

With [](/admin/coordinator-high-availability), you can upgrade a cluster without
downtime. Nodes of the old and the new version are part of the same cluster
during the upgrade, and the capacity moves from one version to the other as you
replace the nodes.

## Cohorts

Nodes of the same version form a *cohort*. A query runs on the coordinator and
the workers of one cohort only, so that different versions never exchange data.
All cohorts share the following:

- One address. Every coordinator answers requests for the queries of all
  cohorts, and the load balancer does not need to know about cohorts.
- One Web UI, which shows the queries of all cohorts.
- One set of [resource group](/admin/resource-groups) limits.

To roll out a change that does not change the version, such as a new
configuration or a new Java version, set a different `node.cohort` on the new
nodes.

### `node.cohort`

- **Type:** {ref}`prop-type-string`
- **Default value:** none

Label that separates nodes of the same version into cohorts. The ID of a cohort
is the version of its nodes, followed by `:` and the label if there is one, for
example `480` or `480:blue`.

## How cohorts share new queries

A coordinator that receives a new query chooses a cohort for it, and forwards
the query if it belongs to another cohort. Each cohort gets new queries in
proportion to the number of its active workers. A cohort without workers, or
without a coordinator that accepts queries, gets none. Only dedicated workers
count, so leave `node-scheduler.include-coordinator` at `false`. The load
balancer can therefore keep sending the same number of requests to every coordinator.

An operator can change the share of a cohort with the API.

## API

An upgrade needs three requests, which a script or a Kubernetes operator can
send to any coordinator. Changing the cohorts requires permission to write
[system information](system-file-auth-system-information), and reading them
requires permission to read it.

### List cohorts

`GET /v1/cluster/cohorts` returns the current state of each cohort:

```json
[
  {
    "id": "480",
    "version": "480",
    "coordinators": 1,
    "workers": 9,
    "activeQueries": 41,
    "effectiveWeight": 90.0,
    "state": "ACTIVE"
  },
  {
    "id": "481",
    "version": "481",
    "coordinators": 1,
    "workers": 1,
    "activeQueries": 4,
    "effectiveWeight": 10.0,
    "state": "ACTIVE"
  }
]
```

:::{list-table}
:widths: 25, 75
:header-rows: 1

* - Field
  - Description
* - `id`
  - ID of the cohort.
* - `version`, `label`
  - Version, and value of `node.cohort`, if set.
* - `coordinators`, `workers`
  - Number of active nodes. Nodes that shut down do not count.
* - `activeQueries`
  - Number of queries that are not finished, including waiting ones. Missing
    when a coordinator of the cohort does not answer.
* - `weight`
  - Percentage of new queries that an operator set, if any.
* - `effectiveWeight`
  - Percentage of new queries that the cohort gets now.
* - `state`
  - `ACTIVE`, `UNAVAILABLE` when the cohort has no active coordinator or no
    active worker, `DRAINING` when an operator stopped new queries, or `DRAINED`
    when a draining cohort has no queries left.
:::

### Change a cohort

`PUT /v1/cluster/cohort/{id}` changes how many new queries a cohort gets. Every
request replaces the previous one for the cohort:

- `{"weight": 5}` sends 5% of the new queries to the cohort, regardless of the
  number of its workers. The value is between `0` and `100`. If all available
  cohorts have a weight, or the weights add up to more than 100, the weights are
  relative to each other, and a cohort without a weight gets no new queries.
- `{"state": "DRAINING"}` stops new queries. The cohort finishes the queries it
  has.
- `{}` removes the change. The cohort follows the number of its workers again.

```shell
curl -X PUT -H 'X-Trino-User: admin' -H 'Content-Type: application/json' \
    -d '{"weight": 5}' https://trino.example.com/v1/cluster/cohort/481
```

Trino does not work around these decisions. If no other cohort can run queries,
new queries fail with the HTTP status `503`.

The coordinators keep the changes in memory, and pass them on to coordinators
that start later. The change of a cohort is lost when all coordinators stop, or
when the cohort had no nodes for a minute. If you go back to a version that was
drained less than a minute ago, or that still has nodes, remove its change with
`{}`.

### Shut down a node

`PUT /v1/info/state` with the body `"SHUTTING_DOWN"` stops a worker or a
coordinator after it finished its work. See [](/admin/graceful-shutdown).

## Upgrade a cluster

The following steps upgrade a cluster with two coordinators from version 480 to
version 481:

1. Shut down one coordinator, and start it again with the new version. It has no
   workers yet, and forwards all new queries to the other coordinator.
2. Start one worker with the new version, or replace one. The new version now
   gets its share of the queries.
3. Optionally, set a low `weight` for cohort `481`, and watch the queries of the
   new version. To go back, drain cohort `481`, or set the weight to `0`.
4. Replace the workers one by one, or in groups: shut down an old worker, and
   start a new one.
5. Before you shut down the last workers of the old version, drain cohort `480`,
   and wait until its state is `DRAINED`. Otherwise, a query of the cohort can
   wait for workers that do not come back, and fails after
   `query-manager.required-workers-max-wait`, which is five minutes by default.
6. Shut down the remaining nodes of the old version, and start the last
   coordinator with the new version.

## Limitations

- A query can use the memory and the CPUs of its own cohort only. In the middle
  of the upgrade this is about half of the cluster, so the largest queries can
  fail or take longer. Start additional workers for the time of the upgrade if
  this is a problem.
- While each version has only one coordinator, the queries of a version are lost
  when its coordinator fails. Run two coordinators of each version to keep one
  available.
- Statements with a transaction that a client starts explicitly run on the
  coordinator that receives them, regardless of the cohort.
- The `system.runtime.nodes` table lists the nodes of one cohort, the one that
  runs the query. The list of workers in the Web UI shows the cohort of the
  coordinator that answers.
- The Web UI of each version only works with the coordinators of that version.
  Use sticky sessions for the path `/ui` if the load balancer supports it, or
  reload the page when it does not work.
- The list of queries leaves out the queries of the other version when the
  versions describe a query differently. All other requests for these queries
  work.
- Both versions must include coordinator high availability, and have it enabled.
- The cohorts share the metadata of the data sources. Check the release notes
  for changes to table formats and views that an older version cannot read.
