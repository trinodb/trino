# OCI Object Storage file system support

Trino includes a native implementation to access [Oracle Cloud Infrastructure
(OCI) Object
Storage](https://docs.oracle.com/en-us/iaas/Content/Object/Concepts/objectstorageoverview.htm)
with a catalog using the Delta Lake, Hive, Hudi, or Iceberg connectors.

Enable the native implementation with `fs.oci.enabled=true` in your
catalog properties file.

## General configuration

Use the following properties to configure general aspects of OCI Object
Storage file system support:

:::{list-table}
:widths: 40, 60
:header-rows: 1

* - Property
  - Description
* - `fs.oci.enabled`
  - Activate the native implementation for OCI Object Storage support.
    Defaults to `false`. Set to `true` to use OCI Object Storage and enable all
    other properties.
* - `oci.namespace`
  - Object Storage namespace for locations that do not include one. See
    [](oci-locations).
* - `oci.region`
  - Identifier of the OCI region to connect to, for example `us-ashburn-1`.
    Trino uses the standard Object Storage endpoint of the region. Required for
    `API_KEY` authentication unless `oci.endpoint` is set. For the other
    authentication types, defaults to the region of the instance that runs
    Trino. Not to be set together with `oci.endpoint`.
* - `oci.endpoint`
  - Optional URL for the OCI Object Storage endpoint. Configure this property
    if your storage is accessed using a URL other than the standard endpoint of
    the region, for example `https://objectstorage.example.com`. Not to be set
    together with `oci.region`.
* - `oci.streaming.part-size`
  - Part size for OCI Object Storage streaming upload. Values between `5MB` and
    `256MB` are valid. Defaults to `32MB`.
* - `oci.max-connections`
  - Maximum number of connections to OCI Object Storage. Defaults to `500`.
* - `oci.connect-timeout`
  - Maximum time [duration](prop-type-duration) allowed for connection
    establishment. Defaults to `10s`.
* - `oci.read-timeout`
  - Maximum time [duration](prop-type-duration) allowed for socket reads before
    timing out. Defaults to `60s`.
:::

(oci-locations)=
## Locations

Use locations in one of the following forms:

- `oci://<bucket>@<namespace>/<object-name>` includes the Object Storage
  namespace of the bucket.
- `oci://<bucket>/<object-name>` uses the namespace configured with
  `oci.namespace`.

Each tenancy has one [Object Storage
namespace](https://docs.oracle.com/en-us/iaas/Content/Object/Tasks/understandingnamespaces.htm),
and bucket names are unique within a namespace. With `oci.namespace` set to the
namespace of the tenancy, the second form works for all buckets of the tenancy.
A namespace in the location takes precedence over `oci.namespace`.

Use the same form for all locations of a table. Trino does not convert one form
into the other.

## Authentication

Use the following properties to configure the authentication to OCI Object
Storage:

:::{list-table}
:widths: 40, 60
:header-rows: 1

* - Property
  - Description
* - `oci.auth-type`
  - Authentication type to use for OCI Object Storage access. Required.
    Supported values are:

    * `API_KEY`: signs requests with the [API signing
      key](https://docs.oracle.com/en-us/iaas/Content/API/Concepts/apisigningkey.htm)
      of an OCI user, configured with the `oci.api-key.*` properties.
    * `WORKLOAD_IDENTITY`: uses the Kubernetes service account of the Trino
      pods on OCI Kubernetes Engine (OKE). See [](oci-workload-identity).
    * `INSTANCE_PRINCIPAL`: uses the identity of the compute instance that runs
      Trino. See [](oci-instance-principal).
* - `oci.api-key.tenancy-id`
  - OCID of the tenancy. Required for `API_KEY` authentication.
* - `oci.api-key.user-id`
  - OCID of the user. Required for `API_KEY` authentication.
* - `oci.api-key.fingerprint`
  - Fingerprint of the API signing key. Required for `API_KEY` authentication.
* - `oci.api-key.private-key`
  - API signing private key in PEM format. Not to be set together with
    `oci.api-key.private-key-file`.
* - `oci.api-key.private-key-file`
  - Path to the file on each node that contains the API signing private key in
    PEM format. Not to be set together with `oci.api-key.private-key`.
* - `oci.api-key.passphrase`
  - Passphrase of the API signing private key, if the key is encrypted.
:::

`API_KEY` authentication requires exactly one of `oci.api-key.private-key` and
`oci.api-key.private-key-file`.

IAM policies must give `manage` access to objects and `read` access to buckets
to the OCI user, the workload, or the dynamic group used for authentication.
Trino needs the `read` access to buckets to complete multipart uploads.

(oci-workload-identity)=
### Workload identity

Use `oci.auth-type=WORKLOAD_IDENTITY` to authenticate with the [workload
identity](https://docs.oracle.com/en-us/iaas/Content/ContEng/Tasks/contenggrantingworkloadaccesstoresources.htm)
of the Trino pods on OKE. Workload identity requires an OKE enhanced cluster.
The Trino pods must be able to reach the [instance metadata
service](https://docs.oracle.com/en-us/iaas/Content/Compute/Tasks/gettingmetadata.htm)
at `169.254.169.254`.

Grant the Kubernetes service account of the Trino pods access with IAM policy
statements such as the following. `<namespace-name>` is the Kubernetes
namespace of the service account:

```text
Allow any-user to read buckets in compartment <compartment-name> where all {
request.principal.type = 'workload',
request.principal.namespace = '<namespace-name>',
request.principal.service_account = '<service-account-name>',
request.principal.cluster_id = '<cluster-ocid>'}

Allow any-user to manage objects in compartment <compartment-name> where all {
request.principal.type = 'workload',
request.principal.namespace = '<namespace-name>',
request.principal.service_account = '<service-account-name>',
request.principal.cluster_id = '<cluster-ocid>'}
```

If the bucket is in a different compartment than the cluster, the cluster also
needs a [workload
mapping](https://docs.oracle.com/en-us/iaas/Content/ContEng/Tasks/contenggrantingworkloadaccesstoresources.htm#contenggrantingworkloadaccesstoresources-multitenant-java)
from the Kubernetes namespace of the service account to the compartment of the
bucket.

(oci-instance-principal)=
### Instance principal

Use `oci.auth-type=INSTANCE_PRINCIPAL` to authenticate as the compute instances
that run Trino, using [instance
principals](https://docs.oracle.com/en-us/iaas/Content/Identity/Tasks/callingservicesfrominstances.htm).
Add the instances to a [dynamic
group](https://docs.oracle.com/en-us/iaas/Content/Identity/Tasks/managingdynamicgroups.htm),
for example with a matching rule that includes all instances in a compartment:

```text
instance.compartment.id = '<compartment-ocid>'
```

Grant the dynamic group access with IAM policy statements such as the
following:

```text
Allow dynamic-group <dynamic-group-name> to read buckets in compartment <compartment-name>
Allow dynamic-group <dynamic-group-name> to manage objects in compartment <compartment-name>
```

## Limitations

The OCI Object Storage file system does not support the following features:

- Server-side encryption with customer-provided keys (SSE-C). Objects use the
  encryption configured for the bucket.
- Vended credentials from an Iceberg REST catalog.

OCI Object Storage answers with status `404` both for a missing object and for
an object that the configured principal is not allowed to access. Trino
therefore reports an object that it is not allowed to read as missing.

Objects in [Archive
Storage](https://docs.oracle.com/en-us/iaas/Content/Archive/Concepts/archivestorageoverview.htm)
must be restored before Trino can read them. Trino lists archived objects like
any other object, and a query that reads one fails.

:::{note}
Trino aborts a multipart upload when a write fails, but an upload can remain in
the bucket if a node fails during the write. Add an [Object Lifecycle
Management](https://docs.oracle.com/en-us/iaas/Content/Object/Tasks/usinglifecyclepolicies.htm)
rule to the bucket that deletes uncommitted multipart uploads.
:::
