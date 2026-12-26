# Local file system support

Trino includes support to access a local file system with a catalog using the
Delta Lake, Hive, Hudi, or Iceberg connectors. The local file system must be a
local mount point for a shared file system available on all cluster nodes.

Support for local file system is not enabled by default, but can be activated by
setting the `fs.local.enabled` property to `true` in your catalog configuration
file.

## General configuration

Use the following properties to configure general aspects of local file system
support:

:::{list-table}
:widths: 40, 60
:header-rows: 1

* - Property
  - Description
* - `fs.local.enabled`
  - Activate the support for local file system access. Defaults to `false`. Set
    to `true` to use local file system and enable all other properties.
* - `local.location`
  - Plain file system path, not a URI, to the root of the shared file system on
    all nodes, for example `/storage/datalake`.

:::

## Location schemes

Locations can use the `local://` or the `file://` scheme. Paths in both schemes
are relative to `local.location`. For example, with
`local.location=/storage/datalake`, the locations `local:///default/table1` and
`file:///default/table1` are both the directory
`/storage/datalake/default/table1`.

A `file://` location is therefore not an absolute path on the node. With
`local.location=/data/warehouse`, the location `file:///data/warehouse` is the
directory `/data/warehouse/data/warehouse`.

Locations outside of `local.location` are rejected.

## Example

The following example displays the related section from a
`etc/catalog/example.properties` catalog configuration using the Hive connector.
The coordinator and all worker nodes have an external storage mounted at
`/storage/datalake`.

```properties
connector.name=hive
...
fs.local.enabled=true
local.location=/storage/datalake
```

Creating a schema named `default` results in the path
`/storage/datalake/default`. Tables within that schema result in separated
directories such as `/storage/datalake/default/table1`.

## Limitations

- Delta Lake commits create transaction log files with hard links. The mount
  must support hard links and fail to create a link when the target exists.
