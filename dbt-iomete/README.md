<p align="center">
  <img
    src="https://iomete.com/resources/logo-black.svg"
    alt="iomete logo"
    width="300"
    align="middle"
  />
  &nbsp;&nbsp;&nbsp;
  <img
    src="https://raw.githubusercontent.com/dbt-labs/dbt/ec7dee39f793aa4f7dd3dae37282cc87664813e4/etc/dbt-logo-full.svg"
    alt="dbt logo"
    width="180"
    align="middle"
  />
</p>
<p align="center">
  <a href="https://github.com/iomete/iomete-integrations/actions/workflows/dbt-iomete-release.yml">
    <img src="https://github.com/iomete/iomete-integrations/actions/workflows/dbt-iomete-release.yml/badge.svg" alt="Release Badge"/>
  </a>
</p>

## dbt-iomete

The `dbt-iomete` package contains all the code enabling dbt to work with iomete.

This adapter is forked from the [dbt-spark](https://github.com/dbt-labs/dbt-spark)

## Getting started

### Installation

```shell
pip install dbt-iomete
```

Alternatively, you can install the package from GitHub with:

```shell
pip install "git+https://github.com/iomete/iomete-integrations.git#subdirectory=dbt-iomete"
```

### Profile Setup

```yaml
iomete:
  target: dev
  outputs:
    dev:
      type: iomete
      host: <host>
      port: 443
      https: true # or http
      dataplane: <iomete_dataplane>
      domain: <iomete_domain>
      lakehouse: <serverless_lakehouse_name>
      catalog: <catalog_name>
      schema: <database_name>
      user: "{{ env_var('DBT_IOMETE_USER_NAME') }}"
      token: "{{ env_var('DBT_IOMETE_TOKEN') }}"
      # optional: Spark settings applied to the dbt session
      server_side_parameters:
        spark.sql.shuffle.partitions: "200"
      # optional: connection retries and network timeouts (defaults shown)
      connect_retries: 0
      connect_timeout: 120
      retry_all: false
      request_timeout: 120
      fetch_timeout: 3600
```

`server_side_parameters` applies Spark settings to every dbt session, the same as
running `SET key=value` at the start of the session.

By default, dbt-iomete sets `spark.sql.thriftServer.incrementalCollect` to `false`, so a
failing `SELECT` in a hook fails the model. If a macro fetches a very large result with
`run_query` and hits the `spark.driver.maxResultSize` limit, you can turn it back on.
A `SELECT` in a hook that fails while running, such as
`select raise_error('...')`, can then pass silently again.

```yaml
      server_side_parameters:
        spark.sql.thriftServer.incrementalCollect: "true"
```

`connect_retries` is how many times dbt tries again when it cannot open a connection
because the lakehouse is not ready (HTTP 502, 503 or 504, for example while it starts) or
does not answer. It defaults to `0`. `connect_timeout` is the number of seconds dbt waits
between those attempts. Despite its name, it is not a network timeout. It defaults to
`120`. Set `retry_all: true` to also retry errors that are not HTTP errors. dbt never
retries any other HTTP error, such as a rejected login (HTTP 401 or 403) or a lakehouse
that was not found (HTTP 404), because trying again cannot fix it.

`request_timeout` is how many seconds dbt waits for the lakehouse to answer a single
request before it fails with an error. It defaults to `120`. `fetch_timeout` does the same
for requests that fetch query results and defaults to `3600`. Neither timeout limits how
long a query may run: dbt starts each query in the background and checks on it until it
finishes, so each request normally gets an answer within seconds. The timeouts only stop
dbt from waiting forever when the lakehouse goes silent, for example after a network drop.
They count the time without any data from the lakehouse, so an answer that is still
arriving is never cut off.

`fetch_timeout` is longer because, with `spark.sql.thriftServer.incrementalCollect` turned
on, Spark runs a `SELECT` while dbt fetches its results, so a single fetch can take as long
as the whole query.

### Compute sizing

dbt does not need a large driver. We recommend one with at least **4 GiB** of memory, so the
default `driver-small` node type is a good place to start. Anything smaller can run out of
memory partway through a run.

We have tested this with projects of up to 100 models. If yours is larger, or if several dbt
runs or other users share the same compute cluster, go one size up. Executors depend on how
much data your models process, and
[Node Type Sizing](https://iomete.com/resources/user-guide/node-types/node-type-sizing) can
help you choose them.

If you are on IOMETE 4.1.0 or earlier, also set `spark.driver.memoryOverheadFactor` to `0.4`
in the compute cluster's Spark config, so the driver has enough memory outside the Java heap.

### Incremental strategies

IOMETE incremental models use Iceberg tables. Choose a strategy with the
`incremental_strategy` config:

| Strategy | Behavior |
| --- | --- |
| `merge` (default) | Updates rows that match the `unique_key` and inserts new rows. |
| `append` | Inserts every row from the current run without changing existing rows. |
| `delete+insert` | Deletes rows that match the current run's `unique_key` values, then inserts every row from the current run. |
| `insert_overwrite` | Replaces the affected partitions, or the whole table when `partition_by` is not set. |

#### Use `delete+insert` for duplicate keys

Use `delete+insert` when one run can return several rows with the same `unique_key`.
Spark rejects those rows during a `merge`, but `delete+insert` keeps them. If you omit
`unique_key`, this strategy behaves like `append`.

The delete and insert are separate statements, so the operation is not atomic. If the insert
fails after the delete succeeds, rerun the model or perform a full refresh to restore the
missing rows. Also note that `incremental_predicates` apply only to the delete. The insert
still writes every row from the current run.

#### Replace partitions with `insert_overwrite`

Use `insert_overwrite` when each run returns the complete contents of every partition it
updates. Rows already stored in an affected partition are removed, even if the current model
result does not contain replacements for them.

For example, this model replaces only the calendar days returned by the current run:

```sql
{{ config(
    materialized='incremental',
    incremental_strategy='insert_overwrite',
    partition_by='days(event_time)'
) }}

select event_id, event_time, payload
from {{ ref('events') }}
{% if is_incremental() %}
where event_time >= current_date() - interval 1 day
{% endif %}
```

Partitions absent from the result stay unchanged. Iceberg hidden partition transforms such
as `days(event_time)` and `bucket(16, event_id)` are supported. If you omit `partition_by`,
the current result replaces every row in the target table.

The overwrite is one atomic Iceberg operation. Values map to target columns by name rather
than source position.

#### Remove or rename a column

With the default `on_schema_change: ignore`, dbt leaves the table's columns as they are. If
the model no longer returns a column that the table has, for example after you remove or
rename it, the incremental run fails and names the missing columns. This applies to every
strategy.

To keep the column and write `NULL` to it for new rows, set `append_new_columns`:

```sql
{{ config(
    materialized='incremental',
    on_schema_change='append_new_columns'
) }}
```

Use `sync_all_columns` to drop the column from the table instead, or run the model with
`--full-refresh` to rebuild the table.

`sync_all_columns` also changes column types. Iceberg allows only some type changes, such as
`int` to `bigint`, `float` to `double` or a larger `decimal` precision. Any other change, such
as `int` to `string`, fails the run with Iceberg's error. Types are changed before columns are
added or dropped, so a refused change leaves the columns as they were. On Spark 4, all type
changes of a run go in one statement, so they all apply or none do. On Spark 3.5, each type
change runs on its own, so changes made before the refused one stay. To make a change Iceberg
refuses, run the model with `--full-refresh`, or cast the column in the model to its current
type. A project that overrides how column types change must override both
`alter_column_type`, used for one change, and `alter_column_types`, used for several changes
on Spark 4.

`sync_all_columns` drops removed columns last. Iceberg refuses to drop a column that the
table's partitioning, sort order or identifier fields use. That run fails after the type
changes and new columns are applied, and every re-run fails the same way. Keep the column in
the model, or first remove it from the table's partitioning, sort order or identifier fields.

By default, a column renamed only by case, for example from `id` to `ID`, is still the same
column, so none of this applies to it. See
[Column names that differ only by case](#column-names-that-differ-only-by-case).

### Column names that differ only by case

Whether `amount` and `AMOUNT` are the same column depends on the Spark session setting
`spark.sql.caseSensitive`, and dbt-iomete follows it. With `false`, the Spark default, dbt-iomete
ignores case when it matches a model's columns to its table. With `true`, it uses dbt's exact
comparison, so a column renamed only by case is a removed column and a new one. To change the
setting, add it to `server_side_parameters` in your profile.

For example, this is what happens when the table has `amount` and the model now returns
`AMOUNT`:

| | `false` (default) | `true` |
| --- | --- | --- |
| `on_schema_change: ignore` | Values go into `amount`. | The run fails before any data changes and names `amount` as missing. |
| `on_schema_change: append_new_columns` | Values go into `amount`. | `AMOUNT` is added. `amount` stays, and new rows get `NULL` in it. |
| `on_schema_change: sync_all_columns` | Values go into `amount`. Its type still changes when the model changes it. | `AMOUNT` is added. `amount` is dropped with its values. |
| `on_schema_change: fail` | Values go into `amount`. The run fails only if the type also changed. | The run fails. |
| Snapshot | Values go into `amount`. | `AMOUNT` is added. `amount` stays, and new rows get `NULL` in it. |

Seeds follow the same rule. If a `column_types` key differs from the CSV header only by case,
the type applies with `false`. With `true`, dbt warns that it ignores the key and infers the type.
A key in the exact case always wins, and with `false` a seed fails before its table is dropped if
two other keys match the same CSV column.

With `persist_docs` on for columns, a description also follows the setting. dbt skips a
description whose column the table does not have, and warns you about it. It checks the top-level
column only, so a description of a field that a struct does not have still fails the run after the
data is written.

`merge_update_columns` and `merge_exclude_columns` ignore case with both values. With `true`,
Spark still rejects a `merge_update_columns` name in the wrong case, so the run fails. The same
goes for a snapshot's `check_cols`: with `true`, write each name in the case the snapshot query
returns.

#### Change the setting on an existing project

Before you change `false` to `true`, make every model return its columns in the same case as its
table. Names that worked together until now become two columns on the next run, and dbt does not
warn you:

- `sync_all_columns` drops the old column and its history.
- If the column is the `unique_key`, existing rows no longer match, and the run can add
  duplicate rows.
- If the column is a partition column, new rows can go to a different partition.

Before you change `true` back to `false`, look for tables that have both spellings of a name. In
a table with both `x` and `X`, Spark rejects either name as ambiguous once the setting is
`false`.

#### Limits

- dbt-iomete reads the setting when it first needs it and keeps that value until the dbt command
  ends. If a hook changes the setting during the run, dbt-iomete does not notice.
- A field renamed only by case inside a struct counts as a type change with both values.
- dbt unit tests always ignore case. With `true`, a unit test can pass for a name that Spark
  rejects when the model runs.
- dbt packages compare column names in their own code, which may not follow the setting.
- Case is not always ignored for non-ASCII letters, such as the Turkish `İ`.
- The setting covers column names only. Table, view and schema names follow the settings of the
  catalog.

### Snapshots

Every `dbt snapshot` run merges its changes into the snapshot table, even when the source
has not changed since the last run. On Iceberg, each merge commits a new table snapshot, so
a snapshot scheduled every few minutes adds table snapshots and metadata files on every run.
This matches how dbt-spark and dbt-databricks behave.

If you run snapshots on a schedule, enable
[Table Maintenance](https://iomete.com/resources/user-guide/table-maintenance/overview) for
the snapshot tables and keep the **Expire Snapshots** operation on, so old table snapshots
are removed regularly.

Expire Snapshots does not remove old `metadata.json` files. To limit those, set the Iceberg
metadata properties through the `tblproperties` config:

```sql
{{ config(
    tblproperties={
      'write.metadata.delete-after-commit.enabled': 'true',
      'write.metadata.previous-versions-max': '100'
    }
) }}
```

The config applies when the snapshot table is created. For an existing table, set the
properties once with `alter table`:

```sql
alter table my_schema.my_snapshot set tblproperties (
  'write.metadata.delete-after-commit.enabled' = 'true',
  'write.metadata.previous-versions-max' = '100'
)
```

#### Remove a column from a snapshot

When the snapshot query no longer returns a column, the column stays in the snapshot table with
its history, and new rows get `NULL` in it. Remove the column from `check_cols` too if it is
listed there, or the run fails.

A new column in a `check` snapshot that compares it gives every row a new version. If the
snapshot also sets `updated_at` and those values have not changed since the last run, the new
versions get the same ID as the old ones and the run can fail.

#### Change `hard_deletes` on an existing snapshot

If you switch `hard_deletes` from `new_record` to another value, keep a custom `dbt_is_deleted`
name in `snapshot_meta_column_names`. Without it, dbt-iomete cannot find the column and writes
`NULL` to it for new rows. If you later return to `new_record`, dbt does not record deletions of
those rows.

For more information, consult [the docs](https://iomete.com/docs/guides/dbt/getting-started-with-iomete-dbt).
