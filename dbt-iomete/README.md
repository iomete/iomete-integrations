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

Rows that `insert_overwrite` or `delete+insert` replaces also lose their old value in that
column. If you need those values, keep returning the column from the model.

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

Changing only the case of a column name does not count as a rename by default. See
[Column name case](#column-name-case).

### Column name case

By default, `amount` and `AMOUNT` are the same column, just as they are in Spark. If you change
only the case of a column name in a model or snapshot, the existing column keeps its data and
keeps receiving values.

If you need them to be two different columns, set `spark.sql.caseSensitive` to `true` in your
profile:

```yaml
      server_side_parameters:
        spark.sql.caseSensitive: "true"
```

dbt then treats a change of case like any other rename. For example, when the table has `amount`
and your model now returns `AMOUNT`:

| Setting | What happens |
| --- | --- |
| `on_schema_change: ignore` or `fail` | The run fails and the table stays as it is. |
| `on_schema_change: append_new_columns` | `AMOUNT` is added. `amount` stays, with `NULL` for new rows. |
| `on_schema_change: sync_all_columns` | `AMOUNT` is added, and `amount` is dropped with its data. |
| Snapshots | `AMOUNT` is added. `amount` stays, with `NULL` for new rows. |

With `true`, also write the names in `check_cols`, `merge_update_columns` and a seed's
`column_types` in their exact case. `merge_exclude_columns` always ignores case.

#### Before you change this setting

Make sure every model returns its columns in the same case as its table. dbt does not warn you
about a difference, and after you switch to `true` the next run can:

- drop a column and its data, if the model uses `sync_all_columns`
- add duplicate rows, if the column is the `unique_key`
- write rows to a different partition, if the column is a partition column

Before you switch back to `false`, check for tables that have both `amount` and `AMOUNT`. Spark
cannot tell them apart anymore, so queries on either name fail.

#### Good to know

- Set the value in your profile, not in a hook. dbt reads it only once per command.
- dbt applies the setting to column names only. Spark also uses it to look up temporary views
  and some tables, so write the names of tables, views and schemas in their exact case too.
- Changing the case of a field inside a struct always counts as a type change.
- dbt unit tests always ignore case, and dbt packages may not follow the setting.

### Column descriptions

With `persist_docs` on for columns, dbt skips the description of a column that the table does not
have and shows a warning. It does not check the fields inside a struct, so a description of a
field that does not exist still fails the run, after the data is written.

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

#### Add or remove a snapshot column

When you remove a column from the snapshot query, the table keeps the column and its history, and
new rows get `NULL` in it. If `check_cols` lists the column, remove it there too, or the run fails.

When you add a column that a `check` snapshot compares, every row gets a new version. If the
snapshot also sets `updated_at` and its values have not changed since the last run, that run can
fail.

#### Change `hard_deletes`

If you switch from `new_record` to another value, keep any custom `dbt_is_deleted` name in
`snapshot_meta_column_names`. Without it, dbt can miss deletions if you switch back later.

For more information, consult [the docs](https://iomete.com/resources/integrations/dbt/getting-started-with-iomete-dbt).
