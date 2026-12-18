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
      # optional: parallelism for listing relations in a schema (default 100)
      list_relations_threads: 100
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

`list_relations_threads` controls how many relations dbt describes in parallel when it
lists a schema (via `describe extended`). It is independent of the global `threads`
setting used to build models, so you can keep `threads` low while still listing schemas
with many tables quickly. It defaults to `100`; lower it if the data plane is under load,
or omit it entirely to use the default.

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
than source position, and a target column missing from the current model result receives
`NULL`.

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

For more information, consult [the docs](https://iomete.com/docs/guides/dbt/getting-started-with-iomete-dbt).
