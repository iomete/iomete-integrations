## Unreleased
- Added support for Python 3.13 and 3.14. Python 3.10 to 3.12 remain supported.
- Fixed incremental models and snapshots that could lose data when dbt failed to read an existing table's details at the start of a run, for example after a dropped connection. dbt then treated the table as missing and rebuilt it from scratch. dbt now reads a table's details only when a model needs them, and if that read fails, the model fails with the error instead of rebuilding the table. `dbt docs generate` leaves out the columns of a table it cannot read, with a warning.
- Reduced the load dbt puts on the compute at the start of every run. Before running anything, dbt opened a separate Spark session for every table in every schema of the project, which could overload the Spark driver on schemas with many tables. It now reads only the table names, so runs on large projects also start sooner.
- Fixed snapshots sometimes failing with `macro 'dbt_macro__create_schema' takes not more than 1 argument(s)` even though their target schema existed.
- Snapshots run faster: they no longer check whether their target schema exists, since dbt already creates missing schemas before any model runs.
- Removed the `list_relations_threads` profile setting, which is no longer needed. Profiles that still set it keep working; dbt ignores the value.
- Removed the `provider`, `is_iceberg`, `table_fields` and `describe_table_rows` attributes from dbt-iomete relations. Custom macros that read them now see them as undefined; use `adapter.get_provider(relation)` for the table format and `adapter.get_columns_in_relation(relation)` for its columns.
- Fixed `dbt docs generate` failing with `Catalog <name> does not support views` on catalogs without view support, a regression since 1.8.2.
- Fixed: a `SELECT` in a pre-hook or post-hook that fails while running, such as `select raise_error('...')`, now fails the model instead of passing silently.
- `server_side_parameters` in the profile now takes effect. Before, dbt-iomete accepted the setting but never sent it to Spark, so it had no effect. The Spark settings listed there now apply to every dbt session. You can also use it to change dbt-iomete's defaults, such as `spark.sql.thriftServer.incrementalCollect`, which is now `false` by default. A setting Spark does not allow per session, such as `spark.driver.memory`, now makes the connection fail with Spark's error message.
- Fixed overlapping runs of the same incremental SQL model or snapshot silently merging each other's data. Each run now stages its changes in its own session temporary view. If two runs write the same table at once, one may fail with an Iceberg commit conflict; rerun it. Python incremental models are not covered by this fix.
- Fixed failed snapshots leaving a `<snapshot>__dbt_tmp` view in the target schema. Views left by earlier versions are not removed; drop them manually.
- Fixed dbt unit tests failing to create their temporary view.
- Documented that every snapshot run creates an Iceberg table snapshot, and how to clean them up.
- An incremental model with `on_schema_change: ignore`, the default, now fails when it no longer returns a column that the existing table has, as dbt documents. Before, the run passed and new rows got `NULL` in that column, so a renamed column silently stopped receiving values. Runs that passed this way now fail with a message that names the missing columns. To keep a removed column and write `NULL` to it for new rows, set `on_schema_change: append_new_columns`.
- Fixed incremental models with `on_schema_change: ignore` writing `NULL` to a column whose name changed only in case, for example from `id` to `ID`. The column now keeps receiving values, since Spark by default matches column names regardless of case.
- Fixed `on_schema_change: sync_all_columns` leaving the table half-changed when a type change is one Iceberg refuses, such as `int` to `string`. Before, the new columns were added and the removed ones dropped before the type change failed, so every re-run failed the same way. Type changes now run first, so a refused change fails the run with Iceberg's error and leaves the columns as they were. On Spark 4, all type changes of a run apply together or not at all. On Spark 3.5 they run one at a time, so changes made before the refused one stay. Iceberg still decides which type changes are allowed.
- Fixed incremental models losing a column's data, or failing, when the model renamed the column only by case, for example from `amount` to `AMOUNT`, while Spark ignores case, as it does by default. With `on_schema_change: sync_all_columns`, dbt dropped the column with its data and added it again empty. With `append_new_columns`, the run failed because the column already existed. With `fail`, the run stopped with a false `out of sync` error. The column now keeps its values, and with `sync_all_columns` its type still changes when the model changes it. `fail` still reports a type change of the renamed column.
- Fixed `on_schema_change: append_new_columns` and `sync_all_columns` failing to add, drop or change the type of a column whose name must be quoted in Spark SQL, such as `order` or `line total`.
- Fixed dbt hanging forever when the lakehouse stops answering, for example after a short network drop or when a server accepts the connection but never replies. dbt now fails with an error that names the timeout it hit, or says the connection was lost if the network dropped first. Two new profile settings set how long dbt waits for a single answer: `request_timeout` (default 120 seconds) and `fetch_timeout` (default 3600 seconds), which applies only while fetching query results. Neither limits how long a query may run; see the README.
- Fixed connection errors always showing `Failed to connect. Make sure lakehouse is in non-terminated state and credentials (user/password) are correct`, whatever the cause. dbt now says whether authentication failed (HTTP 401/403), the lakehouse was not found at the configured lakehouse and dataplane (HTTP 404), the lakehouse is not ready yet, for example still starting (HTTP 502/503/504), or it did not answer. Any other HTTP error shows its status and the start of the response body. A lakehouse that is not ready or does not answer is retried under `connect_retries`.
- Fixed an empty error message when the connection to the lakehouse was lost while a query ran, for example when the driver restarted or ran out of memory. The error now names the lakehouse and the cause.
- dbt-iomete now follows the Spark setting `spark.sql.caseSensitive` when it matches column names. With `false`, the default, it ignores case. With `true`, it compares names exactly, as 1.12.0 did. An incremental model that renames a column only by case then gets a new column with `append_new_columns` and `sync_all_columns`, and fails with `ignore` and `fail`. A snapshot also gets a new column. Before you change this setting on an existing project, read the warnings in the README.
- Fixed `merge` updating every column when the model leaves it no column to update, for example when `merge_exclude_columns` lists all of them. Matched rows now stay as they are, and new rows are still inserted.
- Fixed snapshots adding a new version of every row on every run when a `check_cols` name differed from the table's column only by case, for example `Amount` and `amount`. Only rows with changed values now get a new version. Duplicate versions that earlier runs added are not removed; delete them manually.
- Fixed snapshots failing on every run after the snapshot query renamed a column only by case, for example from `amount` to `AMOUNT`. Values now keep going into the existing column.
- Fixed snapshots failing after a column was removed from the snapshot query. The column now stays in the snapshot table, and new rows get `NULL` in it.
- Fixed snapshots with `hard_deletes: new_record` failing from the second run when the custom `dbt_is_deleted` name contained a capital letter.
- Fixed snapshots failing after `hard_deletes` changed from `new_record` to `ignore` or `invalidate`. New rows now get `'False'` in the `dbt_is_deleted` column, so deletions are still recorded if you change back to `new_record`. If you gave that column a custom name, keep the name in the config while you use another value.
- Fixed seeds ignoring a `column_types` key that differed from the CSV header only by case, so that a value such as `00123` could load as `123`. The configured type now applies, so the next `dbt seed` may create the column with that type instead of the inferred one. If two keys match the same CSV column only by case, the seed fails before its table is dropped.
- Fixed models, seeds and snapshots with `persist_docs` on for columns failing when the YAML describes a column that the table does not have. The run failed after the data was written, so running an `append` model again could add the same rows twice. dbt now skips the description with a warning.
- dbt-iomete now requires `dbt-adapters>=1.25.0`, up from 1.24.5. The new minimum also stops `on_schema_change: sync_all_columns` from dropping every column when dbt cannot read the model's columns.

## dbt-iomete 1.12.0 (Nov 5, 2026)
- Upgraded `dbt-core` from 1.8 to 1.12 (1.12.6). dbt-iomete now requires `dbt-adapters>=1.24.5` and `dbt-common>=1.37.5`.
- Bumped `protobuf` from 5.29.6 to 6.33.6, the 6.x line that dbt-core 1.12 requires.
- Dropped support for Python 3.9, which dbt-core 1.12 no longer supports. The adapter now requires Python 3.10+ and supports up to Python 3.12.
- Snapshots support the snapshot configs added in dbt 1.9: `snapshot_meta_column_names`, `dbt_valid_to_current`, `hard_deletes: new_record`, and a list `unique_key`.

## dbt-iomete 1.8.3 (Sep 4, 2026)
- Added the `delete+insert` incremental strategy. On an incremental run it deletes the target rows whose unique key appears in the temporary view, then inserts every source row. Unlike `merge`, it accepts a source with duplicate unique keys. The two statements are not atomic — see the README.
- Added the `insert_overwrite` incremental strategy for Iceberg tables. A model with `partition_by` replaces only the partitions present in the current result, including hidden transforms such as `days(ts)`; a model without `partition_by` replaces every row. The overwrite is a single atomic Iceberg statement, and values map to target columns by name, so a target column missing from the model gets NULL.

## dbt-iomete 1.8.2 (Aug 25, 2026)
- Removed the IOMETE schema-service HTTP dependency for relation metadata. `list_relations_without_caching` now reads metadata directly from Spark — `show tables`/`show views` plus a `describe extended` per relation — instead of calling the schema-service REST API.
- The per-relation `describe extended` calls fan out in parallel, controlled by the new `list_relations_threads` profile setting (default 100), which is independent of dbt's global `threads`. This keeps listing fast for schemas with many tables without raising the thread count used to build models.
- The `IOMETE_DBT_SCHEMA_TIMEOUT_SECONDS` environment variable (added in 1.8.1) is no longer used and can be removed from your environment, since the schema-service HTTP call it configured has been removed.

## dbt-iomete 1.8.1 (Jun 25, 2026)
- Increased the schema-service HTTP request timeout from 10s to 120s so large catalogs no longer time out while fetching metadata. The value is overridable via the `IOMETE_DBT_SCHEMA_TIMEOUT_SECONDS` environment variable.

## dbt-iomete 1.8.0 (Jun 25, 2026)
- Upgraded `dbt-core` from 1.7 to 1.8 (1.8.9) and adopted the new `dbt-adapters` (>=1.10.0) package that 1.8 split out of dbt-core; bumped `dbt-common` to >=1.13.0.
- Bumped `protobuf` to 5.29.6, resolving CVE-2026-0994.
- Dropped support for Python 3.7 and 3.8; the adapter now requires Python 3.9+ and supports up to Python 3.12.
- Fixed the integration and functional test suites to work with dbt 1.8.

## dbt-iomete 1.7.9 (May 8, 2025)
- Added support for table properties via `tblproperties` config.
- Added support for predicates in incremental models via `incremental_predicates` config.
- Fixed an issue with the merge and append strategies where columns removed from the model were not handled correctly.

## dbt-iomete 1.7.8 (May 6, 2025)
- Fixed dbt-common lib issue

## dbt-iomete 1.7.7 (May 5, 2025)
- Add explicit multi catalog support and fix snapshot apart from default catalog
- Add multiple unique key support for incremental tables

## dbt-iomete 1.7.6 (May 1, 2025)
- Fixed incremental models with on_schema_change set as sync_all_columns

## dbt-iomete 1.7.5 (Mar 10, 2025)
- Fixed type not getting marked as `view` for relations that are views
- Fixed model execution marked as OK even if the model fails

## dbt-iomete 1.7.4 (Jan 20, 2025)
- Added Domain and multi catalog support
- Fixed Incremental table creation flow
- Fixed test cases
- Added Python support till v3.11

## dbt-iomete 1.7.3 (Oct 10, 2024)
- Added Data Plane parameter for profile

## dbt-iomete 1.7.2 (Nov 24, 2023)
- Minor fixes in incremental executions.

## dbt-iomete 1.7.1 (Nov 14, 2023)
- `dbt` version upgraded to 1.7.0
- Added support to python models

## dbt-iomete 1.7.0 (Oct 20, 2023)
- Upgraded `py-hive-iomete` library to version 1.3.0
- Removed `workspace_id`, additional parameters like scheme, port is supported now

## dbt-iomete 1.5.0 (Feb 13, 2023)
- Upgraded `py-hive-iomete` library to version 1.1.0
- Replaced `account_number` config with `workspace_id`
- Remove password support, personal access tokens should be used instead

## dbt-iomete 1.4.0 (Nov 13, 2022)
- Multiple `describe table` calls are replaced by a single API call. In the DBT run, you will see a big improvement in the completion time. Especially if a database contains many  tables.

## dbt-iomete 1.2.0 (Nov 13, 2022)
- Full schema sync works with Iceberg tables as well

## dbt-iomete 1.1.0 (Nov 7, 2022)
Update iomete connection parameters and improve error messaging

- Improve error messaging
- Update profile template to reflect the new iomete parameters
- moved to py-hive-iomete from py-hive
- changed cluster parameter to lakehouse

## dbt-iomete 1.0.2 (Sep 20, 2022)
- `profile_template.yml` Updated according to previous release 1.0.1

## dbt-iomete 1.0.1 (Sep 18, 2022)
- Added new connection parameter `account_number`, based on new format of Lakehouse JDBC connection url.
To enable the Lakehouse connection, you need to add the account_number parameter to the ~/.dbt/profiles.yml file.
Follow profile [documentation](https://docs.iomete.com/docs/profile-setup)

## dbt-iomete 1.0.0 (May 25, 2022)
- dbt-iomete adapter implemented and released ([here](https://github.com/iomete/dbt-iomete/commit/e692dfb8b59ff699ee546ecef7ae46388e2352f5))