import pytest
from dbt.tests.util import run_dbt, run_dbt_and_capture

_TABLE_MODEL = """
{{ config(materialized='table', file_format=var('file_format', 'iceberg')) }}
select 1 as id
"""

_PROVIDER_COLUMN_MODEL = """
{{ config(materialized='table', partition_by=['Provider']) }}
select 1 as id, 'a' as Provider
"""

_PROVIDER_COLUMN_SNAPSHOT = """
{% snapshot provider_snapshot %}
{{ config(target_schema=schema, unique_key='id', strategy='check', check_cols='all', partition_by=['Provider']) }}
select 1 as id, '{{ var("v", "a") }}' as Provider
{% endsnapshot %}
"""

_RENAME_HOOK_MODEL = """
{{ config(
    materialized='table',
    pre_hook="{% if var('rename', false) %}alter table {{ this }} rename to {{ this.schema }}.{{ this.identifier }}_bak{% endif %}"
) }}
select 1 as id
"""

_SNAPSHOT = """
{% snapshot existing_parquet %}
{{ config(target_schema=schema, unique_key='id', strategy='check', check_cols='all') }}
select 1 as id
{% endsnapshot %}
"""


class TestTableReplacesByExistingFormat:
    @pytest.fixture(scope="class")
    def models(self):
        return {"format_table.sql": _TABLE_MODEL}

    def _provider(self, project):
        rows = project.run_sql(f"describe extended {project.test_schema}.format_table", fetch="all")
        return next(row[1].strip().lower() for row in rows if row[0].strip() == "Provider")

    def test_table_replaces_by_existing_format(self, project):
        run_dbt(["run", "--vars", "{file_format: parquet}"])
        assert self._provider(project) == "parquet"

        _, logs = run_dbt_and_capture(["--debug", "run"])
        assert "drop table if exists" in logs
        assert self._provider(project) == "iceberg"

        _, logs = run_dbt_and_capture(["--debug", "run"])
        assert "drop table if exists" not in logs
        assert self._provider(project) == "iceberg"


class TestSnapshotRejectsExistingNonIcebergTable:
    @pytest.fixture(scope="class")
    def snapshots(self):
        return {"existing_parquet.sql": _SNAPSHOT}

    def test_snapshot_rejects_existing_non_iceberg_table(self, project):
        project.run_sql(f"create table {project.test_schema}.existing_parquet using parquet as select 1 as id")

        results = run_dbt(["snapshot"], expect_pass=False)
        assert "is in another format than 'iceberg'" in results[0].message


class TestProviderColumnIsNotTheFormat:
    @pytest.fixture(scope="class")
    def models(self):
        return {"provider_column.sql": _PROVIDER_COLUMN_MODEL}

    @pytest.fixture(scope="class")
    def snapshots(self):
        return {"provider_snapshot.sql": _PROVIDER_COLUMN_SNAPSHOT}

    def test_iceberg_table_with_a_provider_partition_is_replaced_in_place(self, project):
        run_dbt(["run"])

        _, logs = run_dbt_and_capture(["--debug", "run"])
        assert "drop table if exists" not in logs

    def test_snapshot_accepts_an_iceberg_target_with_a_provider_partition(self, project):
        run_dbt(["snapshot"])
        run_dbt(["snapshot", "--vars", "{v: b}"])

        rows = project.run_sql(f"select Provider from {project.test_schema}.provider_snapshot", fetch="all")
        assert sorted(row[0] for row in rows) == ['a', 'b']


class TestPreHookRenamingTheTarget:
    @pytest.fixture(scope="class")
    def models(self):
        return {"renamed_by_hook.sql": _RENAME_HOOK_MODEL}

    def test_table_builds_after_a_pre_hook_renames_the_existing_table(self, project):
        run_dbt(["run"])
        run_dbt(["run", "--vars", "{rename: true}"])

        tables = {row[1] for row in project.run_sql(f"show tables in {project.test_schema}", fetch="all")}
        assert {"renamed_by_hook", "renamed_by_hook_bak"} <= tables
