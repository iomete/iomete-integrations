import pytest
from dbt.tests.util import run_dbt, run_dbt_and_capture

_TABLE_MODEL = """
{{ config(materialized='table', file_format=var('file_format', 'iceberg')) }}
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
