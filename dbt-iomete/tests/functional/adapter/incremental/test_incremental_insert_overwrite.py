import pytest
from dbt.tests.util import run_dbt

_MODEL = """
{{{{ config(materialized='incremental', incremental_strategy='insert_overwrite', file_format='iceberg'{partition}) }}}}
{{% if is_incremental() %}}
select 2 as id, 'b' as p union all select 3 as id, 'c' as p
{{% else %}}
select 1 as id, 'a' as p union all select 2 as id, 'b' as p union all select 9 as id, 'b' as p
{{% endif %}}
"""


class TestIncrementalInsertOverwrite:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "overwrite_partitioned.sql": _MODEL.format(partition=", partition_by='p'"),
            "overwrite_unpartitioned.sql": _MODEL.format(partition=""),
        }

    def _rows(self, project, model):
        return [tuple(row) for row in project.run_sql(
            f"select id, p from {project.test_schema}.{model} order by id", fetch="all"
        )]

    def test_insert_overwrite(self, project):
        run_dbt(["run"])
        run_dbt(["run"])

        assert self._rows(project, "overwrite_partitioned") == [(1, 'a'), (2, 'b'), (3, 'c')]
        assert self._rows(project, "overwrite_unpartitioned") == [(2, 'b'), (3, 'c')]
