import pytest
from dbt.tests.adapter.incremental.test_incremental_merge_exclude_columns import (
    BaseMergeExcludeColumns,
)
from dbt.tests.util import relation_from_name, run_dbt

_MODELS__MERGE_WITHOUT_UPDATE_COLUMNS = """
{{{{ config(materialized='incremental', unique_key='id', on_schema_change='append_new_columns', {columns}) }}}}

{{% if is_incremental() %}}
select 1 as id, 'new' as msg union all select 2 as id, 'new' as msg
{{% else %}}
select 1 as id, 'old' as msg{removed_col}
{{% endif %}}
"""


class TestMergeExcludeColumns(BaseMergeExcludeColumns):
    pass


class TestMergeWithoutUpdateColumns:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "merge_exclude_every_column.sql": _MODELS__MERGE_WITHOUT_UPDATE_COLUMNS.format(
                columns="merge_exclude_columns=['id', 'msg']", removed_col=""),
            "merge_update_removed_column.sql": _MODELS__MERGE_WITHOUT_UPDATE_COLUMNS.format(
                columns="merge_update_columns=['removed_col']", removed_col=", 'gone' as removed_col"),
        }

    @pytest.mark.parametrize("model", ["merge_exclude_every_column", "merge_update_removed_column"])
    def test_matched_rows_stay_and_new_rows_are_inserted(self, project, model):
        run_dbt(["run", "--select", model])
        run_dbt(["run", "--select", model])

        relation = relation_from_name(project.adapter, model)
        rows = project.run_sql(f"select id, msg from {relation} order by id", fetch="all")
        assert rows == [(1, "old"), (2, "new")]
