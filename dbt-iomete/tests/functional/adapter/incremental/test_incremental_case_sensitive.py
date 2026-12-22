"""A column renamed only by case is a new column when spark.sql.caseSensitive is true."""
import pytest
from dbt.tests.util import get_relation_columns, relation_from_name, run_dbt

_MODEL = """
{{{{ config(
    materialized='incremental',
    unique_key='id',
    incremental_strategy='{strategy}',
    on_schema_change='{on_schema_change}',
    merge_update_columns={merge_update_columns}
) }}}}

{{% if is_incremental() %}}
select 2 as id, 20 as X union all select 3 as id, 30 as X
{{% else %}}
select 1 as id, 1 as x union all select 2 as id, 2 as x
{{% endif %}}
"""


def _model(strategy, on_schema_change, merge_update_columns=None):
    return _MODEL.format(strategy=strategy, on_schema_change=on_schema_change,
                         merge_update_columns=merge_update_columns)


class TestIncrementalCaseSensitive:
    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target):
        return {**dbt_profile_target, "server_side_parameters": {"spark.sql.caseSensitive": "true"}}

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "merge_append_new.sql": _model("merge", "append_new_columns"),
            "append_append_new.sql": _model("append", "append_new_columns"),
            "delete_insert_append_new.sql": _model("delete+insert", "append_new_columns"),
            "overwrite_append_new.sql": _model("insert_overwrite", "append_new_columns"),
            "merge_sync.sql": _model("merge", "sync_all_columns"),
            "merge_fail.sql": _model("merge", "fail"),
            "merge_ignore.sql": _model("merge", "ignore"),
            "delete_insert_ignore.sql": _model("delete+insert", "ignore"),
            "merge_update_old_name.sql": _model("merge", "append_new_columns", ["x"]),
        }

    @pytest.fixture(scope="class")
    def second_run(self, project):
        run_dbt(["run"])
        return {result.node.name: result for result in run_dbt(["run"], expect_pass=False)}

    @staticmethod
    def _rows(project, model, columns):
        relation = relation_from_name(project.adapter, model)
        return project.run_sql(f"select {columns} from {relation} order by {columns}", fetch="all")

    @pytest.mark.parametrize("model, rows", [
        ("merge_append_new", [(1, 1, None), (2, 2, 20), (3, None, 30)]),
        ("append_append_new", [(1, 1, None), (2, None, 20), (2, 2, None), (3, None, 30)]),
        ("delete_insert_append_new", [(1, 1, None), (2, None, 20), (3, None, 30)]),
        ("overwrite_append_new", [(2, None, 20), (3, None, 30)]),
    ])
    def test_append_new_columns_adds_the_column_and_keeps_the_old_one(self, project, second_run, model, rows):
        assert second_run[model].status == "success", second_run[model].message
        assert self._rows(project, model, "id, x, X") == rows

    def test_sync_all_columns_adds_the_column_and_drops_the_old_one(self, project, second_run):
        assert second_run["merge_sync"].status == "success", second_run["merge_sync"].message
        assert [name for name, _, _ in get_relation_columns(project.adapter, "merge_sync")] == ["X", "id"]
        assert self._rows(project, "merge_sync", "id, X") == [(1, None), (2, 20), (3, 30)]

    def test_fail_reports_the_schemas_as_out_of_sync(self, project, second_run):
        assert second_run["merge_fail"].status == "error"
        assert "are out of sync" in second_run["merge_fail"].message
        assert self._rows(project, "merge_fail", "id, x") == [(1, 1), (2, 2)]

    @pytest.mark.parametrize("model", ["merge_ignore", "delete_insert_ignore"])
    def test_ignore_fails_before_any_row_changes(self, project, second_run, model):
        assert second_run[model].status == "error"
        assert "is missing columns that exist in" in second_run[model].message
        assert ": x." in second_run[model].message
        assert self._rows(project, model, "id, x") == [(1, 1), (2, 2)]

    def test_merge_update_column_in_the_old_case_is_not_skipped(self, project, second_run):
        assert second_run["merge_update_old_name"].status == "error"
        assert self._rows(project, "merge_update_old_name", "id, x") == [(1, 1), (2, 2)]
