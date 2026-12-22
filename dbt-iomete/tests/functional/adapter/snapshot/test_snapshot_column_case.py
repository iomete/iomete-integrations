"""Snapshots whose model changes the case of a column name, or stops returning a column."""
import pytest
from dbt.tests.util import get_relation_columns, relation_from_name, run_dbt

_SNAPSHOT = """
{{% snapshot {name} %}}
{{{{ config(unique_key='id', strategy='check', {config}) }}}}
{{% if var('source_version', 1) == 1 %}}
{first}
{{% else %}}
{second}
{{% endif %}}
{{% endsnapshot %}}
"""


def _snapshots(*snapshots):
    return {f"{name}.sql": _SNAPSHOT.format(name=name, config=config, first=first, second=second)
            for name, config, first, second in snapshots}


_RENAMED = ("renamed", "check_cols='all'",
            "select 1 as id, 100 as amount union all select 2 as id, 200 as amount",
            "select 1 as id, 150 as AMOUNT union all select 2 as id, 200 as AMOUNT")

_RENAMED_AND_DELETED = ("renamed_and_deleted", "check_cols='all', hard_deletes='new_record'",
                        "select 1 as id, 100 as amount union all select 2 as id, 200 as amount",
                        "select 1 as id, 100 as AMOUNT")

_CHECK_COLS_IN_ANOTHER_CASE = ("check_cols_in_another_case", "check_cols=['Amount']",
                               "select 1 as id, 100 as amount union all select 2 as id, 200 as amount",
                               "select 1 as id, 150 as amount union all select 2 as id, 200 as amount")


class BaseSnapshotColumns:
    """The behavior that does not depend on spark.sql.caseSensitive, and the runs every test reads."""

    case_sensitive: str
    extra_snapshots = ()

    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target):
        return {**dbt_profile_target, "server_side_parameters": {"spark.sql.caseSensitive": self.case_sensitive}}

    @pytest.fixture(scope="class")
    def snapshots(self):
        return _snapshots(
            _RENAMED,
            _RENAMED_AND_DELETED,
            _CHECK_COLS_IN_ANOTHER_CASE,
            ("removed", "check_cols=['amount']",
             "select 1 as id, 100 as amount, 'a' as other union all select 2 as id, 200 as amount, 'b' as other",
             "select 1 as id, 150 as amount union all select 2 as id, 200 as amount"),
            ("capital_is_deleted", "check_cols=['amount'], hard_deletes='new_record', "
                                   "snapshot_meta_column_names={'dbt_is_deleted': 'Is_Deleted'}",
             "select 1 as id, 100 as amount union all select 2 as id, 200 as amount",
             "select 1 as id, 100 as amount"),
            ("quoted_names", "check_cols=['amount']",
             "select 1 as id, 100 as amount, 'a' as `back``tick`, 'b' as `line total`, 'c' as `order`",
             "select 1 as id, 150 as amount, 'd' as `back``tick`, 'e' as `line total`, 'f' as `order`"),
            *self.extra_snapshots,
        )

    @pytest.fixture(scope="class")
    def runs(self, project):
        """The results of a first run, a run without source changes and a run with them, by snapshot name."""
        return [
            {result.node.name: result for result in run_dbt(["snapshot", "--vars", f"source_version: {version}"],
                                                            expect_pass=None)}
            for version in (1, 1, 2)
        ]

    @staticmethod
    def _rows(project, runs, name, columns):
        for run in runs:
            assert run[name].status == "success", run[name].message

        relation = relation_from_name(project.adapter, name)
        return project.run_sql(f"select {columns} from {relation} order by id, dbt_valid_from", fetch="all")

    @staticmethod
    def _columns(project, name):
        return [column for column, _, _ in get_relation_columns(project.adapter, name)
                if not column.startswith("dbt_")]

    def test_removed_column_stays_and_new_rows_get_null(self, project, runs):
        assert self._rows(project, runs, "removed", "id, amount, other, dbt_valid_to is null") == [
            (1, 100, "a", False), (1, 150, None, True), (2, 200, "b", True)]
        assert self._columns(project, "removed") == ["amount", "id", "other"]

    def test_custom_is_deleted_name_with_capitals(self, project, runs):
        assert self._rows(project, runs, "capital_is_deleted", "id, amount, Is_Deleted, dbt_valid_to is null") == [
            (1, 100, "False", True), (2, 200, "False", False), (2, 200, "True", True)]

    def test_names_that_need_quoting(self, project, runs):
        assert self._rows(project, runs, "quoted_names", "amount, `back``tick`, `line total`, `order`") == [
            (100, "a", "b", "c"), (150, "d", "e", "f")]


class TestSnapshotColumnsCaseInsensitive(BaseSnapshotColumns):
    case_sensitive = "false"

    def test_check_cols_in_another_case_only_versions_changed_rows(self, project, runs):
        assert self._rows(project, runs, "check_cols_in_another_case", "id, amount, dbt_valid_to is null") == [
            (1, 100, False), (1, 150, True), (2, 200, True)]

    def test_renamed_column_keeps_receiving_values(self, project, runs):
        assert self._rows(project, runs, "renamed", "id, amount, dbt_valid_to is null") == [
            (1, 100, False), (1, 150, True), (2, 200, True)]
        assert self._columns(project, "renamed") == ["amount", "id"]

    def test_deletion_record_keeps_the_value_of_the_renamed_column(self, project, runs):
        assert self._rows(project, runs, "renamed_and_deleted",
                          "id, amount, dbt_is_deleted, dbt_valid_to is null") == [
            (1, 100, "False", True), (2, 200, "False", False), (2, 200, "True", True)]
        assert self._columns(project, "renamed_and_deleted") == ["amount", "id"]


class TestSnapshotColumnsCaseSensitive(BaseSnapshotColumns):
    case_sensitive = "true"
    extra_snapshots = [
        ("uppercase_helper_name", "check_cols=['amount']",
         "select 1 as id, 100 as amount, 'a' as DBT_CHANGE_TYPE",
         "select 1 as id, 150 as amount, 'b' as DBT_CHANGE_TYPE"),
    ]

    def test_check_cols_in_another_case_fails(self, runs):
        assert [run["check_cols_in_another_case"].status for run in runs] == ["success", "error", "error"]

    def test_renamed_column_is_a_new_column(self, project, runs):
        assert self._rows(project, runs, "renamed", "id, amount, AMOUNT, dbt_valid_to is null") == [
            (1, 100, None, False), (1, None, 150, True), (2, 200, None, False), (2, None, 200, True)]
        assert self._columns(project, "renamed") == ["AMOUNT", "amount", "id"]

    def test_deletion_record_has_no_value_for_the_renamed_column(self, project, runs):
        rows = self._rows(project, runs, "renamed_and_deleted", "id, amount, AMOUNT, dbt_is_deleted")
        assert [row for row in rows if row[0] == 2] == [(2, 200, None, "False"), (2, None, None, "True")]

    def test_own_column_named_like_a_dbt_helper_column(self, project, runs):
        assert self._rows(project, runs, "uppercase_helper_name", "amount, DBT_CHANGE_TYPE") == [
            (100, "a"), (150, "b")]


_HARD_DELETES_SWITCHED = """
{{% snapshot {name} %}}
{{{{ config(
    unique_key='id', strategy='check', check_cols=['amount'],
    hard_deletes='{second_run}' if var('source_version', 1) == 2 else 'new_record',
    snapshot_meta_column_names={{'dbt_is_deleted': 'Is_Deleted'}}
) }}}}
select 1 as id, 100 as amount
{{% if var('source_version', 1) == 1 %}}
union all select 2 as id, 200 as amount
{{% elif var('source_version', 1) == 2 %}}
union all select 2 as id, 250 as amount
{{% endif %}}
{{% endsnapshot %}}
"""


class TestSnapshotHardDeletesSwitched:
    """hard_deletes goes from new_record to another value and back."""

    @pytest.fixture(scope="class")
    def snapshots(self):
        return {f"switched_to_{value}.sql": _HARD_DELETES_SWITCHED.format(name=f"switched_to_{value}", second_run=value)
                for value in ("ignore", "invalidate")}

    @pytest.fixture(scope="class")
    def runs(self, project):
        return [
            {result.node.name: result for result in run_dbt(["snapshot", "--vars", f"source_version: {version}"],
                                                            expect_pass=None)}
            for version in (1, 2, 3)
        ]

    @pytest.mark.parametrize("name", ["switched_to_ignore", "switched_to_invalidate"])
    def test_later_deletion_is_recorded(self, project, runs, name):
        for number, run in enumerate(runs, start=1):
            assert run[name].status == "success", f"run {number}: {run[name].message}"

        relation = relation_from_name(project.adapter, name)
        rows = project.run_sql(f"select id, amount, Is_Deleted, dbt_valid_to is null from {relation} "
                               "order by id, dbt_valid_from", fetch="all")
        assert rows == [(1, 100, "False", True),
                        (2, 200, "False", False), (2, 250, "False", False), (2, 250, "True", True)]
