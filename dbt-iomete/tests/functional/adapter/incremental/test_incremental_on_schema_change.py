import pytest
from dbt.tests.adapter.incremental.test_incremental_on_schema_change import (
    BaseIncrementalOnSchemaChange
)
from dbt.tests.adapter.incremental.fixtures import (
    _MODELS__INCREMENTAL_SYNC_REMOVE_ONLY,
    _MODELS__INCREMENTAL_IGNORE,
    _MODELS__INCREMENTAL_SYNC_REMOVE_ONLY_TARGET,
    _MODELS__INCREMENTAL_IGNORE_TARGET,
    _MODELS__INCREMENTAL_FAIL,
    _MODELS__INCREMENTAL_SYNC_ALL_COLUMNS,
    _MODELS__INCREMENTAL_APPEND_NEW_COLUMNS_REMOVE_ONE,
    _MODELS__A,
    _MODELS__INCREMENTAL_APPEND_NEW_COLUMNS_TARGET,
    _MODELS__INCREMENTAL_APPEND_NEW_COLUMNS,
    _MODELS__INCREMENTAL_SYNC_ALL_COLUMNS_TARGET,
    _MODELS__INCREMENTAL_APPEND_NEW_COLUMNS_REMOVE_ONE_TARGET
)
from dbt.tests.util import (
    check_relations_equal,
    get_relation_columns,
    relation_from_name,
    run_dbt
)

_MODELS__INCREMENTAL_IGNORE_REMOVE_ONE = """
{{ config(materialized='incremental', unique_key='id', on_schema_change='ignore') }}

{% if is_incremental() %}
select 2 as id, 'b' as keep_col
{% else %}
select 1 as id, 'a' as keep_col, 'x' as dropped_col
{% endif %}
"""

_MODELS__INCREMENTAL_SYNC_REFUSED_TYPE = """
{{ config(materialized='incremental', unique_key='id', on_schema_change='sync_all_columns') }}

{% if is_incremental() %}
select 2 as id, 'two' as x, 'y' as added_col
{% else %}
select 1 as id, 1 as x, 'old' as removed_col
{% endif %}
"""

_MODELS__INCREMENTAL_SYNC_WIDENED_TYPE = """
{{ config(materialized='incremental', unique_key='id', on_schema_change='sync_all_columns') }}

{% if is_incremental() %}
select 2 as id, cast(2 as bigint) as x, 'y' as added_col
{% else %}
select 1 as id, 1 as x, 'old' as removed_col
{% endif %}
"""

_MODELS__INCREMENTAL_SYNC_WIDENED_AND_REFUSED_TYPES = """
{{ config(materialized='incremental', unique_key='id', on_schema_change='sync_all_columns') }}

{% if is_incremental() %}
select 2 as id, cast(2 as bigint) as a, 'two' as b
{% else %}
select 1 as id, 1 as a, 1 as b
{% endif %}
"""

_MODELS__INCREMENTAL_SYNC_DROPS_PARTITION_COLUMN = """
{{ config(materialized='incremental', unique_key='id', on_schema_change='sync_all_columns', partition_by=['p']) }}

{% if is_incremental() %}
select 2 as id, cast(2 as bigint) as a, 'b' as added_col
{% else %}
select 1 as id, 1 as a, 'x' as p
{% endif %}
"""

_MODELS__INCREMENTAL_RENAMED_BY_CASE = """
{{{{ config(materialized='incremental', unique_key='id', on_schema_change='{on_schema_change}') }}}}

{{% if is_incremental() %}}
select 2 as id, {new_x} as X
{{% else %}}
select 1 as id, 1 as x
{{% endif %}}
"""

class TestIncrementalMergeOnSchemaChange(BaseIncrementalOnSchemaChange):
    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {
            "models": {
                "+incremental_strategy": "merge",
                "+file_format": "iceberg",
            }
        }


# Model names carry a per-strategy prefix so the classes do not collide under xdist.
class BaseRenamedOnSchemaChange:
    prefix: str
    strategy: str

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {
            "models": {
                "+incremental_strategy": self.strategy,
                "+file_format": "iceberg",
            }
        }

    @pytest.fixture(scope="class")
    def models(self):
        p = self.prefix
        return {
            f"{p}_sync_remove_only.sql": _MODELS__INCREMENTAL_SYNC_REMOVE_ONLY,
            f"{p}_ignore.sql": _MODELS__INCREMENTAL_IGNORE,
            f"{p}_sync_remove_only_target.sql": _MODELS__INCREMENTAL_SYNC_REMOVE_ONLY_TARGET,
            f"{p}_ignore_target.sql": _MODELS__INCREMENTAL_IGNORE_TARGET,
            f"{p}_fail.sql": _MODELS__INCREMENTAL_FAIL,
            f"{p}_sync_all_columns.sql": _MODELS__INCREMENTAL_SYNC_ALL_COLUMNS,
            f"{p}_append_new_columns_remove_one.sql": _MODELS__INCREMENTAL_APPEND_NEW_COLUMNS_REMOVE_ONE,
            "model_a.sql": _MODELS__A,
            f"{p}_append_new_columns_target.sql": _MODELS__INCREMENTAL_APPEND_NEW_COLUMNS_TARGET,
            f"{p}_append_new_columns.sql": _MODELS__INCREMENTAL_APPEND_NEW_COLUMNS,
            f"{p}_sync_all_columns_target.sql": _MODELS__INCREMENTAL_SYNC_ALL_COLUMNS_TARGET,
            f"{p}_append_new_columns_remove_one_target.sql": _MODELS__INCREMENTAL_APPEND_NEW_COLUMNS_REMOVE_ONE_TARGET,
        }

    def run_twice_and_assert(self, include, compare_source, compare_target, project):
        # dbt run (twice)
        run_args = ["run"]
        if include:
            run_args.extend(("--select", include))
        results_one = run_dbt(run_args)
        assert len(results_one) == 3

        results_two = run_dbt(run_args)
        assert len(results_two) == 3

        check_relations_equal(project.adapter, [compare_source, compare_target])

    def run_case(self, case, project):
        model = f"{self.prefix}_{case}"
        target = f"{model}_target"
        self.run_twice_and_assert(f"model_a {model} {target}", model, target, project)

    def test_run_incremental_ignore(self, project):
        self.run_case("ignore", project)

    def test_run_incremental_append_new_columns(self, project):
        self.run_case("append_new_columns", project)
        self.run_case("append_new_columns_remove_one", project)

    def test_run_incremental_sync_all_columns(self, project):
        self.run_case("sync_all_columns", project)
        self.run_case("sync_remove_only", project)

    def test_run_incremental_fail_on_schema_change(self, project):
        select = f"model_a {self.prefix}_fail"
        run_dbt(["run", "--models", select, "--full-refresh"])
        results_two = run_dbt(["run", "--models", select], expect_pass=False)
        assert "Compilation Error" in results_two[1].message


class TestIncrementalAppendOnSchemaChange(BaseRenamedOnSchemaChange):
    prefix = "incremental_append"
    strategy = "append"


class TestIncrementalDeleteInsertOnSchemaChange(BaseRenamedOnSchemaChange):
    prefix = "incremental_delete_insert"
    strategy = "delete+insert"


class TestIncrementalInsertOverwriteOnSchemaChange(BaseRenamedOnSchemaChange):
    prefix = "incremental_insert_overwrite"
    strategy = "insert_overwrite"

    # one partition per id: the second run's new ids must not replace the rows from the first
    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {
            "models": {
                "+incremental_strategy": self.strategy,
                "+file_format": "iceberg",
                "+partition_by": "id",
            }
        }


# A column missing from the model fails under 'ignore', whatever the strategy.
class BaseIgnoreRemovedColumn:
    strategy: str

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {
            "models": {
                "+incremental_strategy": self.strategy,
                "+file_format": "iceberg",
            }
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {f"{self.prefix}_ignore_remove_one.sql": _MODELS__INCREMENTAL_IGNORE_REMOVE_ONE}

    def test_removed_column_fails(self, project):
        run_dbt(["run"])
        results = run_dbt(["run"], expect_pass=False)

        assert "is missing columns that exist in" in results[0].message
        assert ": dropped_col." in results[0].message


class TestIncrementalMergeIgnoreRemovedColumn(BaseIgnoreRemovedColumn):
    prefix = "merge"
    strategy = "merge"


class TestIncrementalAppendIgnoreRemovedColumn(BaseIgnoreRemovedColumn):
    prefix = "append"
    strategy = "append"


class TestIncrementalDeleteInsertIgnoreRemovedColumn(BaseIgnoreRemovedColumn):
    prefix = "delete_insert"
    strategy = "delete+insert"


class TestIncrementalInsertOverwriteIgnoreRemovedColumn(BaseIgnoreRemovedColumn):
    prefix = "insert_overwrite"
    strategy = "insert_overwrite"


class TestIncrementalSyncAllColumnsTypeChange:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "sync_refused_type.sql": _MODELS__INCREMENTAL_SYNC_REFUSED_TYPE,
            "sync_widened_type.sql": _MODELS__INCREMENTAL_SYNC_WIDENED_TYPE,
            "sync_widened_and_refused_types.sql": _MODELS__INCREMENTAL_SYNC_WIDENED_AND_REFUSED_TYPES,
            "sync_drops_partition_column.sql": _MODELS__INCREMENTAL_SYNC_DROPS_PARTITION_COLUMN,
        }

    def test_refused_type_change_fails_before_changing_the_table(self, project):
        run_dbt(["run", "--select", "sync_refused_type"])
        columns_before = get_relation_columns(project.adapter, "sync_refused_type")

        results = run_dbt(["run", "--select", "sync_refused_type"], expect_pass=False)

        assert "Cannot change column type" in results[0].message
        assert get_relation_columns(project.adapter, "sync_refused_type") == columns_before

    def test_widened_type_change_applies_every_change(self, project):
        run_dbt(["run", "--select", "sync_widened_type"])
        run_dbt(["run", "--select", "sync_widened_type"])

        columns = [(name, dtype) for name, dtype, _ in get_relation_columns(project.adapter, "sync_widened_type")]
        assert columns == [("added_col", "string"), ("id", "int"), ("x", "bigint")]

    def test_type_changes_are_atomic_on_spark_4(self, project):
        run_dbt(["run", "--select", "sync_widened_and_refused_types"])

        results = run_dbt(["run", "--select", "sync_widened_and_refused_types"], expect_pass=False)

        assert "Cannot change column type" in results[0].message
        spark_version = project.run_sql("select version()", fetch="one")[0]
        widened_type = "int" if int(spark_version.split(".")[0]) >= 4 else "bigint"
        columns = [(name, dtype) for name, dtype, _ in
                   get_relation_columns(project.adapter, "sync_widened_and_refused_types")]
        assert columns == [("a", widened_type), ("b", "int"), ("id", "int")]


    def test_refused_drop_fails_after_the_other_changes(self, project):
        run_dbt(["run", "--select", "sync_drops_partition_column"])

        results = run_dbt(["run", "--select", "sync_drops_partition_column"], expect_pass=False)

        assert "Cannot find source column for partition field" in results[0].message
        columns = [(name, dtype) for name, dtype, _ in
                   get_relation_columns(project.adapter, "sync_drops_partition_column")]
        assert columns == [("a", "bigint"), ("added_col", "string"), ("id", "int"), ("p", "string")]


class TestIncrementalColumnRenamedOnlyByCase:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "renamed_by_case_sync.sql": _MODELS__INCREMENTAL_RENAMED_BY_CASE.format(
                on_schema_change="sync_all_columns", new_x="cast(2 as bigint)"),
            "renamed_by_case_append.sql": _MODELS__INCREMENTAL_RENAMED_BY_CASE.format(
                on_schema_change="append_new_columns", new_x="2"),
            "renamed_by_case_ignore.sql": _MODELS__INCREMENTAL_RENAMED_BY_CASE.format(
                on_schema_change="ignore", new_x="2"),
            "renamed_by_case_fail.sql": _MODELS__INCREMENTAL_RENAMED_BY_CASE.format(
                on_schema_change="fail", new_x="2"),
            "renamed_by_case_fail_type.sql": _MODELS__INCREMENTAL_RENAMED_BY_CASE.format(
                on_schema_change="fail", new_x="cast(2 as bigint)"),
        }

    @pytest.mark.parametrize("model, x_type", [("renamed_by_case_sync", "bigint"),
                                               ("renamed_by_case_append", "int"),
                                               ("renamed_by_case_ignore", "int"),
                                               ("renamed_by_case_fail", "int")])
    def test_column_keeps_its_values(self, project, model, x_type):
        run_dbt(["run", "--select", model])
        run_dbt(["run", "--select", model])

        columns = [(name, dtype) for name, dtype, _ in get_relation_columns(project.adapter, model)]
        assert columns == [("id", "int"), ("x", x_type)]
        relation = relation_from_name(project.adapter, model)
        assert project.run_sql(f"select id, x from {relation} order by id", fetch="all") == [(1, 1), (2, 2)]

    def test_fail_reports_a_type_change_of_the_renamed_column(self, project):
        run_dbt(["run", "--select", "renamed_by_case_fail_type"])
        results = run_dbt(["run", "--select", "renamed_by_case_fail_type"], expect_pass=False)

        assert "Source columns not in target: []" in results[0].message
        assert "Target columns not in source: []" in results[0].message
        assert "New column types: [{'column_name': 'x', 'new_type': 'bigint'}]" in results[0].message
