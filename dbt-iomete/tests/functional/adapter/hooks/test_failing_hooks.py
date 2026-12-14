import pytest

from dbt.tests import util

failing_pre_hook_sql = """
{{ config(materialized='table', pre_hook="select raise_error('PRE_HOOK_FAILURE')") }}
select 1 as id
"""

failing_post_hook_sql = """
{{ config(materialized='table', post_hook="select raise_error('POST_HOOK_FAILURE')") }}
select 1 as id
"""

MODELS = {
    "failing_pre_hook.sql": failing_pre_hook_sql,
    "failing_post_hook.sql": failing_post_hook_sql,
}


class TestFailingSelectHooks:
    @pytest.fixture(scope="class")
    def models(self):
        return MODELS

    @pytest.mark.parametrize("model, marker", [
        ("failing_pre_hook", "PRE_HOOK_FAILURE"),
        ("failing_post_hook", "POST_HOOK_FAILURE"),
    ])
    def test_failing_select_in_hook_fails_model(self, project, model, marker):
        results = util.run_dbt(["run", "-s", model], expect_pass=False)

        assert results[0].status == "error"
        assert marker in results[0].message


# Control: proves the compute defers hook SELECTs, so TestFailingSelectHooks is not passing vacuously.
class TestFailingSelectHooksWithIncrementalCollect:
    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target):
        return {
            **dbt_profile_target,
            "server_side_parameters": {"spark.sql.thriftServer.incrementalCollect": "true"},
        }

    @pytest.fixture(scope="class")
    def models(self):
        return MODELS

    def test_failing_select_in_hook_is_deferred(self, project):
        util.run_dbt(["run"])
