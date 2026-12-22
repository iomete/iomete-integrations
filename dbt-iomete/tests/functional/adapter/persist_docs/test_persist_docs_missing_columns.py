"""Column descriptions whose column the table does not have."""
import pytest
from dbt.tests.util import relation_from_name, run_dbt, run_dbt_and_capture

_MODEL = """
{{ config(materialized='incremental', incremental_strategy='append', persist_docs={'columns': true}) }}
select 1 as id, 2 as amount, named_struct('city', 'x') as address, 3 as `line total`, 4 as `a``b`
"""

_PROPERTIES = """
models:
  - name: described
    columns:
      - {name: id, description: id description}
      - {name: AMOUNT, description: amount description}
      - {name: address.city, description: city description}
      - {name: "`line total`", description: total description}
      - {name: "`a``b`", description: backtick description}
      - {name: not_there, description: missing description}
"""

_WARNING = "The following columns are specified in the schema but are not present in the database: "


class BaseDescribedColumns:
    case_sensitive: str
    missing_columns: str

    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target):
        return {**dbt_profile_target, "server_side_parameters": {"spark.sql.caseSensitive": self.case_sensitive}}

    @pytest.fixture(scope="class")
    def models(self):
        return {"described.sql": _MODEL, "schema.yml": _PROPERTIES}

    def test_missing_columns_only_warn(self, project):
        run_dbt(["run"])
        _, logs = run_dbt_and_capture(["run"])

        assert _WARNING + self.missing_columns in logs
        relation = relation_from_name(project.adapter, "described")
        assert project.run_sql(f"select count(*) from {relation}", fetch="one")[0] == 2
        comments = {row[0].strip(): row[2] for row in project.run_sql(f"describe {relation}", fetch="all")}
        assert comments["id"] == "id description"
        assert comments["line total"] == "total description"
        assert comments["a`b"] == "backtick description"
        assert (comments["amount"] == "amount description") == (self.case_sensitive == "false")


class TestDescribedColumnsCaseInsensitive(BaseDescribedColumns):
    case_sensitive = "false"
    missing_columns = "not_there"


class TestDescribedColumnsCaseSensitive(BaseDescribedColumns):
    case_sensitive = "true"
    missing_columns = "AMOUNT, not_there"
