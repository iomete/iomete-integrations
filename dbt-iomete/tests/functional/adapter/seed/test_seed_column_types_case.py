"""Seeds whose column_types keys differ from the CSV header only by case."""
import pytest
from dbt.tests.util import get_relation_columns, relation_from_name, run_dbt, write_file

_ZIP_CSV = "id,zip\n1,00123\n"


def _properties(**column_types):
    return {"version": 2, "seeds": [{"name": name, "config": {"column_types": types}}
                                    for name, types in column_types.items()]}


def _rows(project, name):
    return project.run_sql(f"select * from {relation_from_name(project.adapter, name)}", fetch="all")


def _columns(project, name):
    return [(column, dtype) for column, dtype, _ in get_relation_columns(project.adapter, name)]


class TestSeedColumnTypesInAnotherCase:
    @pytest.fixture(scope="class")
    def seeds(self):
        return {
            "leading_zero.csv": _ZIP_CSV,
            "not_inferred.csv": "id,amount\n1,5\n",
            "exact_key.csv": _ZIP_CSV,
            "bom_and_delimiter.csv": "\ufeffzip;id\n00123;1\n",
            "seeds.yml": _properties(
                leading_zero={"Zip": "string"},
                not_inferred={"Amount": "decimal(10,2)"},
                exact_key={"ZIP": "bigint", "zip": "string"},
                bom_and_delimiter={"Zip": "string"},
            ),
        }

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"seeds": {"test": {"bom_and_delimiter": {"+delimiter": ";"}}}}

    @pytest.fixture(scope="class")
    def seeded(self, project):
        run_dbt(["seed"])

    def test_leading_zeros_stay(self, project, seeded):
        assert _rows(project, "leading_zero") == [(1, "00123")]

    def test_type_that_dbt_would_not_infer_applies(self, project, seeded):
        assert _columns(project, "not_inferred") == [("amount", "decimal(10,2)"), ("id", "bigint")]

    def test_exact_key_wins(self, project, seeded):
        assert _rows(project, "exact_key") == [(1, "00123")]

    def test_header_is_read_like_dbt_core_reads_it(self, project, seeded):
        assert _rows(project, "bom_and_delimiter") == [("00123", 1)]


class TestSeedColumnTypesInPackage:
    @pytest.fixture(scope="class", autouse=True)
    def package(self, project_root):
        package = project_root.mkdir("local_package")
        write_file("name: local_package\nversion: '1.0'\nseed-paths: [seeds]\n", package, "dbt_project.yml")
        seeds = package.mkdir("seeds")
        write_file(_ZIP_CSV, seeds, "package_seed.csv")
        write_file("seeds:\n  - name: package_seed\n    config: {column_types: {Zip: string}}\n", seeds, "seeds.yml")

    @pytest.fixture(scope="class")
    def packages(self):
        return {"packages": [{"local": "local_package"}]}

    def test_leading_zeros_stay(self, project):
        run_dbt(["deps"])
        run_dbt(["seed"])

        assert _rows(project, "package_seed") == [(1, "00123")]


class TestSeedColumnTypesConflict:
    @pytest.fixture(scope="class")
    def seeds(self):
        return {"conflict.csv": _ZIP_CSV, "seeds.yml": _properties(conflict={"Zip": "string"})}

    def test_two_keys_for_one_column_fail_before_the_table_is_dropped(self, project):
        run_dbt(["seed"])
        write_file("seeds:\n  - name: conflict\n    config: {column_types: {Zip: string, ZIP: bigint}}\n",
                   project.project_root, "seeds", "seeds.yml")

        results = run_dbt(["seed"], expect_pass=False)

        assert "two column_types keys for the CSV column 'zip': 'Zip' and 'ZIP'" in results[0].message
        assert _rows(project, "conflict") == [(1, "00123")]
