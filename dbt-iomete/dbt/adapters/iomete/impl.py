import os
import re
from concurrent.futures import Future
from dataclasses import dataclass
from typing import Optional, List, Dict, Any, Union, Iterable, Mapping, Set, Type
import agate
from dbt.adapters.contracts.connection import AdapterResponse
from dbt.adapters.contracts.relation import RelationType
from dbt_common.exceptions import DbtRuntimeError, CompilationError

from dbt.adapters.base import AdapterConfig, PythonJobHelper, available
from dbt.adapters.base.impl import catch_as_completed
from dbt.adapters.base.relation import AdapterTrackingRelationInfo
from dbt.adapters.contracts.relation import RelationConfig
from dbt.adapters.__about__ import version as dbt_adapters_version
from dbt.adapters.sql import SQLAdapter
from dbt.adapters.iomete import SparkConnectionManager
from dbt.adapters.iomete.connections import TRANSPORT_ERRORS
from dbt.adapters.iomete import SparkRelation
from dbt.adapters.iomete import SparkColumn
from dbt.adapters.base import BaseRelation
from dbt_common.clients.agate_helper import DEFAULT_TYPE_TESTER
from dbt_common.utils import AttrDict
from dbt.adapters.events.logging import AdapterLogger
from dbt_common.utils import executor
import sentry_sdk

from dbt.adapters.iomete.__version__ import version as dbt_iomete_version
from dbt.adapters.iomete.python_job import IometeSparkJobHelper

logger = AdapterLogger("iomete")

LIST_SCHEMAS_MACRO_NAME = 'list_schemas'
LIST_TABLES_MACRO_NAME = 'list_tables'
LIST_VIEWS_MACRO_NAME = 'list_views'
FETCH_TBL_PROPERTIES_MACRO_NAME = 'fetch_tbl_properties'
GET_COLUMNS_IN_RELATION_RAW_MACRO_NAME = "get_columns_in_relation_raw"

KEY_TABLE_OWNER = 'Owner'
KEY_TABLE_STATISTICS = 'Statistics'

# Substrings in the errors Spark raises from `SHOW TABLES/VIEWS` when the schema does not exist.
# Iceberg REST catalogs report it as `NoSuchNamespaceException` instead.
SCHEMA_NOT_FOUND_MESSAGES = ("SCHEMA_NOT_FOUND", "NoSuchDatabaseException", "NoSuchNamespaceException")

VIEWS_NOT_SUPPORTED_MESSAGES = ("MISSING_CATALOG_ABILITY.VIEWS", "does not support views")
TEMP_VIEW_NOT_FOUND_MESSAGES = ("Table or view not found", "NoSuchTableException")


def _error_contains(error: Exception, messages: Iterable[str]) -> bool:
    if _caused_by_transport_error(error):
        return False
    error_message = getattr(error, "msg", None) or str(error)
    return any(message in error_message for message in messages)


def _caused_by_transport_error(error: Optional[BaseException]) -> bool:
    seen = set()

    while error is not None and id(error) not in seen:
        if isinstance(error, TRANSPORT_ERRORS):
            return True
        seen.add(id(error))
        error = error.__cause__ or error.__context__

    return False


sentry_sdk.init(
    dsn="https://a1424d21130340e4913bd8bc1b228c12@o1140336.ingest.sentry.io/4504214031695872",

    # Set traces_sample_rate to 1.0 to capture 100%
    # of transactions for performance monitoring.
    # We recommend adjusting this value in production.
    traces_sample_rate=1.0,
    attach_stacktrace=True
)


@dataclass
class SparkConfig(AdapterConfig):
    file_format: str = 'parquet'
    location_root: Optional[str] = None
    partition_by: Optional[Union[List[str], str]] = None
    clustered_by: Optional[Union[List[str], str]] = None
    buckets: Optional[int] = None
    options: Optional[Dict[str, str]] = None
    merge_update_columns: Optional[str] = None


class SparkAdapter(SQLAdapter):
    Relation = SparkRelation
    Column = SparkColumn
    ConnectionManager = SparkConnectionManager
    AdapterSpecificConfigs = SparkConfig

    _spark_major_version: Optional[int] = None
    _spark_case_sensitive: Optional[bool] = None

    @classmethod
    def date_function(cls) -> str:
        return 'current_timestamp()'

    @classmethod
    def convert_text_type(cls, agate_table, col_idx):
        return "string"

    @classmethod
    def convert_number_type(cls, agate_table, col_idx):
        decimals = agate_table.aggregate(agate.MaxPrecision(col_idx))
        return "double" if decimals else "bigint"

    @classmethod
    def convert_date_type(cls, agate_table, col_idx):
        return "date"

    @classmethod
    def convert_time_type(cls, agate_table, col_idx):
        return "time"

    @classmethod
    def convert_datetime_type(cls, agate_table, col_idx):
        return "timestamp"

    @classmethod
    def get_adapter_run_info(cls, config: RelationConfig) -> AdapterTrackingRelationInfo:
        # The base version imports dbt.adapters.<class name>, i.e. the missing dbt.adapters.spark.
        return AdapterTrackingRelationInfo(
            adapter_name=cls.type(),
            base_adapter_version=dbt_adapters_version,
            adapter_version=dbt_iomete_version,
            model_adapter_details=cls._get_adapter_specific_run_info(config),
        )

    def quote(self, identifier):
        return '`{}`'.format(identifier)

    def list_relations_without_caching(
            self, schema_relation: SparkRelation
    ) -> List[SparkRelation]:
        # `SHOW TABLES` also lists views; only `SHOW VIEWS` tells them apart.
        # dbt expects [] for a missing schema: it lists schemas it is about to create.
        try:
            table_rows = self.execute_macro(LIST_TABLES_MACRO_NAME, kwargs={"database": schema_relation})
            view_rows = self._list_views(schema_relation)
        except DbtRuntimeError as e:
            if _error_contains(e, SCHEMA_NOT_FOUND_MESSAGES):
                return []
            raise

        view_names = {row["viewName"] for row in view_rows if not row["isTemporary"]}
        table_names = {row["tableName"]
                       for row in table_rows if not row["isTemporary"] and row["tableName"] not in view_names}

        targets = [(view_name, RelationType.View) for view_name in view_names]
        targets.extend([(table_name, RelationType.Table) for table_name in table_names])

        return [
            self.Relation.create(
                database=schema_relation.database,
                schema=schema_relation.schema,
                identifier=identifier,
                type=rel_type,
            )
            for identifier, rel_type in targets
        ]

    def _list_views(self, schema_relation: SparkRelation) -> List[Any]:
        try:
            return self.execute_macro(LIST_VIEWS_MACRO_NAME, kwargs={"database": schema_relation})
        except DbtRuntimeError as e:
            if _error_contains(e, VIEWS_NOT_SUPPORTED_MESSAGES):
                return []
            raise

    @available
    def get_provider(self, relation: SparkRelation) -> Optional[str]:
        rows: AttrDict = self.execute_macro(
            GET_COLUMNS_IN_RELATION_RAW_MACRO_NAME, kwargs={"relation": relation}
        )
        return self._get_provider_from_describe(rows)

    @staticmethod
    def _get_provider_from_describe(raw_rows: AttrDict) -> Optional[str]:
        in_details = False
        for row in raw_rows:
            col_name = (row["col_name"] or "").strip()
            if col_name == "# Detailed Table Information":
                in_details = True
            elif in_details and col_name == "Provider":
                data_type = row["data_type"]
                return data_type.strip().lower() if data_type else None
        return None

    @available.parse(lambda *a, **k: 0)
    def spark_major_version(self) -> int:
        if self._spark_major_version is None:
            try:
                _, table = self.execute("select version()", fetch=True)
            except Exception as e:
                raise DbtRuntimeError(f"Could not read the Spark version with `select version()`: {e}") from e

            version = str(table.rows[0][0]) if table.rows else None
            match = re.match(r"(\d+)\.", version or "")

            if not match:
                raise DbtRuntimeError(f"Could not parse the Spark version from `select version()`: {version!r}")

            self._spark_major_version = int(match.group(1))

        return self._spark_major_version

    def spark_case_sensitive(self) -> bool:
        if self._spark_case_sensitive is None:
            try:
                _, table = self.execute("set spark.sql.caseSensitive", fetch=True)
            except Exception as e:
                raise DbtRuntimeError(f"Could not read `spark.sql.caseSensitive` from the Spark session: {e}") from e

            row = [str(value) for value in table.rows[0]] if table.rows else []
            value = row[1].lower() if len(row) == 2 else None

            if value not in ("true", "false"):
                raise DbtRuntimeError(f"Could not parse the value of `spark.sql.caseSensitive`: {row!r}")

            self._spark_case_sensitive = value == "true"

        return self._spark_case_sensitive

    @available.parse_none
    def match_column(self, name: str, column_names: Iterable[str]) -> Optional[str]:
        """Return the name in `column_names` that is the same column as `name` for Spark, if there is one."""
        if name in column_names:
            return name

        case_only_match = next(
            (column for column in column_names if column.lower() == name.lower()), None
        )

        if case_only_match is None or self.spark_case_sensitive():
            return None

        return case_only_match

    @available
    def get_top_level_column(self, sql_name: str) -> str:
        """Return the column that a name in Spark SQL refers to, for example a`b for `a``b`.field."""
        match = re.match(r"`((?:[^`]|``)+)`|([^.`]+)", sql_name)

        if match is None:
            return sql_name

        return match.group(2) or match.group(1).replace("``", "`")

    def pre_model_hook(self, config: Mapping[str, Any]) -> None:
        node = getattr(config, "model", None)
        is_seed = getattr(node, "resource_type", None) == "seed"

        # `dbt clone` calls this hook too, but never loads the CSV
        if is_seed and node.config.column_types and self.config.args.which != "clone":
            # dbt-core looks up only the CSV's own spelling when it loads the values
            header = self._read_seed_header(node) or set()
            node.config.column_types = self.match_column_types(node.config.column_types, header)

    @available.parse(lambda *a, **k: {})
    def match_column_types(
        self, column_types: Dict[str, Any], csv_columns: Iterable[str]
    ) -> Dict[str, Any]:
        """Return `column_types` with each key in the spelling of the CSV column it matches."""
        keys: Dict[str, str] = {}

        for key in column_types:
            column = self.match_column(key, csv_columns) or key

            if column != key and column in column_types:
                column = key

            if column in keys:
                raise DbtRuntimeError(
                    f"The seed has two column_types keys for the CSV column '{column}': "
                    f"'{keys[column]}' and '{key}'. Keep only one of them."
                )
            keys[column] = key

        return {column: column_types[key] for column, key in keys.items()}

    def _read_seed_header(self, seed: Any) -> Optional[Set[str]]:
        from dbt.context.providers import ProviderContext

        # The same lookup as ProviderContext.load_agate_table, which reads the CSV after this hook
        package_path = (
            os.path.join(self.config.packages_install_path, seed.package_name)
            if seed.package_name != self.config.project_name
            else "."
        )
        path = os.path.join(
            self.config.project_root, package_path, seed.original_file_path
        )

        if not os.path.exists(path):
            path = os.path.join(seed.root_path, seed.original_file_path)

        return ProviderContext._read_csv_header(path, seed.config.delimiter)

    def get_relation(
            self, database: str, schema: str, identifier: str
    ) -> Optional[BaseRelation]:
        if not self.Relation.get_default_include_policy().database:
            database = None  # type: ignore

        return super().get_relation(database, schema, identifier)

    def get_columns_in_relation(self, relation: Relation) -> List[SparkColumn]:
        is_temp_table = relation.schema is None and relation.identifier.endswith("tmp")
        if is_temp_table:
            return self._get_columns_of_temp_table(relation)

        rows: AttrDict = self.execute_macro(
            GET_COLUMNS_IN_RELATION_RAW_MACRO_NAME, kwargs={"relation": relation}
        )
        columns = self.parse_describe_extended(relation, rows)
        return columns

    def get_missing_columns(self, from_relation: Relation, to_relation: Relation) -> List[SparkColumn]:
        to_names = [column.name for column in self.get_columns_in_relation(to_relation)]

        return [column for column in self.get_columns_in_relation(from_relation)
                if self.match_column(column.name, to_names) is None]

    def assert_valid_snapshot_target_given_strategy(
            self, relation: Relation, column_names: Dict[str, str], strategy: Dict[str, Any]
    ) -> None:
        # The base check looks up this name, as configured, among the table's lowercased names.
        column_names = {key: name.lower() if key == "dbt_is_deleted" else name for key, name in column_names.items()}

        super().assert_valid_snapshot_target_given_strategy(relation, column_names, strategy)

    def _get_columns_of_temp_table(self, relation: Relation) -> List[SparkColumn]:
        try:
            desc_table_columns = self.execute_macro(
                'describe_temp_view',
                kwargs={"relation": relation}
            )

            return [SparkColumn(
                table_database= relation.database,
                table_schema=relation.schema,
                table_name=relation.name,
                table_type=relation.type,
                table_owner=None,
                table_stats=None,
                column=column['col_name'],
                column_index=idx,
                dtype=column['data_type'],
            ) for idx, column in enumerate(desc_table_columns)]
        except DbtRuntimeError as e:
            # spark would throw error when table doesn't exist, where other
            # CDW would just return and empty list, normalizing the behavior here
            if _error_contains(e, TEMP_VIEW_NOT_FOUND_MESSAGES):
                return []
            else:
                raise e

    def _get_columns_for_catalog(
            self, relation: SparkRelation
    ) -> Iterable[Dict[str, Any]]:
        columns = self.get_columns_in_relation(relation)

        for column in columns:
            # convert SparkColumns into catalog dicts
            as_dict = column.to_column_dict()
            as_dict['column_name'] = as_dict.pop('column', None)
            as_dict['column_type'] = as_dict.pop('dtype')
            as_dict['table_database'] = column.table_database
            yield as_dict

    def get_catalog(self, relation_configs, used_schemas):

        schema_map = self._get_catalog_schemas(relation_configs)

        with executor(self.config) as tpe:
            futures: List[Future[agate.Table]] = []
            for info, schemas in schema_map.items():
                for schema in schemas:
                    futures.append(tpe.submit_connected(
                        self, schema,
                        self._get_one_catalog, info, [schema], used_schemas
                    ))
            catalogs, exceptions = catch_as_completed(futures)
        return catalogs, exceptions

    def _get_one_catalog(
            self, information_schema, schemas, used_schemas,
    ) -> agate.Table:
        if len(schemas) != 1:
            raise CompilationError(
                f'Expected only one schema in spark _get_one_catalog, found '
                f'{schemas}'
            )

        database = information_schema.database
        schema = list(schemas)[0]

        columns: List[Dict[str, Any]] = []
        for relation in self.list_relations(database, schema):
            try:
                columns.extend(self._get_columns_for_catalog(relation))
            except DbtRuntimeError as e:
                logger.warning(f"Leaving the columns of '{relation}' out of the catalog: {e}")
        return agate.Table.from_object(
            columns, column_types=DEFAULT_TYPE_TESTER
        )

    def check_schema_exists(self, database, schema):
        results = self.execute_macro(
            LIST_SCHEMAS_MACRO_NAME,
            kwargs={'database': database}
        )

        exists = True if schema in [row[0] for row in results] else False
        return exists

    def get_rows_different_sql(
            self,
            relation_a: BaseRelation,
            relation_b: BaseRelation,
            column_names: Optional[List[str]] = None,
            except_operator: str = 'EXCEPT',
    ) -> str:
        """Generate SQL for a query that returns a single row with a two
        columns: the number of rows that are different between the two
        relations and the number of mismatched rows.
        """
        # This method only really exists for test reasons.
        names: List[str]
        if column_names is None:
            columns = self.get_columns_in_relation(relation_a)
            names = sorted((self.quote(c.name) for c in columns))
        else:
            names = sorted((self.quote(n) for n in column_names))
        columns_csv = ', '.join(names)

        sql = COLUMNS_EQUAL_SQL.format(
            columns=columns_csv,
            relation_a=str(relation_a),
            relation_b=str(relation_b),
        )

        return sql

    def parse_describe_extended(
        self, relation: BaseRelation, raw_rows: AttrDict
    ) -> List[SparkColumn]:
        # Convert the Row to a dict
        dict_rows = [dict(zip(row._keys, row._values)) for row in raw_rows]
        # Find the separator between the rows and the metadata provided
        # by the DESCRIBE TABLE EXTENDED statement
        pos = self.find_table_information_separator(dict_rows)

        # Remove rows that start with a hash, they are comments
        rows = [row for row in raw_rows[0:pos] if not row["col_name"].startswith("#")]
        return [
            SparkColumn(
                table_database=relation.database,
                table_schema=relation.schema,
                table_name=relation.name,
                table_type=relation.type,
                table_owner=None,
                table_stats=None,
                column=column["col_name"],
                column_index=idx,
                dtype=column["data_type"],
            )
            for idx, column in enumerate(rows)
        ]

    @property
    def python_submission_helpers(self) -> Dict[str, Type[PythonJobHelper]]:
        return {
            "spark_job": IometeSparkJobHelper,
        }

    @property
    def default_python_submission_method(self) -> str:
        return "spark_job"

    def generate_python_submission_response(self, submission_result: Any) -> AdapterResponse:
        return AdapterResponse(_message="OK")

    # In original implementation handle.commit() and handle.rollback() are called.
    # Since spark doesn't support transactions, this implementation is a no-op.
    def run_sql_for_tests(self, sql, fetch, conn):
        cursor = conn.handle.cursor()
        try:
            cursor.execute(sql)
            if fetch == "one":
                if hasattr(cursor, "fetchone"):
                    return cursor.fetchone()
                else:
                    # AttributeError: 'PyhiveConnectionWrapper' object has no attribute 'fetchone'
                    return cursor.fetchall()[0]
            elif fetch == "all":
                return cursor.fetchall()
            else:
                return
        except BaseException as e:
            print(sql)
            print(e)
            raise
        finally:
            conn.transaction_open = False

    @staticmethod
    def find_table_information_separator(rows: List[dict]) -> int:
        pos = 0
        for row in rows:
            if not row["col_name"] or row["col_name"].startswith("#"):
                break
            pos += 1
        return pos


# spark does something interesting with joins when both tables have the same
# static values for the join condition and complains that the join condition is
# "trivial". Which is true, though it seems like an unreasonable cause for
# failure! It also doesn't like the `from foo, bar` syntax as opposed to
# `from foo cross join bar`.
COLUMNS_EQUAL_SQL = '''
with diff_count as (
    SELECT
        1 as id,
        COUNT(*) as num_missing FROM (
            (SELECT {columns} FROM {relation_a} EXCEPT
             SELECT {columns} FROM {relation_b})
             UNION ALL
            (SELECT {columns} FROM {relation_b} EXCEPT
             SELECT {columns} FROM {relation_a})
        ) as a
), table_a as (
    SELECT COUNT(*) as num_rows FROM {relation_a}
), table_b as (
    SELECT COUNT(*) as num_rows FROM {relation_b}
), row_count_diff as (
    select
        1 as id,
        table_a.num_rows - table_b.num_rows as difference
    from table_a
    cross join table_b
)
select
    row_count_diff.difference as row_count_difference,
    diff_count.num_missing as num_mismatched
from row_count_diff
cross join diff_count
'''.strip()
