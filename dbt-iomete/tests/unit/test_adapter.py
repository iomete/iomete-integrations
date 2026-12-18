import multiprocessing
import unittest
from unittest import mock

import agate

from dbt.adapters.contracts.relation import RelationType
from dbt.adapters.exceptions import FailedToConnectError
from dbt.exceptions import DbtProfileError
from dbt_common.exceptions import DbtRuntimeError
from dbt_common.context import set_invocation_context
from dbt_common.utils.executor import MultiThreadedExecutor, SingleThreadedExecutor
from dbt.adapters.iomete import SparkAdapter
from dbt.adapters.iomete.connections import HttpStatusError, SparkConnectionManager
from dbt.adapters.iomete.impl import _error_contains
from pyhive.exc import OperationalError
from TCLIService.ttypes import TOpenSessionResp, TStatus, TStatusCode
from .utils import config_from_parts_or_dicts


class TestSparkAdapter(unittest.TestCase):

    def setUp(self):

        self.project_cfg = {
            'name': 'X',
            'version': '0.1',
            'profile': 'test',
            'project-root': '/tmp/dbt/does-not-exist',
            'quoting': {
                'identifier': False,
                'schema': False,
            },
            'config-version': 2
        }

    def _get_target_http(self, project, extra_output=None):
        output = {
            'type': 'iomete',
            'host': 'iomete.com',
            'dataplane': 'spark-resource',
            'domain': 'default',
            'lakehouse': 'dbt',
            'user': 'user1',
            'token': 'abc123',
            'port': 443,
            'schema': 'analytics'
        }
        if extra_output:
            output.update(extra_output)
        return config_from_parts_or_dicts(project, {
            'outputs': {'test': output},
            'target': 'test'
        })

    def test_get_adapter_run_info_names_the_iomete_package(self):
        from dbt.adapters.iomete.__version__ import version

        info = SparkAdapter.get_adapter_run_info(mock.Mock(_extra={}))

        self.assertEqual(info.adapter_name, 'iomete')
        self.assertEqual(info.adapter_version, version)

    def test_relation_with_database(self):
        config = self._get_target_http(self.project_cfg)
        adapter = SparkAdapter(config, multiprocessing.get_context("spawn"))

        adapter.Relation.create(schema='different', identifier='table')
        relation = adapter.Relation.create(database='something', schema='different', identifier='table')
        self.assertIsNotNone(relation)

    def test_relation_without_database(self):
        config = self._get_target_http(self.project_cfg)
        adapter = SparkAdapter(config, multiprocessing.get_context("spawn"))

        relation = adapter.Relation.create(schema='different', identifier='table')
        self.assertIsNotNone(relation)

    def test_profile_with_database_keyword(self):
        profile = {
            'outputs': {
                'test': {
                    'type': 'iomete',
                    'database': 'demo_catalog',
                    'schema': 'analytics',
                    'host': 'myorg.sparkhost.com',
                    'port': 443,
                    'token': 'abc123',
                    'cluster': '01234-23423-coffeetime',
                }
            },
            'target': 'test'
        }
        config = config_from_parts_or_dicts(self.project_cfg, profile)
        adapter = SparkAdapter(config, multiprocessing.get_context("spawn"))

        self.assertEqual(adapter.config.credentials.database, 'demo_catalog')

    def test_profile_with_catalog_keyword(self):
        profile = {
            'outputs': {
                'test': {
                    'type': 'iomete',
                    'catalog': 'demo_catalog',
                    'schema': 'analytics',
                    'host': 'myorg.sparkhost.com',
                    'port': 443,
                    'token': 'abc123',
                    'cluster': '01234-23423-coffeetime',
                }
            },
            'target': 'test'
        }
        config = config_from_parts_or_dicts(self.project_cfg, profile)
        adapter = SparkAdapter(config, multiprocessing.get_context("spawn"))

        self.assertEqual(adapter.config.credentials.database, 'demo_catalog')

    def test_profile_with_both_database_and_catalog(self):
        profile = {
            'outputs': {
                'test': {
                    'type': 'iomete',
                    'database': 'demo_catalog',
                    'catalog': 'demo_catalog',
                    'schema': 'analytics',
                    'host': 'myorg.sparkhost.com',
                    'port': 443,
                    'token': 'abc123',
                    'cluster': '01234-23423-coffeetime',
                }
            },
            'target': 'test'
        }

        with self.assertRaises(DbtProfileError):
            config_from_parts_or_dicts(self.project_cfg, profile)

    def test_profile_with_empty_database(self):
        profile = {
            'outputs': {
                'test': {
                    'type': 'iomete',
                    'database': '',
                    'schema': 'analytics',
                    'host': 'myorg.sparkhost.com',
                    'port': 443,
                    'token': 'abc123',
                    'cluster': '01234-23423-coffeetime',
                }
            },
            'target': 'test'
        }

        with self.assertRaises(DbtRuntimeError):
            config_from_parts_or_dicts(self.project_cfg, profile)

    def test_profile_with_incorrect_schema_containing_catalog_using_dot_notation(self):
        profile = {
            'outputs': {
                'test': {
                    'type': 'iomete',
                    'database': 'demo_catalog',
                    'schema': 'demo_catalog.analytics',
                    'host': 'myorg.sparkhost.com',
                    'port': 443,
                    'token': 'abc123',
                    'cluster': '01234-23423-coffeetime',
                }
            },
            'target': 'test'
        }

        with self.assertRaises(DbtRuntimeError):
            config_from_parts_or_dicts(self.project_cfg, profile)

    def test_list_relations_threads_defaults_to_100(self):
        # Listing is decoupled from dbt `threads` and defaults to 100.
        set_invocation_context({})
        config = self._get_target_http(self.project_cfg, {'threads': 1})
        adapter = SparkAdapter(config, multiprocessing.get_context("spawn"))
        self.assertEqual(config.credentials.list_relations_threads, 100)
        with adapter._list_relations_executor() as tpe:
            self.assertIsInstance(tpe, MultiThreadedExecutor)
            self.assertEqual(tpe._max_workers, 100)

    def test_list_relations_threads_can_be_overridden(self):
        set_invocation_context({})
        config = self._get_target_http(
            self.project_cfg, {'threads': 1, 'list_relations_threads': 16}
        )
        adapter = SparkAdapter(config, multiprocessing.get_context("spawn"))
        with adapter._list_relations_executor() as tpe:
            self.assertIsInstance(tpe, MultiThreadedExecutor)
            self.assertEqual(tpe._max_workers, 16)

    def test_list_relations_threads_respects_single_threaded_flag(self):
        set_invocation_context({})
        config = self._get_target_http(
            self.project_cfg, {'list_relations_threads': 16}
        )
        config.args.single_threaded = True
        adapter = SparkAdapter(config, multiprocessing.get_context("spawn"))
        with adapter._list_relations_executor() as tpe:
            self.assertIsInstance(tpe, SingleThreadedExecutor)

    def test_list_relations_threads_rejects_non_positive(self):
        with self.assertRaises(DbtRuntimeError):
            self._get_target_http(self.project_cfg, {'list_relations_threads': 0})

    def _list_relations_with_describe_errors(self, table_names, view_names, describe_errors):
        set_invocation_context({})
        config = self._get_target_http(self.project_cfg)
        adapter = SparkAdapter(config, multiprocessing.get_context("spawn"))
        # Run the fan-out synchronously so the test needs no live connection.
        config.args.single_threaded = True

        schema_relation = adapter.Relation.create(schema='analytics')

        def fake_execute_macro(macro_name, kwargs=None):
            if macro_name == 'list_tables':
                return [{'tableName': name, 'isTemporary': False} for name in table_names + view_names]
            if macro_name == 'list_views':
                return [{'viewName': name, 'isTemporary': False} for name in view_names]
            raise AssertionError(f"unexpected macro {macro_name}")

        def fake_build(schema_relation, identifier, rel_type):
            if identifier in describe_errors:
                raise describe_errors[identifier]
            return adapter.Relation.create(
                schema=schema_relation.schema, identifier=identifier, type=rel_type, provider='iceberg'
            )

        with mock.patch.object(adapter, 'execute_macro', side_effect=fake_execute_macro), \
                mock.patch.object(adapter, '_build_relation_with_columns', side_effect=fake_build):
            return {relation.identifier: relation
                    for relation in adapter.list_relations_without_caching(schema_relation)}

    def test_list_relations_leaves_out_relations_dropped_mid_listing(self):
        for message in (
            "[TABLE_OR_VIEW_NOT_FOUND] The table or view `analytics`.`dropped` cannot be found.",
            "Table or view not found: analytics.dropped",
            "org.apache.iceberg.exceptions.NoSuchTableException: Table does not exist: analytics.dropped",
        ):
            with self.subTest(message=message):
                relations = self._list_relations_with_describe_errors(
                    ['good_table', 'dropped_table'], ['dropped_view'],
                    {'dropped_table': DbtRuntimeError(message), 'dropped_view': DbtRuntimeError(message)},
                )

                self.assertEqual(set(relations), {'good_table'})

    def test_list_relations_keeps_relations_that_fail_to_describe(self):
        with mock.patch('dbt.adapters.iomete.impl.logger') as logger:
            relations = self._list_relations_with_describe_errors(
                ['good_table', 'broken_table'], ['broken_view'],
                {'broken_table': DbtRuntimeError("Connection reset by peer"),
                 'broken_view': ConnectionError("getaddrinfo failed")},
            )

        self.assertEqual(set(relations), {'good_table', 'broken_table', 'broken_view'})
        self.assertEqual(relations['good_table'].provider, 'iceberg')

        table = relations['broken_table']
        self.assertEqual(table.type, RelationType.Table)
        self.assertIsNone(table.provider)
        self.assertIsNone(table.is_iceberg)
        self.assertIsNone(table.table_fields)

        self.assertEqual(relations['broken_view'].type, RelationType.View)

        warnings = ' '.join(str(call) for call in logger.warning.call_args_list)
        self.assertIn('broken_table', warnings)
        self.assertIn('Connection reset by peer', warnings)
        self.assertIn('broken_view', warnings)

    def test_list_relations_returns_empty_for_missing_schema(self):
        # dbt lists schemas it is about to create, so a missing schema must not raise.
        set_invocation_context({})
        config = self._get_target_http(self.project_cfg)
        adapter = SparkAdapter(config, multiprocessing.get_context("spawn"))
        schema_relation = adapter.Relation.create(schema='analytics')

        for message in (
            "[SCHEMA_NOT_FOUND] The schema `analytics` cannot be found.",
            "org.apache.spark.sql.catalyst.analysis.NoSuchDatabaseException: Database 'analytics' not found",
            "org.apache.iceberg.exceptions.NoSuchNamespaceException: Namespace does not exist: analytics",
        ):
            with self.subTest(message=message), \
                    mock.patch.object(adapter, 'execute_macro', side_effect=DbtRuntimeError(message)):
                self.assertEqual(adapter.list_relations_without_caching(schema_relation), [])

    def test_list_relations_reraises_transport_errors_mentioning_missing_schema(self):
        config = self._get_target_http(self.project_cfg)
        adapter = SparkAdapter(config, multiprocessing.get_context("spawn"))
        schema_relation = adapter.Relation.create(schema='analytics')

        cause = HttpStatusError(500, 'Internal Server Error', '[SCHEMA_NOT_FOUND] analytics')
        error = DbtRuntimeError(f"Lost connection ({cause})")
        error.__context__ = DbtRuntimeError(str(cause))
        error.__context__.__cause__ = cause
        with mock.patch.object(adapter, 'execute_macro', side_effect=error):
            with self.assertRaises(DbtRuntimeError):
                adapter.list_relations_without_caching(schema_relation)

    def test_error_contains_stops_on_cyclic_causes(self):
        error = DbtRuntimeError('[SCHEMA_NOT_FOUND] analytics')
        other = ValueError()
        error.__context__, other.__context__ = other, error
        self.assertTrue(_error_contains(error, ('SCHEMA_NOT_FOUND',)))

    def test_list_relations_reraises_other_errors(self):
        set_invocation_context({})
        config = self._get_target_http(self.project_cfg)
        adapter = SparkAdapter(config, multiprocessing.get_context("spawn"))
        schema_relation = adapter.Relation.create(schema='analytics')

        with mock.patch.object(adapter, 'execute_macro', side_effect=DbtRuntimeError("PERMISSION_DENIED")):
            with self.assertRaises(DbtRuntimeError):
                adapter.list_relations_without_caching(schema_relation)

    def test_list_relations_treats_catalog_without_view_support_as_having_no_views(self):
        set_invocation_context({})
        config = self._get_target_http(self.project_cfg)
        adapter = SparkAdapter(config, multiprocessing.get_context("spawn"))
        config.args.single_threaded = True
        schema_relation = adapter.Relation.create(schema='analytics')

        for message in (
            "org.apache.spark.sql.AnalysisException: Catalog my_catalog does not support views.",
            "[MISSING_CATALOG_ABILITY.VIEWS] Catalog `my_catalog` does not support VIEWS.",
        ):
            def fake_execute_macro(macro_name, kwargs=None):
                if macro_name == 'list_tables':
                    return [{'tableName': 'a_table', 'isTemporary': False}]
                if macro_name == 'list_views':
                    raise DbtRuntimeError(message)
                raise AssertionError(f"unexpected macro {macro_name}")

            with self.subTest(message=message), \
                    mock.patch.object(adapter, 'execute_macro', side_effect=fake_execute_macro), \
                    mock.patch.object(adapter, '_build_relation_with_columns',
                                      side_effect=lambda schema_relation, identifier, rel_type:
                                      adapter.Relation.create(identifier=identifier, type=rel_type)):
                relations = adapter.list_relations_without_caching(schema_relation)

                self.assertEqual([(rel.identifier, rel.type) for rel in relations],
                                 [('a_table', RelationType.Table)])

    def test_list_relations_reraises_other_list_views_errors(self):
        set_invocation_context({})
        config = self._get_target_http(self.project_cfg)
        adapter = SparkAdapter(config, multiprocessing.get_context("spawn"))
        schema_relation = adapter.Relation.create(schema='analytics')

        def fake_execute_macro(macro_name, kwargs=None):
            if macro_name == 'list_tables':
                return [{'tableName': 'a_table', 'isTemporary': False}]
            raise DbtRuntimeError("PERMISSION_DENIED")

        with mock.patch.object(adapter, 'execute_macro', side_effect=fake_execute_macro):
            with self.assertRaises(DbtRuntimeError):
                adapter.list_relations_without_caching(schema_relation)

    def _catalog_with_failing_describe(self, broken_table_fields):
        set_invocation_context({})
        config = self._get_target_http(self.project_cfg)
        adapter = SparkAdapter(config, multiprocessing.get_context("spawn"))
        good = adapter.Relation.create(schema='analytics', identifier='good_table', type=RelationType.Table,
                                       table_fields=[])
        broken = adapter.Relation.create(schema='analytics', identifier='broken_table', type=RelationType.Table,
                                         table_fields=broken_table_fields)

        def fake_columns_for_catalog(relation):
            if relation is broken:
                raise DbtRuntimeError("Connection reset by peer")
            return [{'table_name': relation.identifier, 'column_name': 'id', 'column_type': 'int'}]

        with mock.patch.object(adapter, 'list_relations', return_value=[broken, good]), \
                mock.patch.object(adapter, '_get_columns_for_catalog', side_effect=fake_columns_for_catalog):
            return adapter._get_one_catalog(mock.Mock(database=None), ['analytics'], set())

    def test_catalog_leaves_out_columns_of_relations_that_failed_to_describe_while_listing(self):
        catalog = self._catalog_with_failing_describe(broken_table_fields=None)

        self.assertEqual([row['table_name'] for row in catalog.rows], ['good_table'])

    def test_catalog_reraises_describe_errors_of_relations_described_while_listing(self):
        with self.assertRaises(DbtRuntimeError):
            self._catalog_with_failing_describe(broken_table_fields=[])

    def test_list_relations_types_and_providers(self):
        set_invocation_context({})
        config = self._get_target_http(self.project_cfg)
        adapter = SparkAdapter(config, multiprocessing.get_context("spawn"))
        config.args.single_threaded = True

        def describe_rows(rows):
            # `col_name`/`data_type` arrive space-padded from the thrift describe.
            return agate.Table(
                rows, column_names=['col_name', 'data_type', 'comment']
            ).rows

        described = {
            'iceberg_table': describe_rows([
                ['id', 'int', None],
                ['', '', None],
                ['# Detailed Table Information', '', None],
                ['Provider ', ' iceberg', None],
            ]),
            'a_view': describe_rows([
                ['id', 'int', None],
                ['', '', None],
                ['# Detailed Table Information', '', None],
                ['Type ', ' VIEW', None],
            ]),
        }

        def fake_execute_macro(macro_name, kwargs=None):
            if macro_name == 'list_tables':
                return [{'tableName': name, 'isTemporary': False}
                        for name in ('iceberg_table', 'a_view')]
            if macro_name == 'list_views':
                return [{'viewName': 'a_view', 'isTemporary': False}]
            if macro_name == 'get_columns_in_relation_raw':
                return described[kwargs['relation'].identifier]
            raise AssertionError(f"unexpected macro {macro_name}")

        schema_relation = adapter.Relation.create(schema='analytics')

        with mock.patch.object(adapter, 'execute_macro', side_effect=fake_execute_macro):
            relations = {rel.identifier: rel
                         for rel in adapter.list_relations_without_caching(schema_relation)}

        self.assertEqual(set(relations), {'iceberg_table', 'a_view'})

        table = relations['iceberg_table']
        self.assertEqual(table.type, RelationType.Table)
        self.assertEqual(table.provider, 'iceberg')
        self.assertTrue(table.is_iceberg)
        self.assertEqual([column.column for column in table.table_fields], ['id'])

        view = relations['a_view']
        self.assertEqual(view.type, RelationType.View)
        self.assertIsNone(view.provider)
        self.assertFalse(view.is_iceberg)

    def _connect_configuration(self, extra_output=None):
        config = self._get_target_http(self.project_cfg, extra_output)
        connection = mock.Mock(state=None, credentials=config.credentials)
        with mock.patch('dbt.adapters.iomete.connections.hive.connect') as connect:
            SparkConnectionManager.open(connection)
        return connect.call_args.kwargs['configuration']

    def test_connect_disables_incremental_collect_by_default(self):
        self.assertEqual(
            self._connect_configuration(),
            {'set:hiveconf:spark.sql.thriftServer.incrementalCollect': 'false'},
        )

    def test_connect_applies_server_side_parameters_over_default(self):
        configuration = self._connect_configuration({'server_side_parameters': {
            'spark.sql.thriftServer.incrementalCollect': True,
            'spark.sql.shuffle.partitions': 8,
            'spark.sql.ansi.enabled': False,
        }})
        self.assertEqual(configuration, {
            'set:hiveconf:spark.sql.thriftServer.incrementalCollect': 'true',
            'set:hiveconf:spark.sql.shuffle.partitions': '8',
            'set:hiveconf:spark.sql.ansi.enabled': 'false',
        })

    def _open_failing_with(self, error, extra_output=None):
        config = self._get_target_http(self.project_cfg, extra_output)
        connection = mock.Mock(state=None, credentials=config.credentials)
        with mock.patch('dbt.adapters.iomete.connections.hive.connect', side_effect=error), \
                self.assertRaises(FailedToConnectError) as raised:
            SparkConnectionManager.open(connection)
        return str(raised.exception)

    def test_connect_reports_server_rejection(self):
        message = "Cannot modify the value of a Spark config: spark.driver.memory"
        error = OperationalError(TOpenSessionResp(
            status=TStatus(statusCode=TStatusCode.ERROR_STATUS, errorMessage=message)))
        self.assertIn(message, self._open_failing_with(error))

    def test_connect_reports_server_rejection_after_retry_all(self):
        message = "Cannot modify the value of a Spark config: spark.driver.memory"
        error = OperationalError(TOpenSessionResp(
            status=TStatus(statusCode=TStatusCode.ERROR_STATUS, errorMessage=message)))
        with mock.patch('dbt.adapters.iomete.connections.time.sleep'):
            reported = self._open_failing_with(
                error, {'retry_all': True, 'connect_retries': 1, 'connect_timeout': 0})
        self.assertIn(message, reported)

    def test_connect_keeps_generic_message_without_server_error(self):
        self.assertIn('Make sure host, port', self._open_failing_with(OSError("connection refused")))

    def test_staging_temp_view_columns_come_from_describe_temp_view(self):
        set_invocation_context({})
        config = self._get_target_http(self.project_cfg)
        adapter = SparkAdapter(config, multiprocessing.get_context("spawn"))
        for staging in (
            adapter.Relation.create(identifier='spark_catalog__analytics__my_model__dbt_tmp'),
            adapter.Relation.create(identifier='spark_catalog__analytics__my_snapshot__dbt_tmp', type='view'),
        ):
            with self.subTest(staging=str(staging)), \
                    mock.patch.object(adapter, 'execute_macro',
                                      return_value=[{'col_name': 'id', 'data_type': 'int'}]) as execute_macro:
                columns = adapter.get_columns_in_relation(staging)

                execute_macro.assert_called_once_with('describe_temp_view', kwargs={'relation': staging})
                self.assertEqual([(column.column, column.dtype) for column in columns], [('id', 'int')])
