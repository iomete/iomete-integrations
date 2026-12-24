import multiprocessing
import unittest
from types import SimpleNamespace
from unittest import mock

import agate

from dbt.adapters.contracts.relation import RelationType
from dbt.adapters.exceptions import FailedToConnectError
from dbt.exceptions import DbtProfileError
from dbt_common.exceptions import DbtRuntimeError
from dbt_common.context import set_invocation_context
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

    def _spark_major_version(self, execute):
        set_invocation_context({})
        adapter = SparkAdapter(self._get_target_http(self.project_cfg), multiprocessing.get_context("spawn"))
        with mock.patch.object(adapter, 'execute', side_effect=execute) as executed:
            return adapter.spark_major_version(), adapter.spark_major_version(), executed.call_count

    def test_spark_major_version_is_read_once(self):
        for version, major in [('3.5.7 fafd834ef605cb49bbcbfb7e84c138b5b47cd4ca', 3),
                               ('4.2.1 6577871b5c3ea4482a5c70069ee7021412cb9eb8', 4)]:
            with self.subTest(version=version):
                table = agate.Table([[version]], ['version()'])

                self.assertEqual(self._spark_major_version(lambda sql, fetch: (None, table)), (major, major, 1))

    def test_spark_major_version_fails_when_the_query_fails(self):
        def execute(sql, fetch):
            raise DbtRuntimeError('connection refused')

        with self.assertRaisesRegex(DbtRuntimeError, '(?s)Could not read the Spark version.*connection refused'):
            self._spark_major_version(execute)

    def test_spark_major_version_fails_when_the_output_is_not_a_version(self):
        for rows in [[['unknown']], []]:
            with self.subTest(rows=rows):
                table = agate.Table(rows, ['version()'])

                with self.assertRaisesRegex(DbtRuntimeError, 'Could not parse the Spark version'):
                    self._spark_major_version(lambda sql, fetch: (None, table))

    def _match_columns(self, names, column_names, execute=None):
        set_invocation_context({})
        adapter = SparkAdapter(self._get_target_http(self.project_cfg), multiprocessing.get_context("spawn"))
        with mock.patch.object(adapter, 'execute', side_effect=execute) as executed:
            return [adapter.match_column(name, column_names) for name in names], executed.call_count

    def test_match_column_without_a_case_only_difference_sends_no_query(self):
        self.assertEqual(self._match_columns(['id', 'AMOUNT', 'other'], ['id', 'amount', 'AMOUNT']),
                         (['id', 'AMOUNT', None], 0))

    def test_match_column_reads_the_case_setting_once(self):
        for value, matches in [('false', ['id', 'amount']), ('true', [None, None]), ('TRUE', [None, None])]:
            with self.subTest(value=value):
                table = agate.Table([['spark.sql.caseSensitive', value]], ['key', 'value'],
                                    [agate.Text(), agate.Text()])

                self.assertEqual(self._match_columns(['ID', 'Amount'], ['id', 'amount'],
                                                     lambda sql, fetch: (None, table)),
                                 (matches, 1))

    def test_match_column_fails_when_the_case_setting_cannot_be_read(self):
        def execute(sql, fetch):
            raise DbtRuntimeError('connection refused')

        with self.assertRaisesRegex(DbtRuntimeError,
                                    '(?s)Could not read `spark.sql.caseSensitive`.*connection refused'):
            self._match_columns(['ID'], ['id'], execute)

    def test_match_column_fails_when_the_case_setting_is_not_a_boolean(self):
        for rows in [[['spark.sql.caseSensitive', '<undefined>']], [['spark.sql.caseSensitive', None]], []]:
            with self.subTest(rows=rows):
                table = agate.Table(rows, ['key', 'value'], [agate.Text(), agate.Text()])

                with self.assertRaisesRegex(DbtRuntimeError, 'Could not parse the value of `spark.sql.caseSensitive`'):
                    self._match_columns(['ID'], ['id'], lambda sql, fetch: (None, table))

    def test_pre_model_hook_leaves_other_nodes_and_clones_alone(self):
        adapter = SparkAdapter(self._get_target_http(self.project_cfg), multiprocessing.get_context("spawn"))

        for command, resource_type in [('build', 'model'), ('build', 'snapshot'), ('build', 'test'), ('clone', 'seed')]:
            with self.subTest(command=command, resource_type=resource_type), \
                    mock.patch.object(adapter.config.args, 'which', command), \
                    mock.patch.object(adapter, '_read_seed_header') as read_seed_header:
                node = SimpleNamespace(resource_type=resource_type, config=SimpleNamespace(column_types={'ID': 'int'}))

                adapter.pre_model_hook(SimpleNamespace(model=node))

                read_seed_header.assert_not_called()
                self.assertEqual(node.config.column_types, {'ID': 'int'})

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

    def test_profile_ignores_removed_list_relations_threads(self):
        config = self._get_target_http(self.project_cfg, {'list_relations_threads': 100})
        self.assertFalse(hasattr(config.credentials, 'list_relations_threads'))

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
                    mock.patch.object(adapter, 'execute_macro', side_effect=fake_execute_macro):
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

    def test_catalog_leaves_out_columns_of_relations_that_fail_to_describe(self):
        set_invocation_context({})
        config = self._get_target_http(self.project_cfg)
        adapter = SparkAdapter(config, multiprocessing.get_context("spawn"))
        good = adapter.Relation.create(schema='analytics', identifier='good_table', type=RelationType.Table)
        broken = adapter.Relation.create(schema='analytics', identifier='broken_table', type=RelationType.Table)

        def fake_columns_for_catalog(relation):
            if relation is broken:
                raise DbtRuntimeError("Connection reset by peer")
            return [{'table_name': relation.identifier, 'column_name': 'id', 'column_type': 'int'}]

        with mock.patch.object(adapter, 'list_relations', return_value=[broken, good]), \
                mock.patch.object(adapter, '_get_columns_for_catalog', side_effect=fake_columns_for_catalog), \
                mock.patch('dbt.adapters.iomete.impl.logger') as logger:
            catalog = adapter._get_one_catalog(mock.Mock(database=None), ['analytics'], set())

        self.assertEqual([row['table_name'] for row in catalog.rows], ['good_table'])
        self.assertIn('broken_table', str(logger.warning.call_args))

    def test_list_relations_uses_only_show_tables_and_views(self):
        set_invocation_context({})
        config = self._get_target_http(self.project_cfg)
        adapter = SparkAdapter(config, multiprocessing.get_context("spawn"))

        def fake_execute_macro(macro_name, kwargs=None):
            if macro_name == 'list_tables':
                return [{'tableName': name, 'isTemporary': name == 'a_temp_view'}
                        for name in ('iceberg_table', 'a_view', 'a_temp_view')]
            if macro_name == 'list_views':
                return [{'viewName': 'a_view', 'isTemporary': False},
                        {'viewName': 'a_temp_view', 'isTemporary': True}]
            raise AssertionError(f"unexpected macro {macro_name}")

        schema_relation = adapter.Relation.create(schema='analytics')

        with mock.patch.object(adapter, 'execute_macro', side_effect=fake_execute_macro) as execute_macro:
            relations = {rel.identifier: rel
                         for rel in adapter.list_relations_without_caching(schema_relation)}

        self.assertEqual([call.args[0] for call in execute_macro.call_args_list], ['list_tables', 'list_views'])
        self.assertEqual(set(relations), {'iceberg_table', 'a_view'})
        self.assertEqual(relations['iceberg_table'].type, RelationType.Table)
        self.assertEqual(relations['a_view'].type, RelationType.View)
        self.assertEqual(relations['a_view'].schema, 'analytics')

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


def _describe_rows(rows):
    # `col_name`/`data_type` arrive space-padded from the thrift describe.
    return agate.Table(rows, column_names=['col_name', 'data_type', 'comment']).rows


class TestGetProvider(unittest.TestCase):

    def setUp(self):
        set_invocation_context({})
        config = config_from_parts_or_dicts(
            {'name': 'X', 'version': '0.1', 'profile': 'test', 'project-root': '/tmp/dbt/does-not-exist',
             'config-version': 2},
            {'outputs': {'test': {'type': 'iomete', 'host': 'iomete.com', 'dataplane': 'spark-resource',
                                  'lakehouse': 'dbt', 'user': 'user1', 'token': 'abc123', 'schema': 'analytics'}},
             'target': 'test'},
        )
        self.adapter = SparkAdapter(config, multiprocessing.get_context("spawn"))
        self.relation = self.adapter.Relation.create(schema='analytics', identifier='orders', type='table')
        self.execute_macro = mock.patch.object(self.adapter, 'execute_macro').start()
        self.addCleanup(mock.patch.stopall)

    def test_get_provider_describes_on_demand(self):
        for rows, provider in (
            ([['Provider ', ' iceberg', None]], 'iceberg'),
            ([['Provider', 'PARQUET', None]], 'parquet'),
            ([['Type', 'VIEW', None]], None),
        ):
            with self.subTest(provider=provider):
                self.execute_macro.return_value = _describe_rows(
                    [['id', 'int', None], ['', '', None], ['# Detailed Table Information', '', None]] + rows
                )
                self.assertEqual(self.adapter.get_provider(self.relation), provider)
                self.execute_macro.assert_called_with(
                    'get_columns_in_relation_raw', kwargs={'relation': self.relation}
                )

    def test_get_provider_ignores_a_column_named_provider(self):
        self.execute_macro.return_value = _describe_rows([
            ['Provider', 'string', None],
            ['', '', None],
            ['# Detailed Table Information', '', None],
            ['Provider', 'iceberg', None],
        ])

        self.assertEqual(self.adapter.get_provider(self.relation), 'iceberg')

    def test_get_provider_ignores_a_partition_column_named_provider(self):
        self.execute_macro.return_value = _describe_rows([
            ['Provider', 'string', None],
            ['# Partition Information', '', None],
            ['# col_name', 'data_type', 'comment'],
            ['Provider', 'string', None],
            ['', '', None],
            ['# Detailed Table Information', '', None],
            ['Provider', 'iceberg', None],
        ])

        self.assertEqual(self.adapter.get_provider(self.relation), 'iceberg')

    def test_get_provider_raises_the_describe_error(self):
        self.execute_macro.side_effect = DbtRuntimeError('TABLE_OR_VIEW_NOT_FOUND')
        with self.assertRaisesRegex(DbtRuntimeError, 'TABLE_OR_VIEW_NOT_FOUND'):
            self.adapter.get_provider(self.relation)
