import unittest
from unittest import mock
import re
from types import SimpleNamespace
from jinja2 import Environment, FileSystemLoader


class TestSparkMacros(unittest.TestCase):

    def setUp(self):
        self.jinja_env = Environment(loader=FileSystemLoader('dbt/include/iomete/macros'),
                                     extensions=['jinja2.ext.do', ])

        self.config = {}
        self.default_context = {
            'validation': mock.Mock(),
            'model': mock.Mock(),
            'exceptions': mock.Mock(),
            'config': mock.Mock()
        }
        self.default_context['config'].get = lambda key, default=None, **kwargs: self.config.get(key, default)

    def __get_template(self, template_filename):
        return self.jinja_env.get_template(template_filename, globals=self.default_context)

    def __run_macro(self, template, name, temporary, relation, sql):
        self.default_context['model'].alias = relation
        value = getattr(template.module, name)(temporary, relation, sql)
        return re.sub(r'\s\s+', ' ', value)

    def test_macros_load(self):
        self.jinja_env.get_template('adapters.sql')

    def _render_list_macros(self, relation):
        """Render the list_tables/list_views macros against `relation` and return
        the SQL each hands to `statement`, keyed by statement name. Reproduces how
        the adapter calls these macros (the schema Relation is passed straight
        through and interpolated into `show tables|views in {{ ... }}`)."""
        captured = {}

        def fake_statement(name, **kwargs):
            # `{% call statement(...) %}<sql>{% endcall %}` passes the block body
            # to the callable as the `caller` kwarg.
            captured[name] = re.sub(r"\s+", " ", kwargs["caller"]()).strip()
            return ""

        self.default_context["statement"] = fake_statement
        self.default_context["load_result"] = lambda name: mock.Mock()
        self.default_context["return"] = lambda value: value

        template = self.__get_template("adapters.sql")
        template.module.iomete__list_tables(relation)
        template.module.iomete__list_views(relation)
        return captured

    def test_list_tables_views_interpolate_schema_relation(self):
        # PR review concern: list_tables/list_views receive the schema Relation
        # and interpolate it directly into `show tables|views in {{ ... }}`.
        # Reproduce it for a schema-level relation (database + schema, no
        # identifier, as dbt passes to list_relations_without_caching) and check
        # the resulting namespace is valid Spark and not quoted / relation-formatted.
        from dbt.adapters.iomete import SparkRelation

        schema_relation = SparkRelation.create(database="my_catalog", schema="my_schema")

        captured = self._render_list_macros(schema_relation)

        self.assertEqual(captured["list_tables"], "show tables in my_catalog.my_schema")
        self.assertEqual(captured["list_views"], "show views in my_catalog.my_schema")

    def test_list_tables_views_without_catalog(self):
        # When no catalog is set the namespace is just the schema.
        from dbt.adapters.iomete import SparkRelation

        schema_relation = SparkRelation.create(schema="analytics")

        captured = self._render_list_macros(schema_relation)

        self.assertEqual(captured["list_tables"], "show tables in analytics")
        self.assertEqual(captured["list_views"], "show views in analytics")

    def test_make_temp_relation_is_a_session_temp_view(self):
        # global_temp is shared by every session on a compute, so concurrent runs of
        # one model would merge each other's batch.
        from dbt.adapters.iomete import SparkRelation

        def _return(value):
            raise _MacroReturn(value)

        self.default_context['return'] = _return
        template = self.__get_template('adapters.sql')
        relation = SparkRelation.create(
            database='my_catalog', schema='my_schema', identifier='my_model')

        try:
            template.module.iomete__make_temp_relation(relation, '__dbt_tmp')
            self.fail('macro did not return a relation')
        except _MacroReturn as macro_return:
            tmp_relation = macro_return.value

        # dbt's unit test materialization creates a temp view from this relation as is
        self.assertEqual(str(tmp_relation), 'my_catalog__my_schema__my_model__dbt_tmp')

        sql = self.__run_macro(template, 'iomete__create_table_as', True, tmp_relation, 'select 1').strip()

        self.assertEqual(
            sql,
            'create or replace temporary view '
            'my_catalog__my_schema__my_model__dbt_tmp as select 1')

    def test_describe_temp_view_describes_a_query(self):
        captured = {}

        def fake_statement(name, **kwargs):
            captured[name] = _squash(kwargs['caller']())
            return ''

        self.default_context['statement'] = fake_statement
        self.default_context['load_result'] = lambda name: mock.Mock()
        self.default_context['return'] = lambda value: value
        template = self.__get_template('adapters.sql')

        template.module.describe_temp_view(_Relation('my_model__dbt_tmp'))

        self.assertEqual(captured['describe_temp_view'], 'describe query select * from my_model__dbt_tmp')

    def test_macros_create_table_as(self):
        template = self.__get_template('adapters.sql')
        sql = self.__run_macro(template, 'iomete__create_table_as', False, 'my_table', 'select 1').strip()

        self.assertEqual(sql, "create or replace table my_table as select 1")

    def test_macros_create_table_as_file_format(self):
        template = self.__get_template('adapters.sql')

        self.config['file_format'] = 'iceberg'
        sql = self.__run_macro(template, 'iomete__create_table_as', False, 'my_table', 'select 1').strip()
        self.assertEqual(sql, "create or replace table my_table using iceberg as select 1")

    def test_macros_create_table_as_options(self):
        template = self.__get_template('adapters.sql')

        self.config['file_format'] = 'iceberg'
        self.config['options'] = {"compression": "gzip"}
        sql = self.__run_macro(template, 'iomete__create_table_as', False, 'my_table', 'select 1').strip()
        self.assertEqual(sql, 'create or replace table my_table using iceberg options (compression "gzip" ) as select 1')

    def test_macros_create_table_as_partition(self):
        template = self.__get_template('adapters.sql')

        self.config['partition_by'] = 'partition_1'
        sql = self.__run_macro(template, 'iomete__create_table_as', False, 'my_table', 'select 1').strip()
        self.assertEqual(sql, "create or replace table my_table partitioned by (partition_1) as select 1")

    def test_macros_create_table_as_partitions(self):
        template = self.__get_template('adapters.sql')

        self.config['partition_by'] = ['partition_1', 'partition_2']
        sql = self.__run_macro(template, 'iomete__create_table_as', False, 'my_table', 'select 1').strip()
        self.assertEqual(sql,
                         "create or replace table my_table partitioned by (partition_1,partition_2) as select 1")

    def test_macros_create_table_as_cluster(self):
        template = self.__get_template('adapters.sql')
        # TODO: Should raise error if clustered by used in iceberg tables
        self.config['file_format'] = 'parquet'
        self.config['clustered_by'] = 'cluster_1'
        self.config['buckets'] = '1'
        sql = self.__run_macro(template, 'iomete__create_table_as', False, 'my_table', 'select 1').strip()
        self.assertEqual(sql, "create table my_table using parquet clustered by (cluster_1) into 1 buckets as select 1")

    def test_macros_create_table_as_clusters(self):
        template = self.__get_template('adapters.sql')

        # TODO: Should raise error if clustered by used in iceberg tables
        self.config['file_format'] = 'parquet'
        self.config['clustered_by'] = ['cluster_1', 'cluster_2']
        self.config['buckets'] = '1'
        sql = self.__run_macro(template, 'iomete__create_table_as', False, 'my_table', 'select 1').strip()
        self.assertEqual(sql, "create table my_table using parquet clustered by (cluster_1,cluster_2) into 1 buckets as select 1")

    def test_macros_create_table_as_location(self):
        template = self.__get_template('adapters.sql')

        self.config['file_format'] = 'parquet'
        self.config['location_root'] = '/mnt/root'
        sql = self.__run_macro(template, 'iomete__create_table_as', False, 'my_table', 'select 1').strip()
        self.assertEqual(sql, "create table my_table using parquet location '/mnt/root/my_table' as select 1")

    def test_macros_create_table_as_comment(self):
        template = self.__get_template('adapters.sql')

        self.config['persist_docs'] = {'relation': True}
        self.default_context['model'].description = 'Description Test'
        sql = self.__run_macro(template, 'iomete__create_table_as', False, 'my_table', 'select 1').strip()
        self.assertEqual(sql, "create or replace table my_table comment 'Description Test' as select 1")

    def test_macros_create_table_as_all(self):
        template = self.__get_template('adapters.sql')

        self.config['file_format'] = 'parquet'
        self.config['location_root'] = '/mnt/root'
        self.config['partition_by'] = ['partition_1', 'partition_2']
        self.config['clustered_by'] = ['cluster_1', 'cluster_2']
        self.config['buckets'] = '1'
        self.config['persist_docs'] = {'relation': True}
        self.default_context['model'].description = 'Description Test'

        sql = self.__run_macro(template, 'iomete__create_table_as', False, 'my_table', 'select 1').strip()
        self.assertEqual(
            sql,
            "create table my_table using parquet partitioned by (partition_1,partition_2) clustered by (cluster_1,cluster_2) into 1 buckets location '/mnt/root/my_table' comment 'Description Test' as select 1"
        )

        self.config['file_format'] = 'iceberg'
        sql = self.__run_macro(template, 'iomete__create_table_as', False, 'my_table', 'select 1').strip()
        self.assertEqual(
            sql,
            "create or replace table my_table using iceberg partitioned by (partition_1,partition_2) clustered by (cluster_1,cluster_2) into 1 buckets location '/mnt/root/my_table' comment 'Description Test' as select 1"
        )


class _MacroReturn(Exception):
    def __init__(self, value):
        self.value = value


class _Relation(str):
    """Stands in for a dbt Relation: renders as its name and answers `include()`."""

    def include(self, **kwargs):
        return self


def _squash(sql):
    return re.sub(r'\s+', ' ', sql).strip()


class _CompilerError(Exception):
    pass


def _raise_compiler_error(message):
    raise _CompilerError(message)


def _validate_on_schema_change(on_schema_change, default):
    return on_schema_change if on_schema_change in ['ignore', 'fail', 'append_new_columns', 'sync_all_columns'] else default


def _make_temp_relation(relation, suffix='__dbt_tmp'):
    def _raise_return(value):
        raise _MacroReturn(value)

    template = Environment(loader=FileSystemLoader('dbt/include/iomete/macros'),
                           extensions=['jinja2.ext.do', ]).get_template('adapters.sql',
                                                                         globals={'return': _raise_return})
    try:
        template.module.iomete__make_temp_relation(relation, suffix)
    except _MacroReturn as macro_return:
        return macro_return.value
    raise AssertionError('macro did not return a relation')


class TestIncrementalStrategyMacros(unittest.TestCase):
    """Render the strategy macros without a cluster and check the Spark SQL they emit."""

    source = _Relation('my_source')
    target = _Relation('my_target')

    def setUp(self):
        self.jinja_env = Environment(loader=FileSystemLoader('dbt/include/iomete/macros'),
                                     extensions=['jinja2.ext.do', ])

        columns = {self.target: ['id', 'country', 'msg', 'only_in_target'],
                   self.source: ['id', 'country', 'msg']}

        def get_columns_in_relation(relation):
            # SparkColumn.quoted backticks the name; the macros interpolate that form.
            return [mock.Mock(quoted='`{}`'.format(name)) for name in columns[relation]]

        adapter = mock.Mock()
        adapter.get_columns_in_relation = get_columns_in_relation

        def _return(value):
            raise _MacroReturn(value)

        self.config = {'on_schema_change': 'append_new_columns'}
        self.default_context = {
            'adapter': adapter,
            'config': SimpleNamespace(get=lambda key, default=None: self.config.get(key, default)),
            'exceptions': SimpleNamespace(raise_compiler_error=_raise_compiler_error),
            'model': {'name': 'my_model'},
            'incremental_validate_on_schema_change': _validate_on_schema_change,
            'return': _return,
        }
        self.default_context['dbt_iomete_validate_no_removed_columns'] = self.jinja_env.get_template(
            'materializations/incremental/validate.sql',
            globals=self.default_context).module.dbt_iomete_validate_no_removed_columns

    def _get_incremental_sql(self, strategy, unique_key=None, incremental_predicates=None):
        template = self.jinja_env.get_template(
            'materializations/incremental/strategies.sql', globals=self.default_context)
        try:
            rendered = template.module.dbt_iomete_get_incremental_sql(
                strategy, self.source, self.target, unique_key, incremental_predicates)
        except _MacroReturn as macro_return:
            return [_squash(sql) for sql in macro_return.value]
        return _squash(rendered)

    @property
    def expected_insert(self):
        return ('insert into table my_target (`id`, `country`, `msg`, `only_in_target`) '
                'select `id`, `country`, `msg`, NULL AS `only_in_target` from my_source')

    def test_delete_insert_unique_key(self):
        statements = self._get_incremental_sql('delete+insert', unique_key='id')

        self.assertEqual(statements, [
            'delete from my_target as DBT_INTERNAL_DEST where exists ( '
            'select 1 from my_source as DBT_INTERNAL_SOURCE '
            'where DBT_INTERNAL_DEST.id <=> DBT_INTERNAL_SOURCE.id )',
            self.expected_insert,
        ])

    def test_delete_insert_composite_unique_key(self):
        statements = self._get_incremental_sql('delete+insert', unique_key=['id', 'country'])

        self.assertEqual(statements[0],
                         'delete from my_target as DBT_INTERNAL_DEST where exists ( '
                         'select 1 from my_source as DBT_INTERNAL_SOURCE '
                         'where DBT_INTERNAL_DEST.id <=> DBT_INTERNAL_SOURCE.id '
                         'and DBT_INTERNAL_DEST.country <=> DBT_INTERNAL_SOURCE.country )')

    def test_delete_insert_without_unique_key_only_inserts(self):
        statements = self._get_incremental_sql('delete+insert')

        self.assertEqual(statements, [self.expected_insert])

    def test_delete_insert_predicates_apply_to_delete_only(self):
        statements = self._get_incremental_sql(
            'delete+insert', unique_key='id',
            incremental_predicates=["DBT_INTERNAL_DEST.day >= '2024-01-01'"])

        self.assertTrue(statements[0].endswith("and DBT_INTERNAL_DEST.day >= '2024-01-01'"),
                        statements[0])
        self.assertEqual(statements[1], self.expected_insert)

    def test_append_returns_a_single_statement(self):
        self.assertEqual(self._get_incremental_sql('append'), self.expected_insert)

    def test_insert_overwrite_uses_the_data_source_v2_form(self):
        sql = self._get_incremental_sql('insert_overwrite')

        self.assertEqual(sql,
                         'insert overwrite my_target (`id`, `country`, `msg`, `only_in_target`) '
                         'select `id`, `country`, `msg`, NULL AS `only_in_target` from my_source')

    def test_insert_overwrite_omits_the_hive_table_keyword_and_partition_clause(self):
        sql = self._get_incremental_sql('insert_overwrite')

        self.assertNotIn('insert overwrite table', sql)
        self.assertNotIn('partition (', sql.lower())

    def test_insert_overwrite_maps_columns_by_name_not_position(self):
        # source columns reordered: the select list must still follow target order
        self.default_context['adapter'].get_columns_in_relation = lambda relation: [
            mock.Mock(quoted='`{}`'.format(name))
            for name in (['id', 'country', 'msg', 'only_in_target'] if relation == self.target
                         else ['msg', 'id', 'country'])]

        sql = self._get_incremental_sql('insert_overwrite')

        self.assertIn('select `id`, `country`, `msg`, NULL AS `only_in_target`', sql)

    def _rename_source_columns(self, names):
        get_columns = self.default_context['adapter'].get_columns_in_relation
        self.default_context['adapter'].get_columns_in_relation = lambda relation: (
            [mock.Mock(quoted='`{}`'.format(name)) for name in names] if relation == self.source
            else get_columns(relation))

    def test_insert_matches_columns_renamed_only_by_case(self):
        # Spark resolves column names case-insensitively, so `ID` still writes `id`
        self._rename_source_columns(['ID', 'Country', 'MSG'])

        self.assertEqual(self._get_incremental_sql('append'), self.expected_insert)

    def test_merge_matches_columns_renamed_only_by_case(self):
        self._rename_source_columns(['ID', 'Country', 'MSG'])
        self.default_context['get_merge_update_columns'] = (
            lambda update_columns, exclude_columns, dest_columns: [c.quoted for c in dest_columns])
        template = self.jinja_env.get_template(
            'materializations/incremental/strategies.sql', globals=self.default_context)

        sql = _squash(template.module.iomete__get_merge_sql(self.target, self.source, 'id', None, None))

        self.assertIn('when matched then update set `id` = DBT_INTERNAL_SOURCE.`id`, '
                      '`country` = DBT_INTERNAL_SOURCE.`country`, `msg` = DBT_INTERNAL_SOURCE.`msg` ', sql)
        self.assertIn('when not matched then insert (`id`, `country`, `msg`) values ( '
                      'DBT_INTERNAL_SOURCE.`id`, DBT_INTERNAL_SOURCE.`country`, DBT_INTERNAL_SOURCE.`msg` )', sql)

    def test_ignore_with_removed_column_fails_before_any_sql_for_every_strategy(self):
        self.config['on_schema_change'] = 'ignore'
        self.default_context['get_merge_update_columns'] = (
            lambda update_columns, exclude_columns, dest_columns: [c.quoted for c in dest_columns])
        self.default_context['get_merge_sql'] = lambda *args, **kwargs: self.jinja_env.get_template(
            'materializations/incremental/strategies.sql').module.iomete__get_merge_sql(*args, **kwargs)

        for strategy in ['append', 'insert_overwrite', 'delete+insert', 'merge']:
            with self.subTest(strategy=strategy):
                with self.assertRaises(_CompilerError) as raised:
                    self._get_incremental_sql(strategy, unique_key='id')

                self.assertIn('missing columns that exist in my_target: only_in_target.',
                              str(raised.exception))


class TestIncrementalMaterialization(unittest.TestCase):
    """The relation an incremental run stages its batch in, per model language."""

    def _staged_relation(self, language):
        from dbt_common.clients.jinja import get_environment
        from dbt.adapters.iomete import SparkRelation

        jinja_env = get_environment()
        jinja_env.loader = FileSystemLoader('dbt/include/iomete/macros')

        staged = []

        def create_table_as(temporary, relation, compiled_code, language='sql'):
            if temporary:
                staged.append(relation)
            return ''

        this = SparkRelation.create(database='my_catalog', schema='my_schema', identifier='my_model')
        template = jinja_env.get_template('materializations/incremental/incremental.sql', globals={
            'config': mock.Mock(get=lambda key, default=None: default),
            'model': {'language': language},
            'this': this,
            'compiled_code': 'select 1',
            'adapter': mock.Mock(),
            'pre_hooks': [],
            'post_hooks': [],
            'dbt_iomete_validate_get_file_format': lambda file_format: file_format,
            'dbt_iomete_validate_get_incremental_strategy': lambda strategy, file_format: strategy,
            'should_full_refresh': lambda: False,
            'incremental_validate_on_schema_change': lambda on_schema_change, default: default,
            'load_relation': lambda relation: relation,
            'make_temp_relation': _make_temp_relation,
            'statement': lambda *args, **kwargs: kwargs['caller'](),
            'run_hooks': lambda hooks: '',
            'create_table_as': create_table_as,
            'process_schema_changes': lambda *args: None,
            'dbt_iomete_get_incremental_sql': lambda *args: 'merge',
            'persist_docs': lambda *args: None,
            'return': lambda value: value,
        })
        template.module.dbt_macro__materialization_incremental_iomete()
        return staged[0]

    def test_sql_model_stages_in_an_unqualified_session_temp_view(self):
        self.assertEqual(str(self._staged_relation('sql')), 'my_catalog__my_schema__my_model__dbt_tmp')

    def test_python_model_staging_relation_is_unchanged(self):
        self.assertEqual(str(self._staged_relation('python')),
                         'my_catalog.global_temp.my_catalog__my_schema__my_model__dbt_tmp')


class TestIncrementalStrategyValidation(unittest.TestCase):
    """The compile-time gate: which strategies are accepted, and what the error names."""

    def setUp(self):
        self.jinja_env = Environment(loader=FileSystemLoader('dbt/include/iomete/macros'),
                                     extensions=['jinja2.ext.do', ])
        self.exceptions = mock.Mock()
        self.template = self.jinja_env.get_template(
            'materializations/incremental/validate.sql',
            globals={'exceptions': self.exceptions, 'return': lambda value: value})

    def _validate(self, raw_strategy, file_format='iceberg'):
        self.template.module.dbt_iomete_validate_get_incremental_strategy(raw_strategy, file_format)
        if not self.exceptions.raise_compiler_error.called:
            return None
        # the mock keeps going where a real raise aborts, so only the first error is the one a user sees
        return _squash(self.exceptions.raise_compiler_error.call_args_list[0][0][0])

    def test_accepted_strategies_do_not_raise(self):
        for strategy in ['append', 'merge', 'delete+insert', 'insert_overwrite']:
            with self.subTest(strategy=strategy):
                self.exceptions.reset_mock()
                self.assertIsNone(self._validate(strategy))

    def test_unknown_strategy_error_lists_the_supported_strategies(self):
        message = self._validate('something_else')

        self.assertIn("Invalid incremental strategy provided: something_else", message)
        self.assertIn("Expected one of: 'append', 'merge', 'delete+insert', 'insert_overwrite'",
                      message)

    def test_non_iceberg_file_formats_are_rejected_for_every_strategy(self):
        for strategy in ['append', 'merge', 'delete+insert', 'insert_overwrite']:
            for file_format in ['csv', 'json', 'jdbc', 'parquet', 'orc']:
                with self.subTest(strategy=strategy, file_format=file_format):
                    self.exceptions.reset_mock()
                    self.assertIn("We only support 'iceberg' file format",
                                  self._validate(strategy, file_format=file_format))


class TestRemovedColumnsValidation(unittest.TestCase):
    """on_schema_change='ignore' fails when the model drops a column the table still has."""

    target_columns = ['`id`', '`keep_col`', '`dropped_col`']

    def setUp(self):
        jinja_env = Environment(loader=FileSystemLoader('dbt/include/iomete/macros'),
                                extensions=['jinja2.ext.do', ])
        self.config = {}
        self.template = jinja_env.get_template(
            'materializations/incremental/validate.sql',
            globals={'config': SimpleNamespace(get=lambda key, default=None: self.config.get(key, default)),
                     'exceptions': SimpleNamespace(raise_compiler_error=_raise_compiler_error),
                     'incremental_validate_on_schema_change': _validate_on_schema_change,
                     'model': {'name': 'my_model'}})

    def _validate(self, on_schema_change, source_columns):
        self.config['on_schema_change'] = on_schema_change
        try:
            self.template.module.dbt_iomete_validate_no_removed_columns(
                'my_target', self.target_columns, ['`{}`'.format(name) for name in source_columns])
        except _CompilerError as error:
            return str(error)
        return None

    def test_ignore_with_removed_column_raises_naming_it(self):
        message = self._validate('ignore', ['id', 'keep_col'])

        self.assertEqual(
            message,
            "Incremental model my_model is missing columns that exist in my_target: dropped_col. "
            "on_schema_change is 'ignore', which does not allow removing columns. "
            "Use 'append_new_columns' to keep them (new rows get NULL), "
            "'sync_all_columns' to drop them, or run with --full-refresh.")

    def test_ignore_with_renamed_column_lists_every_missing_column(self):
        message = self._validate('ignore', ['id', 'keep_col_renamed', 'dropped_col_renamed'])

        self.assertIn('my_target: keep_col, dropped_col.', message)

    def test_ignore_with_only_new_columns_passes(self):
        self.assertIsNone(self._validate('ignore', ['id', 'keep_col', 'dropped_col', 'new_col']))

    def test_ignore_compares_names_case_insensitively(self):
        self.assertIsNone(self._validate('ignore', ['ID', 'Keep_Col', 'DROPPED_COL']))

    def test_unset_on_schema_change_means_ignore(self):
        self.assertIsNotNone(self._validate(None, ['id', 'keep_col']))

    def test_other_modes_allow_removed_columns(self):
        for on_schema_change in ['append_new_columns', 'sync_all_columns', 'fail']:
            with self.subTest(on_schema_change=on_schema_change):
                self.assertIsNone(self._validate(on_schema_change, ['id', 'keep_col']))


class TestSnapshotMergeMacro(unittest.TestCase):
    """dbt 1.9+ snapshot configs: snapshot_meta_column_names and dbt_valid_to_current."""

    def setUp(self):
        # snapshot.sql holds a `{% materialization %}` block, which plain Jinja cannot parse
        from dbt_common.clients.jinja import get_environment

        jinja_env = get_environment()
        jinja_env.loader = FileSystemLoader('dbt/include/iomete/macros')

        self.config = {}
        config = mock.Mock()
        config.get = lambda key, default=None: self.config.get(key, default)

        template = jinja_env.get_template('materializations/snapshot.sql', globals={
            'config': config,
            'get_snapshot_table_column_names': lambda: {'dbt_scd_id': 'dbt_scd_id',
                                                        'dbt_valid_to': 'dbt_valid_to'},
        })
        self.merge_sql = template.module.dbt_macro__iomete__snapshot_merge_sql

    def test_default_column_names(self):
        sql = _squash(self.merge_sql('my_snapshot', 'my_snapshot__dbt_tmp', []))

        self.assertEqual(sql,
                         'merge into my_snapshot as DBT_INTERNAL_DEST '
                         'using my_snapshot__dbt_tmp as DBT_INTERNAL_SOURCE '
                         'on DBT_INTERNAL_SOURCE.dbt_scd_id = DBT_INTERNAL_DEST.dbt_scd_id '
                         'when matched and DBT_INTERNAL_DEST.dbt_valid_to is null '
                         "and DBT_INTERNAL_SOURCE.dbt_change_type in ('update', 'delete') "
                         'then update set dbt_valid_to = DBT_INTERNAL_SOURCE.dbt_valid_to '
                         "when not matched and DBT_INTERNAL_SOURCE.dbt_change_type = 'insert' "
                         'then insert * ;')

    def test_custom_column_names(self):
        self.config['snapshot_table_column_names'] = {'dbt_scd_id': 'scd_id', 'dbt_valid_to': 'valid_to'}

        sql = _squash(self.merge_sql('my_snapshot', 'my_snapshot__dbt_tmp', []))

        self.assertIn('on DBT_INTERNAL_SOURCE.scd_id = DBT_INTERNAL_DEST.scd_id', sql)
        self.assertIn('and DBT_INTERNAL_DEST.valid_to is null', sql)
        self.assertIn('set valid_to = DBT_INTERNAL_SOURCE.valid_to', sql)
        self.assertNotIn('dbt_scd_id', sql)
        self.assertNotIn('dbt_valid_to', sql)

    def test_dbt_valid_to_current_matches_current_rows(self):
        # current rows hold the sentinel instead of null, so the update must match on either
        self.config['dbt_valid_to_current'] = "to_timestamp('9999-12-31')"

        sql = _squash(self.merge_sql('my_snapshot', 'my_snapshot__dbt_tmp', []))

        self.assertIn("when matched and ( DBT_INTERNAL_DEST.dbt_valid_to = to_timestamp('9999-12-31') "
                      'or DBT_INTERNAL_DEST.dbt_valid_to is null )', sql)


class TestSnapshotCreatesMissingSchema(unittest.TestCase):

    def setUp(self):
        from dbt_common.clients.jinja import get_environment

        jinja_env = get_environment()
        jinja_env.loader = FileSystemLoader('dbt/include/iomete/macros')

        self.created_schemas = []

        def create_schema(relation):
            self.created_schemas.append(relation)
            raise _MacroReturn(relation)

        config = mock.Mock()
        config.get = lambda key, default=None: default

        template = jinja_env.get_template('materializations/snapshot.sql', globals={
            'config': config,
            'model': {'name': 'my_snapshot', 'database': 'spark_catalog', 'schema': 'analytics'},
            'get_or_create_relation': lambda **kwargs: (False, SimpleNamespace(is_table=True)),
            # the sandbox refuses to call Mock methods
            'adapter': SimpleNamespace(check_schema_exists=lambda database, schema: False),
            'api': SimpleNamespace(Relation=SimpleNamespace(create=lambda **kwargs: kwargs)),
            'create_schema': create_schema,
        })
        self.materialization = template.module.dbt_macro__materialization_snapshot_iomete

    def test_missing_schema_is_created_from_a_relation(self):
        with self.assertRaises(_MacroReturn):
            self.materialization()

        self.assertEqual(self.created_schemas, [{'database': 'spark_catalog', 'schema': 'analytics'}])


class TestSnapshotTargetValidation(unittest.TestCase):

    def setUp(self):
        from dbt_common.clients.jinja import get_environment

        jinja_env = get_environment()
        jinja_env.loader = FileSystemLoader('dbt/include/iomete/macros')

        self.target_relation = mock.Mock(is_table=True, provider='iceberg', table_fields=[])
        def raise_compiler_error(message):
            raise _MacroReturn(message)

        config = mock.Mock()
        config.get = lambda key, default=None: default

        template = jinja_env.get_template('materializations/snapshot.sql', globals={
            'config': config,
            'model': {'name': 'my_snapshot', 'database': 'spark_catalog', 'schema': 'analytics'},
            'get_or_create_relation': lambda **kwargs: (True, self.target_relation),
            # the sandbox refuses to call Mock methods
            'exceptions': SimpleNamespace(raise_compiler_error=raise_compiler_error),
        })
        self.materialization = template.module.dbt_macro__materialization_snapshot_iomete

    def _error(self):
        with self.assertRaises(_MacroReturn) as raised:
            self.materialization()
        return _squash(raised.exception.value)

    def test_existing_table_that_could_not_be_described_asks_to_rerun(self):
        self.target_relation.provider = None
        self.target_relation.table_fields = None

        self.assertEqual(self._error(),
                         'Could not read the details of the existing table spark_catalog.analytics.my_snapshot '
                         'while listing the schema (see the warning above). Re-run dbt.')

    def test_existing_table_in_another_format_is_rejected(self):
        self.target_relation.provider = 'parquet'

        self.assertEqual(self._error(),
                         "The existing table spark_catalog.analytics.my_snapshot is in another format than 'iceberg'")

    def test_described_table_without_provider_is_rejected_as_another_format(self):
        self.target_relation.provider = None

        self.assertEqual(self._error(),
                         "The existing table spark_catalog.analytics.my_snapshot is in another format than 'iceberg'")


class TestTableMaterialization(unittest.TestCase):

    def setUp(self):
        from dbt_common.clients.jinja import get_environment

        jinja_env = get_environment()
        jinja_env.loader = FileSystemLoader('dbt/include/iomete/macros')

        self.old_relation = None
        self.dropped = []

        def statement(name, language=None, caller=None):
            return caller()

        config = mock.Mock()
        config.get = lambda key, default=None: default

        template = jinja_env.get_template('materializations/table.sql', globals={
            'config': config,
            'model': {'language': 'sql', 'alias': 'my_table', 'database': 'spark_catalog', 'schema': 'analytics'},
            # the sandbox refuses to call Mock methods
            'adapter': SimpleNamespace(get_relation=lambda **kwargs: self.old_relation,
                                       drop_relation=self.dropped.append),
            'api': SimpleNamespace(Relation=SimpleNamespace(create=lambda **kwargs: 'my_table')),
            'run_hooks': lambda hooks: '',
            'pre_hooks': [],
            'post_hooks': [],
            'statement': statement,
            'create_table_as': lambda temporary, relation, compiled_code, language: '',
            'compiled_code': 'select 1',
            'persist_docs': lambda relation, model: None,
            'return': lambda value: value,
        })
        self.materialization = template.module.dbt_macro__materialization_table_iomete

    def _drops_old_relation(self, **relation):
        self.old_relation = SimpleNamespace(**relation)
        self.materialization()
        return self.dropped == [self.old_relation]

    def test_existing_iceberg_table_is_replaced_without_drop(self):
        self.assertFalse(self._drops_old_relation(is_table=True, is_iceberg=True, table_fields=[]))

    def test_existing_table_that_could_not_be_described_is_replaced_without_drop(self):
        self.assertFalse(self._drops_old_relation(is_table=True, is_iceberg=None, table_fields=None))

    def test_existing_non_iceberg_table_is_dropped(self):
        self.assertTrue(self._drops_old_relation(is_table=True, is_iceberg=False, table_fields=[]))

    def test_existing_view_is_dropped(self):
        self.assertTrue(self._drops_old_relation(is_table=False, is_iceberg=None, table_fields=None))

class TestSnapshotStagingRelation(unittest.TestCase):

    def test_staging_is_an_unqualified_session_temp_view(self):
        from dbt_common.clients.jinja import get_environment
        from dbt.adapters.iomete import SparkRelation

        jinja_env = get_environment()
        jinja_env.loader = FileSystemLoader('dbt/include/iomete/macros')
        adapters = Environment(loader=FileSystemLoader('dbt/include/iomete/macros'),
                               extensions=['jinja2.ext.do', ]).get_template('adapters.sql')

        statements = []

        def _raise_return(value):
            raise _MacroReturn(value)

        def statement(name, **kwargs):
            statements.append(_squash(kwargs['caller']()))
            return ''

        template = jinja_env.get_template('materializations/snapshot.sql', globals={
            'make_temp_relation': _make_temp_relation,
            'snapshot_staging_table': lambda strategy, sql, target_relation: 'select 1',
            'statement': statement,
            'create_table_as': adapters.module.iomete__create_table_as,
            'return': _raise_return,
        })
        target = SparkRelation.create(database='my_catalog', schema='my_schema', identifier='my_snapshot')

        try:
            template.module.dbt_macro__iomete_build_snapshot_staging_table(mock.Mock(), 'select 1', target)
            self.fail('macro did not return a relation')
        except _MacroReturn as macro_return:
            staging = macro_return.value

        self.assertEqual(staging.type, 'view')
        self.assertEqual(statements, ['create or replace temporary view '
                                      'my_catalog__my_schema__my_snapshot__dbt_tmp as select 1'])
