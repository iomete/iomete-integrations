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


def _match_column(name, column_names):
    from dbt.adapters.iomete import SparkAdapter

    return SparkAdapter.match_column(SimpleNamespace(spark_case_sensitive=lambda: False), name, column_names)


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
        adapter.match_column = _match_column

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
            globals={'adapter': SimpleNamespace(match_column=_match_column),
                     'config': SimpleNamespace(get=lambda key, default=None: self.config.get(key, default)),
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


class TestSyncColumnSchemas(unittest.TestCase):
    """sync_all_columns changes types, then adds, then drops; Iceberg decides which type changes are allowed."""

    def setUp(self):
        from dbt.adapters.iomete import SparkColumn
        self.column = SparkColumn

        jinja_env = Environment(loader=FileSystemLoader('dbt/include/iomete/macros'),
                                extensions=['jinja2.ext.do', ])
        self.statements = []
        self.spark_major_version = mock.Mock(return_value=3)

        def alter_relation_add_remove_columns(relation, add_columns, remove_columns):
            if add_columns:
                self.statements.append(('add', [c.name for c in add_columns]))
            if remove_columns:
                self.statements.append(('drop', [c.name for c in remove_columns]))

        self.template = jinja_env.get_template(
            'materializations/incremental/on_schema_change.sql',
            globals={
                'adapter': SimpleNamespace(quote=lambda name: f'`{name}`',
                                           spark_major_version=self.spark_major_version),
                'log': lambda message: '',
                'alter_column_types': lambda relation, changes: self.statements.append(
                    ('types', [(c['column_name'], c['new_type']) for c in changes])),
                'alter_relation_add_remove_columns': alter_relation_add_remove_columns,
                'alter_column_type': lambda relation, name, new_type: self.statements.append(
                    ('type', name, new_type)),
            })

    def _sync(self, on_schema_change, target, source):
        """`target` and `source` map column name to type; the dict is built as dbt-core builds it."""
        target_columns = [self.column(column=name, dtype=dtype) for name, dtype in target.items()]
        self.template.module.iomete__sync_column_schemas(on_schema_change, 'my_target', {
            'source_not_in_target': [self.column(column=name, dtype=dtype)
                                     for name, dtype in source.items() if name not in target],
            'target_not_in_source': [c for c in target_columns if c.name not in source],
            'new_target_types': [{'column_name': name, 'new_type': source[name]}
                                 for name in target if name in source and source[name] != target[name]],
            'target_columns': target_columns,
        })

    def test_changes_types_then_adds_then_drops(self):
        self._sync('sync_all_columns',
                   target={'id': 'int', 'x': 'int', 'gone': 'string'},
                   source={'id': 'int', 'x': 'string', 'new': 'int'})

        self.assertEqual(self.statements, [('type', 'x', 'string'), ('add', ['new']), ('drop', ['gone'])])

    def test_one_type_change_does_not_read_the_spark_version(self):
        self._sync('sync_all_columns', target={'id': 'int', 'x': 'int'}, source={'id': 'int', 'x': 'bigint'})

        self.assertEqual(self.statements, [('type', 'x', 'bigint')])
        self.spark_major_version.assert_not_called()

    def test_spark_3_changes_each_type_in_its_own_statement(self):
        self._sync('sync_all_columns',
                   target={'id': 'int', 'x': 'int', 'y': 'int', 'gone': 'string'},
                   source={'id': 'int', 'x': 'bigint', 'y': 'string', 'new': 'int'})

        self.assertEqual(self.statements, [
            ('type', 'x', 'bigint'),
            ('type', 'y', 'string'),
            ('add', ['new']),
            ('drop', ['gone']),
        ])

    def test_spark_4_changes_all_types_in_one_statement(self):
        self.spark_major_version.return_value = 4

        self._sync('sync_all_columns',
                   target={'id': 'int', 'x': 'int', 'y': 'int', 'gone': 'string'},
                   source={'id': 'int', 'x': 'bigint', 'y': 'string', 'new': 'int'})

        self.assertEqual(self.statements, [
            ('types', [('x', 'bigint'), ('y', 'string')]),
            ('add', ['new']),
            ('drop', ['gone']),
        ])

    def test_spark_version_failure_fails_before_any_alter(self):
        self.spark_major_version.side_effect = RuntimeError('Could not read the Spark version')

        with self.assertRaisesRegex(RuntimeError, 'Could not read the Spark version'):
            self._sync('sync_all_columns',
                       target={'id': 'int', 'x': 'int', 'y': 'int', 'gone': 'string'},
                       source={'id': 'int', 'x': 'bigint', 'y': 'string', 'new': 'int'})

        self.assertEqual(self.statements, [])

    def test_append_new_columns_only_adds_columns(self):
        self._sync('append_new_columns',
                   target={'id': 'int', 'x': 'int', 'y': 'int', 'gone': 'string'},
                   source={'id': 'int', 'x': 'string', 'y': 'string', 'new': 'int'})

        self.assertEqual(self.statements, [('add', ['new'])])
        self.spark_major_version.assert_not_called()


class TestAlterColumnsQuoting(unittest.TestCase):
    """Column names are quoted, so a name like `line.total` is not read as a nested field."""

    def setUp(self):
        from dbt.adapters.iomete import SparkColumn
        self.column = SparkColumn
        self.statements = []

        def statement(name, **kwargs):
            self.statements.append(_squash(kwargs['caller']()))
            return ''

        self.template = Environment(loader=FileSystemLoader('dbt/include/iomete/macros'),
                                    extensions=['jinja2.ext.do', ]).get_template('adapters.sql', globals={
                                        'adapter': SimpleNamespace(quote=lambda name: f'`{name}`'),
                                        'run_query': lambda sql: self.statements.append(_squash(sql)),
                                        'statement': statement,
                                    })
        self.alter = self.template.module.iomete__alter_relation_add_remove_columns

    def test_add_and_drop_quote_column_names(self):
        relation = mock.MagicMock(type='table')
        relation.__str__.return_value = 'my_table'

        self.alter(relation, [self.column(column='line.total', dtype='int')], [self.column(column='order', dtype='string')])

        self.assertEqual(self.statements, [
            'alter table my_table drop column `order`',
            'alter table my_table add columns `line.total` int',
        ])

    def test_type_changes_go_in_one_statement_with_quoted_column_names(self):
        self.template.module.iomete__alter_column_types('my_table', [
            {'column_name': 'line.total', 'new_type': 'bigint'},
            {'column_name': 'order', 'new_type': 'double'},
        ])

        self.assertEqual(self.statements, ['alter table my_table alter column `line.total` type bigint, `order` type double'])

    def test_one_type_change_quotes_the_column_name(self):
        self.template.module.iomete__alter_column_type('my_table', 'order', 'bigint')

        self.assertEqual(self.statements, ['alter table my_table alter column `order` type bigint;'])


class _FakeAdapter:
    """Stands in for the adapter, with the real column matching."""

    def __init__(self):
        self.events = []

    def __getattr__(self, name):
        from dbt.adapters.iomete import SparkAdapter

        return getattr(SparkAdapter, name).__get__(self)

    def spark_case_sensitive(self):
        return False

    def drop_relation(self, relation):
        self.events.append('drop')

    def convert_type(self, agate_table, index):
        return 'bigint'

    def quote_seed_column(self, name, quote_config):
        return name

    def add_query(self, sql, **kwargs):
        pass


class TestSeedColumnTypes(unittest.TestCase):
    """The seed macros use the column_types of the model they are given."""

    def setUp(self):
        def _return(value):
            raise _MacroReturn(value)

        self.adapter = _FakeAdapter()
        empty_clause = lambda *args, **kwargs: ''
        self.macros = Environment(loader=FileSystemLoader('dbt/include/iomete/macros'),
                                  extensions=['jinja2.ext.do', ]).get_template(
            'materializations/seed.sql', globals={
                'adapter': self.adapter,
                'config': SimpleNamespace(get=lambda key, default=None: {'column_types': {'amount': 'string'}}.get(key)),
                'this': SimpleNamespace(render=lambda: 'my_seed'),
                'get_batch_size': lambda: 100,
                'get_binding_char': lambda: '%s',
                'create_csv_table': lambda model, agate_table: self.adapter.events.append('create'),
                'statement': lambda name, caller: '',
                'return': _return,
                **dict.fromkeys(['file_format_clause', 'partition_cols', 'clustered_cols', 'location_clause',
                                 'comment_clause', 'tblproperties_clause'], empty_clause),
            }).module
        self.table = SimpleNamespace(column_names=('id', 'amount'), rows=[(1, 5)])

    @staticmethod
    def _model(column_types):
        return {'name': 'my_seed', 'config': {'column_types': column_types}}

    def _render(self, macro, column_types):
        with self.assertRaises(_MacroReturn) as raised:
            macro(self._model(column_types), self.table)
        return _squash(raised.exception.value)

    def test_types_of_the_given_model_apply(self):
        for key in ['amount', 'Amount']:
            with self.subTest(key=key):
                column_types = {key: 'decimal(10,2)'}

                self.assertIn('id bigint,amount decimal(10,2)',
                              self._render(self.macros.iomete__create_csv_table, column_types))
                self.assertIn('cast(%s as bigint),cast(%s as decimal(10,2))',
                              self._render(self.macros.iomete__load_csv_rows, column_types))

    def test_two_keys_for_one_column_fail_before_the_table_is_dropped(self):
        from dbt_common.exceptions import DbtRuntimeError

        with self.assertRaisesRegex(DbtRuntimeError, "two column_types keys for the CSV column 'amount'"):
            self.macros.iomete__reset_csv_table(
                self._model({'Amount': 'string', 'AMOUNT': 'int'}), True, 'my_seed', self.table)

        self.assertEqual(self.adapter.events, [])


class TestExistingDocColumns(unittest.TestCase):
    """Which descriptions are saved, by the name in the YAML."""

    def _existing(self, names, table_columns):
        def _return(value):
            raise _MacroReturn(value)

        self.warnings = []
        adapter = _FakeAdapter()
        adapter.get_columns_in_relation = lambda relation: [SimpleNamespace(name=name) for name in table_columns]
        macros = Environment(loader=FileSystemLoader('dbt/include/iomete/macros'),
                             extensions=['jinja2.ext.do', ]).get_template('adapters.sql', globals={
                                 'adapter': adapter,
                                 'exceptions': SimpleNamespace(warn=self.warnings.append),
                                 'return': _return,
                             }).module
        with self.assertRaises(_MacroReturn) as raised:
            macros.iomete_get_existing_doc_columns('my_table', names)
        return raised.exception.value

    def test_unquoted_names_are_read_as_spark_sql(self):
        table_columns = ['a`b', 'line total', 'dotted.name', 'address']
        names = ['`a``b`', '`a``b`.field', '`line total`', '`dotted.name`', 'address.city', 'ADDRESS.`zip.code`']

        self.assertEqual(self._existing({name: {} for name in names}, table_columns), names)
        self.assertEqual(self.warnings, [])

    def test_quoted_names_are_read_as_they_are(self):
        self.assertEqual(self._existing({'a.b': {'quote': True}, '`a.b`': {'quote': True}}, ['a.b']), ['a.b'])
        self.assertIn('not present in the database: `a.b`', self.warnings[0])


class TestSnapshotMergeMacro(unittest.TestCase):
    """dbt 1.9+ snapshot configs: snapshot_meta_column_names and dbt_valid_to_current."""

    def setUp(self):
        # snapshot.sql holds a `{% materialization %}` block, which plain Jinja cannot parse
        from dbt_common.clients.jinja import get_environment
        from dbt.adapters.iomete import SparkColumn

        jinja_env = get_environment()
        jinja_env.loader = FileSystemLoader('dbt/include/iomete/macros')

        self.config = {}
        config = mock.Mock()
        config.get = lambda key, default=None: self.config.get(key, default)

        template = jinja_env.get_template('materializations/snapshot.sql', globals={
            'adapter': SimpleNamespace(
                quote=lambda name: f'`{name}`',
                get_columns_in_relation=lambda relation: [SparkColumn(name, 'int') for name in ('id', 'removed`col')],
                match_column=_match_column),
            'config': config,
            'get_snapshot_table_column_names': lambda: {'dbt_scd_id': 'dbt_scd_id',
                                                        'dbt_valid_to': 'dbt_valid_to'},
        })
        self.merge_sql = template.module.dbt_macro__iomete__snapshot_merge_sql

    def test_default_column_names(self):
        sql = _squash(self.merge_sql('my_snapshot', 'my_snapshot__dbt_tmp', ['`id`']))

        self.assertEqual(sql,
                         'merge into my_snapshot as DBT_INTERNAL_DEST '
                         'using my_snapshot__dbt_tmp as DBT_INTERNAL_SOURCE '
                         'on DBT_INTERNAL_SOURCE.dbt_scd_id = DBT_INTERNAL_DEST.dbt_scd_id '
                         'when matched and DBT_INTERNAL_DEST.dbt_valid_to is null '
                         "and DBT_INTERNAL_SOURCE.dbt_change_type in ('update', 'delete') "
                         'then update set dbt_valid_to = DBT_INTERNAL_SOURCE.dbt_valid_to '
                         "when not matched and DBT_INTERNAL_SOURCE.dbt_change_type = 'insert' "
                         'then insert (`id`, `removed``col`) values ( DBT_INTERNAL_SOURCE.`id`, NULL ) ;')

    def test_custom_column_names(self):
        self.config['snapshot_table_column_names'] = {'dbt_scd_id': 'scd_id', 'dbt_valid_to': 'valid_to'}

        sql = _squash(self.merge_sql('my_snapshot', 'my_snapshot__dbt_tmp', ['`id`']))

        self.assertIn('on DBT_INTERNAL_SOURCE.scd_id = DBT_INTERNAL_DEST.scd_id', sql)
        self.assertIn('and DBT_INTERNAL_DEST.valid_to is null', sql)
        self.assertIn('set valid_to = DBT_INTERNAL_SOURCE.valid_to', sql)
        self.assertNotIn('dbt_scd_id', sql)
        self.assertNotIn('dbt_valid_to', sql)

    def test_dbt_valid_to_current_matches_current_rows(self):
        # current rows hold the sentinel instead of null, so the update must match on either
        self.config['dbt_valid_to_current'] = "to_timestamp('9999-12-31')"

        sql = _squash(self.merge_sql('my_snapshot', 'my_snapshot__dbt_tmp', ['`id`']))

        self.assertIn("when matched and ( DBT_INTERNAL_DEST.dbt_valid_to = to_timestamp('9999-12-31') "
                      'or DBT_INTERNAL_DEST.dbt_valid_to is null )', sql)


class TestSnapshotTargetValidation(unittest.TestCase):

    def setUp(self):
        from dbt_common.clients.jinja import get_environment

        jinja_env = get_environment()
        jinja_env.loader = FileSystemLoader('dbt/include/iomete/macros')

        self.provider = 'iceberg'

        def get_provider(relation):
            if isinstance(self.provider, Exception):
                raise self.provider
            return self.provider

        def raise_compiler_error(message):
            raise _MacroReturn(message)

        config = mock.Mock()
        config.get = lambda key, default=None: default

        template = jinja_env.get_template('materializations/snapshot.sql', globals={
            'config': config,
            'model': {'name': 'my_snapshot', 'database': 'spark_catalog', 'schema': 'analytics'},
            'get_or_create_relation': lambda **kwargs: (True, SimpleNamespace(is_table=True)),
            # the sandbox refuses to call Mock methods
            'adapter': SimpleNamespace(get_provider=get_provider),
            'exceptions': SimpleNamespace(raise_compiler_error=raise_compiler_error),
        })
        self.materialization = template.module.dbt_macro__materialization_snapshot_iomete

    def _error(self):
        with self.assertRaises(_MacroReturn) as raised:
            self.materialization()
        return _squash(raised.exception.value)

    def test_existing_table_in_another_format_is_rejected(self):
        self.provider = 'parquet'

        self.assertEqual(self._error(),
                         "The existing table spark_catalog.analytics.my_snapshot is in another format than 'iceberg'")

    def test_described_table_without_provider_is_rejected_as_another_format(self):
        self.provider = None

        self.assertEqual(self._error(),
                         "The existing table spark_catalog.analytics.my_snapshot is in another format than 'iceberg'")

    def test_describe_error_fails_the_snapshot(self):
        from dbt_common.exceptions import DbtRuntimeError

        self.provider = DbtRuntimeError("Connection reset by peer")

        with self.assertRaisesRegex(DbtRuntimeError, "Connection reset by peer"):
            self.materialization()


class TestTableMaterialization(unittest.TestCase):

    def setUp(self):
        from dbt_common.clients.jinja import get_environment

        jinja_env = get_environment()
        jinja_env.loader = FileSystemLoader('dbt/include/iomete/macros')

        self.old_relation = None
        self.provider = 'iceberg'
        self.described = []
        self.dropped = []
        self.config = {}
        self.events = []

        def statement(name, language=None, caller=None):
            return caller()

        def run_hooks(hooks):
            self.events.append(hooks)
            return ''

        def get_provider(relation):
            self.events.append('describe')
            self.described.append(relation)
            if isinstance(self.provider, Exception):
                raise self.provider
            return self.provider

        config = mock.Mock()
        config.get = lambda key, default=None: self.config.get(key, default)

        template = jinja_env.get_template('materializations/table.sql', globals={
            'config': config,
            'model': {'language': 'sql', 'alias': 'my_table', 'database': 'spark_catalog', 'schema': 'analytics'},
            # the sandbox refuses to call Mock methods
            'adapter': SimpleNamespace(get_relation=lambda **kwargs: self.old_relation,
                                       get_provider=get_provider,
                                       drop_relation=self.dropped.append),
            'api': SimpleNamespace(Relation=SimpleNamespace(create=lambda **kwargs: 'my_table')),
            'run_hooks': run_hooks,
            'pre_hooks': 'pre_hooks',
            'post_hooks': 'post_hooks',
            'statement': statement,
            'create_table_as': lambda temporary, relation, compiled_code, language: '',
            'compiled_code': 'select 1',
            'persist_docs': lambda relation, model: None,
            'return': lambda value: value,
        })
        self.materialization = template.module.dbt_macro__materialization_table_iomete

    def _drops_old_relation(self, is_table=True):
        self.old_relation = SimpleNamespace(is_table=is_table)
        self.materialization()
        return self.dropped == [self.old_relation]

    def test_existing_iceberg_table_is_replaced_without_drop(self):
        self.assertFalse(self._drops_old_relation())

    def test_existing_non_iceberg_table_is_dropped(self):
        self.provider = 'parquet'

        self.assertTrue(self._drops_old_relation())

    def test_existing_format_is_read_before_pre_hooks(self):
        self._drops_old_relation()

        self.assertEqual(self.events, ['describe', 'pre_hooks', 'post_hooks'])

    def test_existing_view_is_dropped_without_describe(self):
        self.assertTrue(self._drops_old_relation(is_table=False))
        self.assertEqual(self.described, [])

    def test_non_iceberg_model_drops_without_describe(self):
        self.config['file_format'] = 'parquet'

        self.assertTrue(self._drops_old_relation())
        self.assertEqual(self.described, [])

    def test_describe_error_fails_before_drop(self):
        from dbt_common.exceptions import DbtRuntimeError

        self.provider = DbtRuntimeError("Connection reset by peer")

        with self.assertRaisesRegex(DbtRuntimeError, "Connection reset by peer"):
            self._drops_old_relation()
        self.assertEqual(self.dropped, [])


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
