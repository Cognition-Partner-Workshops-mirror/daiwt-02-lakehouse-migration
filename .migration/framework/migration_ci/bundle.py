from pathlib import Path

from databricks.bundles.core import Resources
from databricks.bundles.jobs import Job
from sqlglot import exp

from .model import IDENTIFIER, discover, estate, statements
from .runtime import validate_unit


def validate_sql(sql):
    sandbox = 'migration_ci_validation'
    if sandbox in sql.lower():
        raise ValueError('validation_unit SQL must not use the internal validation identifier')
    sql = IDENTIFIER.sub(lambda m: f'{sandbox}.{m[1].lower()}.{m[2]}', sql)
    for statement in statements(sql):
        target = statement.this
        if isinstance(statement, exp.Create):
            if statement.kind not in ('TABLE', 'VIEW') or statement.find(exp.LocationProperty):
                raise ValueError('validation_unit permits only managed tables and views')
        elif not isinstance(statement, (exp.Delete, exp.Insert, exp.Merge, exp.Update)):
            raise ValueError('validation_unit permits only table/view DDL and table DML')
        if isinstance(target, exp.Schema):
            target = target.this
        if not isinstance(target, exp.Table) or target.catalog != sandbox:
            raise ValueError('validation_unit write targets must use the catalog and schema parameters')


def load_resources(bundle):
    root = Path.cwd()
    config = estate(root)
    units, _, graph = discover(root)
    validation_unit = bundle.variables.get('validation_unit') or ''
    if validation_unit:
        if bundle.target != 'dev':
            raise ValueError('validation_unit requires the dev bundle target')
        units = validate_unit(config, units, validation_unit, bundle.variables.get('catalog'),
                              bundle.variables.get('schema_suffix'))
        graph = {validation_unit: set()}
    keys = {n: [f'{n}__{i + 1}' for i in range(len(u['sql']))] for n, u in units.items()}
    script = '.migration/framework/migration_ci/runner.py'
    def python_task(key, action, dependencies):
        params = [action, '--catalog', '${var.catalog}', '--drop', '{{job.parameters.drop}}',
                  '--run-id', '{{job.run_id}}', '--schema-suffix', '${var.schema_suffix}']
        if validation_unit:
            params += ['--validation-unit', validation_unit]
        return {'task_key': key, 'depends_on': [{'task_key': d} for d in dependencies],
                'environment_key': 'migration', 'spark_python_task': {
                    'python_file': script, 'parameters': params}}
    first_task = 'seed' if validation_unit else 'land_bronze'
    tasks = [python_task(first_task, 'land', [])]
    for name, unit in units.items():
        for i, file in enumerate(unit['sql']):
            if validation_unit:
                validate_sql((unit['directory'] / file).read_text())
            deps = [keys[name][i - 1]] if i else [keys[n][-1] for n in sorted(graph[name])] or [first_task]
            tasks.append({'task_key': keys[name][i], 'depends_on': [{'task_key': d} for d in deps],
                          'sql_task': {'warehouse_id': '${var.warehouse_id}',
                                       'file': {'path': str((unit['directory'] / file).relative_to(root))},
                                       'parameters': {'catalog': '${var.catalog}', 'bronze_schema': 'bronze${var.schema_suffix}',
                                                      'silver_schema': 'silver${var.schema_suffix}', 'gold_schema': 'gold${var.schema_suffix}',
                                                      'drop': '{{job.parameters.drop}}', 'golden_path': '${var.golden_path}'}}})
    tasks.append(python_task('parity', 'parity', [v[-1] for v in keys.values()] or [first_task]))
    tasks[-1]['run_if'] = 'ALL_DONE'
    resources = Resources()
    resources.add_resource('migration', Job.from_dict({
        'name': '[${bundle.target}${var.schema_suffix}] migration', 'max_concurrent_runs': 1,
        'parameters': [{'name': 'drop', 'default': 'D0' if validation_unit else config['drops'][0]}],
        'environments': [{'environment_key': 'migration', 'spec': {'environment_version': '2',
                         'dependencies': ['PyYAML>=6,<7', 'sqlglot>=26,<29', 'duckdb>=1.2,<2', 'databricks-sdk>=0.85,<1']}}],
        'tasks': tasks,
    }))
    return resources
