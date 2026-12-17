import io
import json
import shutil
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from databricks.bundles.core import Bundle

from migration_ci.bundle import load_resources, validate_sql
from migration_ci.runtime import run


CATALOG = 'daiwt_02_mig_dev'
BRONZE = 'inputs/D0/tables/Supplier.csv'
UPSTREAM = 'outputs/D0/tables/Dimension.Supplier.csv'
OUTPUT = 'outputs/D0/tables/Fact.Purchase.csv'


@pytest.fixture
def repo(tmp_path, monkeypatch):
    shutil.copy(Path(__file__).resolve().parents[1] / 'estate.yml', tmp_path)
    for name, table, golden, query in (
        ('dim_supplier', 'dim_supplier', UPSTREAM, 'SELECT 1 AS id'),
        ('fact_purchase', 'fact_purchase', OUTPUT,
         "SELECT s.id FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_supplier') s "
         "JOIN IDENTIFIER(:catalog || '.' || :bronze_schema || '.supplier') b USING (id)"),
    ):
        unit = tmp_path / 'src/units' / name
        unit.mkdir(parents=True)
        (unit / 'unit.yml').write_text(
            f'name: {name}\nlayer: gold\nsql: [load.sql]\noutputs:\n'
            f'- table: gold.{table}\n  golden: {golden}\n  keys: [id]\n'
            'offline: false\nreason: Databricks-only test unit\n'
        )
        (unit / 'load.sql').write_text(
            f"CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.' || :gold_schema || '.{table}') AS {query}"
        )
    monkeypatch.chdir(tmp_path)
    return tmp_path


@pytest.fixture
def services(monkeypatch):
    manifest = {'files': [
        {'path': BRONZE, 'source_table': 'purchasing.supplier', 'columns': ['id']},
        {'path': UPSTREAM, 'table': 'gold.dim_supplier', 'columns': ['id']},
        {'path': OUTPUT, 'table': 'gold.fact_purchase', 'columns': ['id']},
    ]}
    spark, client, frame = Mock(), Mock(), Mock()
    client.files.download.side_effect = lambda path: SimpleNamespace(contents=io.BytesIO(
        json.dumps(manifest).encode() if path.endswith('/manifest.json') else b'id\n1\n'
    ))
    spark.createDataFrame.return_value = frame
    frame.select.return_value = frame
    frame.withColumn.return_value = frame
    functions = Mock()
    monkeypatch.setitem(sys.modules, 'pyspark', SimpleNamespace())
    monkeypatch.setitem(sys.modules, 'pyspark.sql', SimpleNamespace(
        SparkSession=SimpleNamespace(builder=SimpleNamespace(getOrCreate=lambda: spark)), functions=functions
    ))
    monkeypatch.setitem(sys.modules, 'pyspark.sql.types', SimpleNamespace(
        StructType=Mock(), StructField=Mock(), StringType=Mock()
    ))
    monkeypatch.setattr('databricks.sdk.WorkspaceClient', lambda: client)
    return spark, client, frame


def bundle(unit, suffix, catalog=CATALOG, target='dev'):
    return Bundle(target=target, variables={'catalog': catalog, 'validation_unit': unit, 'schema_suffix': suffix})


def test_validation_bundle_rejects_unknown_unit_and_unsafe_target(repo):
    with pytest.raises(ValueError, match='Unknown validation unit'):
        load_resources(bundle('missing_unit', '_test'))
    with pytest.raises(ValueError, match='nonempty'):
        load_resources(bundle('fact_purchase', ''))
    with pytest.raises(ValueError, match='dev bundle target'):
        load_resources(bundle('fact_purchase', '_test', target='prod'))
    with pytest.raises(ValueError, match=CATALOG):
        load_resources(bundle('fact_purchase', '_test', catalog='daiwt_02_mig_prod'))


def test_validation_bundle_runs_only_selected_unit(repo, monkeypatch):
    resource = Mock()
    monkeypatch.setattr('migration_ci.bundle.Resources', lambda: resource)
    load_resources(bundle('fact_purchase', '_purchase'))
    _, job = resource.add_resource.call_args.args
    assert [task.task_key for task in job.tasks] == ['seed', 'fact_purchase__1', 'parity']
    assert job.tasks[1].depends_on[0].task_key == 'seed'
    assert job.tasks[2].depends_on[0].task_key == 'fact_purchase__1'
    assert job.tasks[0].spark_python_task.parameters[-2:] == ['--validation-unit', 'fact_purchase']
    load_resources(bundle('', ''))
    _, job = resource.add_resource.call_args.args
    assert [task.task_key for task in job.tasks] == [
        'land_bronze', 'dim_supplier__1', 'fact_purchase__1', 'parity'
    ]


@pytest.mark.parametrize('sql', [
    'CREATE TABLE daiwt_02_mig_prod.gold.bad AS SELECT 1',
    'INSERT OVERWRITE DIRECTORY "/Volumes/daiwt_02_mig_prod/fixtures/data" SELECT 1',
])
def test_validation_rejects_nonisolated_writes(sql):
    with pytest.raises(ValueError, match='validation_unit'):
        validate_sql(sql)


def test_seed_only_external_inputs_in_distinct_schemas(repo, services):
    _, client, frame = services
    for suffix in ('_fact_purchase_first', '_fact_purchase_second'):
        run('land', repo, CATALOG, 'D0', '42', suffix, 'fact_purchase')
    downloads = [call.args[0].split('/golden/')[-1] for call in client.files.download.call_args_list]
    assert downloads == ['manifest.json', BRONZE, UPSTREAM] * 2
    writes = {call.args[0] for call in frame.write.mock_calls if call[0].endswith('saveAsTable')}
    assert writes == {
        f'`{CATALOG}`.`{layer}_{suffix}`.`{table}`'
        for suffix in ('fact_purchase_first', 'fact_purchase_second')
        for layer, table in (('bronze', 'supplier'), ('gold', 'dim_supplier'))
    }


def test_validation_parity_fails_on_same_count_wrong_content(repo, services):
    spark, _, _ = services
    spark.sql.return_value.collect.return_value = [('2',)]
    with pytest.raises(RuntimeError, match='Strict multiset parity failed'):
        run('parity', repo, CATALOG, 'D0', '42', '_purchase', 'fact_purchase')
    rows, _ = spark.createDataFrame.call_args.args
    assert rows == [{'run_id': '42', 'drop': 'D0', 'unit': 'fact_purchase',
                     'table': 'gold.fact_purchase', 'golden_rows': 1, 'actual_rows': 1,
                     'status': 'FAIL', 'detail': 'row count or content mismatch'}]
