import json
import subprocess
import sys
from pathlib import Path


def test_render_standalone_lineage(tmp_path):
    source, html = tmp_path / 'lineage.json', tmp_path / 'lineage.html'
    source.write_text(json.dumps({
        'title': 'Purchasing & Stock',
        'legacy': {
            'nodes': [{'id': 'p', 'label': 'DailyETLMain'}, {'id': 't', 'label': 'Get Updates'},
                      {'id': 'l', 'label': 'Load Dimension'}],
            'edges': [{'from': 'p', 'to': 't', 'label': 'Success precedence'},
                      {'from': 't', 'to': 'l'},
                      {'from': 'p', 'to': 'l', 'label': 'Direct precedence'}],
        },
        'target': {
            'nodes': [{'id': 's', 'label': 'bronze.suppliers'},
                      {'id': 'u', 'label': 'gold.dim_supplier', 'wave': 2, 'coverage': 'Expected output'}],
            'edges': [{'from': 's', 'to': 'u'}],
        },
        'evidence': [{'unit': 'dim_supplier', 'file': 'DailyETLMain.dtsx',
                      'symbol': '<GetUpdates>', 'coverage': 'Expected output',
                      'golden': 'outputs/D0/tables/Dimension.Supplier.csv'}],
    }))
    script = Path(__file__).resolve().parents[1] / 'scripts/render_domain_lineage.py'
    subprocess.run([sys.executable, str(script), str(source), str(html)], check=True)
    content = html.read_text()
    assert content.count('<svg ') == 2
    assert 'marker-end="url(#legacy-arrow)"' in content
    assert 'd="M243 63 Q271 63 271 12 H544 Q544 63 572 63"><title>Direct precedence</title>' in content
    assert 'marker-end="url(#target-arrow)"' in content
    assert 'W2 · gold.dim_supplier' in content
    assert '>D0: Expected output</text>' in content
    assert 'Purchasing &amp; Stock' in content
    assert 'DailyETLMain.dtsx' in content
    assert '&lt;GetUpdates&gt;' in content
    assert 'outputs/D0/tables/Dimension.Supplier.csv' in content
    assert 'Expected output' in content
    assert '<script' not in content and '<link' not in content
