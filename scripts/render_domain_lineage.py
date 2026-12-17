#!/usr/bin/env python3
import argparse
import json
from graphlib import TopologicalSorter
from html import escape
from pathlib import Path
from textwrap import wrap


def graph(section, name):
    nodes = {node['id']: node for node in section['nodes']}
    if len(nodes) != len(section['nodes']) or not nodes:
        raise ValueError(f'{name} must have unique nodes')
    predecessors = {key: [] for key in nodes}
    for edge in section['edges']:
        source, target = edge['from'], edge['to']
        if source not in nodes or target not in nodes:
            raise ValueError(f'{name}: unknown edge endpoint {source} → {target}')
        predecessors[target].append(source)

    depths, counts, positions = {}, {}, {}
    for key in TopologicalSorter(predecessors).static_order():
        depth = max((depths[parent] + 1 for parent in predecessors[key]), default=0)
        depths[key] = depth
        positions[key] = (25 + 275 * depth, 25 + 108 * counts.get(depth, 0))
        counts[depth] = counts.get(depth, 0) + 1
    width, height = 275 * len(counts) - 10, 108 * max(counts.values()) + 20
    drawing = [f'<svg role="img" aria-label="{escape(name)}" width="{width}" height="{height}" '
               f'viewBox="0 0 {width} {height}">',
               f'<defs><marker id="{name}-arrow" markerWidth="8" markerHeight="8" refX="7" refY="4" '
               'orient="auto"><path d="M0 0 L8 4 L0 8 Z"/></marker></defs>']
    for edge in section['edges']:
        source, target = edge['from'], edge['to']
        sx, sy = positions[source]
        tx, ty = positions[target]
        start, end = sx + 218, tx - 3
        sy, ty = sy + 38, ty + 38
        middle = (start + end) // 2
        label = escape(edge.get('label') or f"{nodes[source]['label']} → {nodes[target]['label']}")
        if ty == sy and depths[target] - depths[source] > 1:
            lane = sy - 51
            path = (f'M{start} {sy} Q{start + 28} {sy} {start + 28} {lane} '
                    f'H{end - 28} Q{end - 28} {ty} {end} {ty}')
        else:
            path = f'M{start} {sy} C{middle} {sy} {middle} {ty} {end} {ty}'
        drawing.append(f'<path class="edge" marker-end="url(#{name}-arrow)" '
                       f'd="{path}"><title>{label}</title></path>')
    for key, node in nodes.items():
        x, y = positions[key]
        wave = node.get('wave')
        if wave is not None and (type(wave) is not int or wave < 1):
            raise ValueError('wave must be a positive integer')
        label = node['label']
        text = f'W{wave} · {label}' if wave else label
        coverage = node.get('coverage')
        color = f' style="--node-fill:hsl({(wave * 73 + 130) % 360} 70% 90%)"' if wave else ''
        lines = wrap(text, 29)
        if len(lines) > 2:
            lines = [lines[0], lines[1][:28] + '…']
        tooltip = f'{text} — D0: {coverage}' if coverage else text
        drawing.append(f'<g{color}><title>{escape(tooltip)}</title><rect x="{x}" y="{y}" width="218" height="76" rx="10"/>')
        for i, line in enumerate(lines):
            drawing.append(f'<text x="{x + 11}" y="{y + 24 + i * 19}">{escape(line)}</text>')
        if coverage:
            badge = f'D0: {coverage}'
            if len(badge) > 31:
                badge = badge[:30] + '…'
            drawing.append(f'<text class="coverage" x="{x + 11}" y="{y + 62}">{escape(badge)}</text>')
        drawing.append('</g>')
    return '<div class="diagram">' + ''.join(drawing) + '</svg></div>'


def render(data):
    title = escape(data['title'])
    rows = []
    for row in data['evidence']:
        cells = ''.join(f'<td>{escape(row[key])}</td>' for key in ('unit', 'file', 'symbol', 'coverage'))
        rows.append(f'<tr>{cells}<td>{escape(row.get("golden", "—"))}</td></tr>')
    return f'''<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>{title}</title>
<style>
body {{font: 15px system-ui,sans-serif; color: #16263a; background: #f4f7fb; margin: 0}}
main {{max-width: 1080px; margin: auto; padding: 24px}}
h1 {{font-size: 2rem; margin: 0}} h2 {{font-size: 1.2rem; margin: 0 0 6px}}
p {{margin: 0 0 12px; color: #405675}}
section {{background: white; border: 1px solid #dae4f0; border-radius: 14px; margin-top: 16px; padding: 16px}}
.diagram,.evidence {{overflow-x: auto}} svg {{display: block}}
rect {{fill: var(--node-fill,#edf3fd); stroke: #7d94b0}} text {{fill: #16263a; font-size: 13px}}
.coverage {{fill: #405675; font-size: 11px; font-weight: 600}}
.edge {{stroke: #596f8c; fill: none; stroke-width: 1.5}} marker path {{fill: #596f8c}}
table {{border-collapse: collapse; width: 100%}}
th,td {{text-align: left; vertical-align: top; padding: 8px 10px; border-bottom: 1px solid #dae4f0}}
th {{background: #edf3fd}} td {{overflow-wrap: anywhere; min-width: 95px}}
</style>
</head><body><main>
<h1>{title}</h1><p>Legacy control flow, target data dependencies, and frozen D0 evidence.</p>
<section><h2>Legacy execution order</h2>
<p>Declared SSIS package and task order, not a record of a live run.</p>{graph(data['legacy'], 'legacy')}</section>
<section><h2>Target data dependencies</h2>
<p>Arrows show dependencies. W1, W2 and later labels identify migration waves.</p>{graph(data['target'], 'target')}</section>
<section><h2>D0 evidence</h2><div class="evidence"><table>
<thead><tr><th>Unit</th><th>Source file</th><th>Symbol</th><th>D0 coverage</th><th>Golden path</th></tr></thead>
<tbody>{''.join(rows)}</tbody></table></div></section>
</main></body></html>
'''


def main():
    parser = argparse.ArgumentParser(description='Render domain lineage JSON as self-contained HTML.')
    parser.add_argument('lineage', type=Path)
    parser.add_argument('html', type=Path)
    args = parser.parse_args()
    args.html.write_text(render(json.loads(args.lineage.read_text(encoding='utf-8'))), encoding='utf-8')


if __name__ == '__main__':
    main()
