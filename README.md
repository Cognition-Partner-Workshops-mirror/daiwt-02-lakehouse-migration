# daiwt_02

## Migration CI

Install `python -m pip install -r requirements-dev.txt`. Add a directory under
`src/units/<name>/` with `unit.yml` and ordered SQL files; no shared registry.
Run `migration-ci fetch-goldens` then `migration-ci check` (or
`migration-ci check --goldens /path/to/local/goldens`). `pytest --goldens PATH`
runs the same offline gate. Plain pytest validates structure without remote data.
PRs run offline checks only. Manually dispatch integrate for dev integration,
then promote for production. Reset destroys only the selected bundle and its
bronze/silver/gold/verification schemas, never the landing golden volume.
Framework fixes propagate by running `migration-ci sync .` from a new framework
version and opening a PR for the changed vendored files.

## Clean demo baseline

Framework version: **1.0.5**. No migrated units are present. The legacy source is
[daiwt-02-enterprise-etl](https://github.com/Cognition-Partner-Workshops-mirror/daiwt-02-enterprise-etl).
Historical source, business-rule and orchestration references remain in `docs/`.

`golden/manifest.json` is unchanged. `estate.yml` points to the separate normalized
fixture volume `/Volumes/daiwt_02_mig_prod/migration_ci_fixtures/golden`; its
manifest is recorded in `golden/normalized-manifest.json`. This copy contains only
D0, uses list-based file metadata, maps all 18 output CSVs to tables using the
legacy parity contract, and uses lowercase source basenames for bronze tables.
All 56 CSV files retain their original contents and SHA-256 checksums. The
original `/Volumes/daiwt_02_mig_prod/landing/golden` is never overwritten.
Column types come from the legacy SQL Server SSDT DDL, with per-column source
references recorded in the normalized manifest. Report types follow the legacy
report queries. Spatial WKT, binary hex and computed JSON/text remain strings;
numeric, boolean, date and timestamp columns use portable framework types.

This baseline intentionally configures **D0 only**. It does not implement or run
D1/D2 cumulative replay. Understand and Migrate are separate later demo steps.
The empty-estate offline gate validates framework wiring, not business parity.

## Validate one unit in Databricks

After pushing your unit branch and passing offline D0 parity, dispatch from
`main` (once the workflow is on `main`). The `ref` input is the same-repo branch
being tested; the workflow loads only its named unit into the main harness.

```sh
gh workflow run validate-unit.yml --ref main \
  --repo Cognition-Partner-Workshops-mirror/daiwt-02-lakehouse-migration \
  -f unit=dim_supplier -f suffix=_dim_supplier -f ref=devin/example-branch
```

Open the run with `gh run list --workflow validate-unit.yml` and
`gh run view <run-id> --web`. The Actions summary records the tested commit,
Databricks job run ID and expected/actual rows plus verdict for each output.
The bundle run log links to the Databricks run. The workflow appends its run ID
and attempt to the suffix, deploys in `daiwt_02_mig_dev`, and removes its job
and suffixed schemas after publishing the result, including on parity failure.
Report a cleanup failure rather than running the unsuffixed reset workflow.

The job uses frozen D0 source fixtures and upstream output snapshots in place
of other units. It requires managed, parameterized SQL write targets. It does
not prove the upstream implementations work together; run the normal dev
integration once the slice has merged.

## Render a discovery lineage report

Run `python scripts/render_domain_lineage.py lineage.json lineage.html` and
attach the HTML to the discovery thread. The input has a `title`, distinct
`legacy` and `target` graphs, and an `evidence` list. Minimal example:

```json
{
  "title": "Purchasing & Stock",
  "legacy": {"nodes": [{"id": "dw", "label": "DailyETLMain"}], "edges": []},
  "target": {"nodes": [{"id": "item", "label": "dim_stock_item", "wave": 1, "coverage": "Expected output"}], "edges": []},
  "evidence": [{
    "unit": "dim_stock_item", "file": "wwi-ssis/wwi-ssis/DailyETLMain.dtsx",
    "symbol": "Load Stock Item Dimension", "coverage": "Expected output",
    "golden": "outputs/D0/tables/Dimension.Stock_Item.csv"
  }]
}
```

Edges use `{"from": "parent-id", "to": "child-id"}` and may include a `label`.
Include package/task nodes and precedence edges in the legacy view; include
source, staging and target tables and their dependencies in the target view.
Set `wave` and `coverage` on unit nodes, and use evidence rows for input,
output and uncaptured behavior. No live data or network access is needed
to open the generated report.
