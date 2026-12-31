# Uber pickups pipeline

A PySpark and Delta Lake pipeline on Databricks: one CSV goes through bronze, silver and gold tables. It is tested in Docker and deployed by GitHub Actions.

| Folder | What it holds |
|---|---|
| `notebooks/` | Five learning notebooks. Self-contained, start here. |
| `src/uber_pipeline/` | The same logic as testable functions |
| `jobs/` | Thin notebooks that read, call `src/`, write and check |
| `tests/` | Unit tests for `src/` |
| `databricks.yml`, `resources/` | The job as code, with `dev` and `prod` targets  |
| `.github/workflows/` | Test on every pull request, deploy on merge to `main` |

## Test

```bash
docker build -t uber-pipeline .
docker run --rm uber-pipeline
```

## Deploy your dev copy

Upload the CSV to `/Volumes/workspace/uber/raw/` first (`notebooks/01_bronze` creates that folder).

```bash
databricks auth login --host https://<your-workspace-url>
databricks bundle validate
databricks bundle deploy
databricks bundle run uber_pipeline
```

## Deploy prod

Add the GitHub repository secrets `DATABRICKS_HOST` and `DATABRICKS_TOKEN`, then merge a pull request into `main`.
