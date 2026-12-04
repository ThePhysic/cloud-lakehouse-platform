# Implementation provenance and reuse

The original work includes the synthetic relational sources, canonical event contracts, CDC normalization and repair, version-aware streaming merges, independent financial reconciliation and publication controls, dimensional dbt models, cross-engine comparison, and analytical consumers. The project also includes reproducible fault and performance harnesses and deployment configurations. The evidence explorer reads the recorded outputs of those harnesses.

The design draws on PostgreSQL logical replication and Debezium snapshot/WAL capture, Kafka partition-local ordering, Spark Structured Streaming checkpoint and watermark semantics, Delta Lake table history, and dimensional fact and effective-dated dimension modeling. dbt builds and tests the models. Airflow coordinates interval workloads. FastAPI, MLflow, and Power BI consume release-scoped products. AWS and Databricks configurations adapt those boundaries to managed services. [Architecture](architecture.md) · [Stream runbook](../lakehouse/README.md) · [Model and publication rules](../warehouse/README.md)

The project integrates upstream technologies through their documented interfaces. Dependency declarations and CI locks identify third-party packages, which remain subject to their respective licenses and terms. The repository includes native Power BI project definitions and local captures. Microsoft distributes Power BI.

The source reference includes a subset of U.S. Census Bureau ANSI/FIPS state codes and state names. Freight, invoice, member, and visit records in the reports are synthetic. [Reference attribution](../sources/reference/README.md)

The project is published for technical inspection. The repository has no project-wide open-source license. The repository owner's code, documentation, and figures are subject to the owner's copyright and GitHub's applicable terms. [GitHub licensing information](https://docs.github.com/en/repositories/managing-your-repositorys-settings-and-features/customizing-your-repository/licensing-a-repository)

Existing topic, environment, schema, and artifact identifiers are retained for compatibility and provenance.

## Rebuild the evidence explorer

Run `python scripts/build_evidence.py` from the repository root. The static bundle in `dist/explorer` contains selected evidence from recorded reports. The builder strips temporary filesystem paths from Spark plans. The site runs without credentials or API access.

Install `matplotlib==3.10.8` and run `python scripts/plot_evidence.py` to regenerate the benchmark graphics and the 1280 × 640 preview. To exercise browsing, install `playwright==1.65.3` and run `python scripts/check_explorer.py --channel msedge` with Microsoft Edge installed, or install Playwright Chromium and omit the channel. Pass `--url https://thephysic.github.io/cloud-lakehouse-platform/` to verify the public site anonymously.

The Python 3.12 CI lock headers record their regeneration commands. The portable workflow reports branch coverage for the Python components it exercises and attaches the XML report alongside the portable demonstration. The separate CDC job attaches its reconstruction counts. GitHub Pages deploys the explicit static bundle. [Platform workflows](../.github/workflows)
