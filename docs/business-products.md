# Business data products and consumers

| Product | Grain and interpretation |
|---|---|
| Shipment performance | One aggregate for the release cutoff. Completed shipments have a delivery timestamp. On-time delivery counts completed shipments delivered at or before the promise. Divide on-time by completed and retain both counts through rollups. |
| Receivables | One invoice and currency at the reporting cutoff. Outstanding cents equal issued cents plus signed adjustments less valid payment allocations. A payment can settle multiple amounts over time. Separate cash receipt, allocation and recognized invoice amounts. Aggregate a balance across invoices at one date. |
| Membership movement | One reporting period end and location. The model compares opening and closing membership state. Retention divides retained opening members by opening active members. MRR sums active plans' monthly recurring prices at close. Use the latest visible period when reporting balances across dates. |
| Location utilization | Visits per location per day with the site's daily capacity. Across several days, divide total visits by total available capacity. |
| Shipment features | One completed shipment with a usable historical dispatch observation. Carrier, route, dispatch weekday and promised transit hours are available at prediction. Delivery time supplies the evaluation label. |

The source fixture uses USD cents. Corrections to a historical membership plan can change attribution of visits and billing records at their business event times. A churn ratio needs its opening population. Membership MRR is a plan run rate, while billing and cash report distinct events. The dbt sources, models, tests and dependency edges document the implemented rules. [Warehouse models](../warehouse/dbt/models) · [Reconciliation and correction experiment](../reports/warehouse-experiment.json)

### Query an approved release

Set `P7_WAREHOUSE_STATE` to the absolute path of the desired warehouse state directory, for example `.p7/demo/warehouse/2025-03-31`. Set `P7_API_CREDENTIALS` to a JSON object mapping separately generated secret tokens to `analyst`, `finance` or `operator`. Generate each token with `python -c "import secrets; print(secrets.token_urlsafe(32))"` and keep the mapping in local process environment or a secret store. Start the service on loopback.

```sh
python -m uvicorn api.app:from_environment --factory --host 127.0.0.1 --port 8787
```

Use the interactive OpenAPI documentation at `/docs` with a bearer token. Analysts can read delivery performance, membership movement and location utilization. A finance role can read invoice balances and their contributing source IDs. An operator can inspect the latest attempt, source cutoff and age of the last published release. A failed first publication returns HTTP 503 with its failure classification on the operator endpoint. Each product read verifies the manifest identity and the entire CSV checksum before releasing the requested page. The scan budget includes checksum verification. The serving account needs read-only access to publications and attempt metadata.

For a balance drill-through, select an invoice from `/v1/finance/receivables`, then request `/v1/finance/receivable-lineage` with its exact `invoice_id` as a URL-encoded query parameter. This preserves identifiers containing slashes, dot segments, or other reserved URL characters. The path form `/v1/finance/receivables/{invoice_id}/lineage` also accepts slash-separated identifiers. The source event IDs join back to the canonical envelope and its raw landing record. The governed API exposes identifiers and versions. Raw payload inspection requires separate source access. The demo exercises an allowed finance read and a denied analyst read against the same release.

Pass the returned `release_id` on subsequent paginated requests or lineage lookups. If a newer publication becomes current between requests, the API returns HTTP 409 and the consumer can start again at offset zero.

### Reproduce the predictive experiment

`scripts/demo.py` creates a local MLflow file tracking store inside the specified work directory. The pipeline verifies the feature file's SHA-256, chooses a chronological evaluation split, fits the feature encoder on training rows, and excludes training outcomes learned at or after the first evaluation prediction. The baseline predicts the training delay fraction. The comparison model is regularized logistic regression.

Each run stores training and test shipment IDs, publication and source digests, model coefficients, feature ordering, class labels, software versions and Brier scores. The synthetic fixture is intended to verify point-in-time data delivery. Inspect `demo.json` for the measured comparison, including runs in which the simpler baseline performed better. The local store contains record-level provenance and should have the same access restrictions as the feature data.
