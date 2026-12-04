"use strict";

const byId = (id) => document.getElementById(id);
const count = new Intl.NumberFormat("en-US").format;
const usd = new Intl.NumberFormat("en-US", {style: "currency", currency: "USD"}).format;
const money = (cents) => usd(Number(cents) / 100);

function el(tag, content, className) {
  const node = document.createElement(tag);
  if (content !== undefined) node.textContent = content;
  if (className) node.className = className;
  return node;
}

function table(headers, rows) {
  const wrapper = el("div", undefined, "table");
  wrapper.tabIndex = 0;
  wrapper.setAttribute("role", "region");
  wrapper.setAttribute("aria-label", "Recorded values");
  const grid = el("table");
  const head = grid.createTHead().insertRow();
  for (const title of headers) {
    const cell = el("th", title);
    cell.scope = "col";
    head.append(cell);
  }
  const body = grid.createTBody();
  for (const values of rows) {
    const row = body.insertRow();
    for (const value of values) row.append(el("td", value));
  }
  wrapper.append(grid);
  return wrapper;
}

const fields = (pairs) => table(["Recorded field", "Value"], pairs);

function card(title, detail) {
  const node = el("article", undefined, "card");
  node.append(el("h3", title), el("p", detail));
  return node;
}

function stat(value, label) {
  const node = el("div", undefined, "stat");
  node.append(el("strong", value), el("p", label));
  return node;
}

function expandable(summary, content) {
  const node = el("details");
  node.append(el("summary", summary), content);
  return node;
}

function bind(selectId, outputId, render) {
  const select = byId(selectId);
  const output = byId(outputId);
  const update = () => output.replaceChildren(...render(select.value));
  select.addEventListener("change", update);
  update();
}

function publication(value, warehouse, parity) {
  const {trials, failed_candidate: failures} = warehouse;
  if (value === "failed") {
    return [
      el("h3", "Rejected · January remained current", "reject"),
      table(["Control", "Record", "Expected cents", "Actual cents", "Difference"], failures.map((r) => [
        r.rule, r.record_id || "All receivables", count(r.expected), count(r.actual), r.actual - r.expected,
      ])),
      fields([["Retained January release", trials.january_snapshot.release_id]]),
    ];
  }
  if (value === "restored") {
    const names = ["incremental_correction", "clean_full", "replay"];
    return [
      el("h3", "Published · identical results across 12 products"),
      el("p", "A higher-version tombstone removed the incorrect credit. Incremental correction, a clean reconstruction, and duplicate replay produced the same March release."),
      table(["Recorded trial", "Elapsed (s)", "Release"], names.map((name) => [
        name.replaceAll("_", " "), trials[name].seconds, trials[name].release_id,
      ])),
      el("p", warehouse.measurement),
    ];
  }
  return [
    el("h3", `${parity.invoices} invoice balances and the shipment aggregate matched`),
    el("p", "The parity run pinned both releases to the same cutoff and independent source controls."),
    fields([["UTC cutoff", parity.cutoff], ["Warehouse release", parity.warehouse_release],
      ["Spark release", parity.spark_release], ["Source controls SHA-256", parity.control_digest]]),
  ];
}

function lineage(value, trace, consumer) {
  const invoice = trace.sample_invoice;
  const source = invoice.source_provenance;
  if (value === "source") return [fields([
    ["Source topic", source.topic], ["Partition", source.partition], ["Offset", source.offset],
    ["PostgreSQL LSN", source.lsn], ["Transaction ID", source.tx_id], ["Operation", `${source.operation} (insert)`],
  ])];
  if (value === "kafka") return [fields([
    ["Canonical topic : partition : offset", invoice.origin], ["Event ID", invoice.event_id],
    ["Entity revision", invoice.entity_version],
  ])];
  if (value === "delta") return [fields([
    ["Silver history version", trace.silver_history_version], ["Published release", trace.export_release],
    ["Balance", money(invoice.outstanding_cents)], ["UTC cutoff", trace.business_cutoff],
  ])];
  return [
    fields([["Separate portable API release", consumer.release_id], ["Issued", money(consumer.receivable.issued_cents)],
      ["Adjustment", money(consumer.receivable.adjustment_cents)], ["Allocated", money(consumer.receivable.allocated_cents)],
      ["Outstanding", money(consumer.receivable.outstanding_cents)]]),
    table(["Contributing entity", "ID", "Revision", "Source event ID"], consumer.source_contributions.map((record) => [
      record.entity_type, record.entity_id, record.entity_version, record.event_id,
    ])),
  ];
}

function benchmark(value, performance) {
  const {spark, formats, layout, compaction} = performance;
  if (value === "layout") return [
    el("h3", `${count(layout.rows)} rows · DuckDB ${layout.duckdb}, ${layout.threads} threads`),
    table(["Layout", "Files", "Stored bytes", "Median (s)"], Object.entries(layout.results).map(([name, v]) => [
      name.replaceAll("_", " "), v.file_count, count(v.stored_bytes), v.median_seconds,
    ])),
    el("p", `${layout.repeats} measured runs per layout with a ${layout.cache}. Each returned 23 carrier groups.`),
  ];
  if (value === "compaction") return [
    el("h3", `${count(compaction.rows)} rows · Delta Lake`),
    fields([["Before", `${compaction.before.files} files`], ["After", `${compaction.after.files} file`],
      ["Compaction", `${compaction.compaction_seconds} s`],
      ["Identical 37 route totals", compaction.same_37_route_totals ? "Verified" : "Failed"],
      ["Original version via time travel", compaction.precompaction_time_travel_verified ? "Verified" : "Failed"]]),
    el("p", "File counts describe the compaction result. The two single-run scans had different cache states."),
  ];
  if (value === "formats") return [
    el("h3", `${count(formats.rows)} rows · filter and aggregate`),
    table(["Format", "Stored bytes", "Median (s)"], Object.entries(formats.results).map(([name, v]) => [
      name.replaceAll("_", " "), count(v.stored_bytes), v.median_seconds,
    ])),
    el("p", formats.measurement),
    ...Object.entries(formats.results).map(([name, v]) => expandable(`${name.replaceAll("_", " ")} physical plan`, el("pre", v.plan))),
  ];
  const variants = Object.entries(spark.trials[value]);
  return [
    el("h3", `${count(spark.rows)} rows · Spark ${spark.spark} on ${spark.master}`),
    table(["Variant", "Median (s)", "Shuffle bytes written", "Selected files", "Selected bytes"], variants.map(([name, v]) => [
      name, v.median_seconds, count(v.shuffle_bytes), v.files, count(v.selected_file_bytes),
    ])),
    el("p", `${spark.repetitions} timed trials after warm-up. Each variant reproduced the same output digest. Selected bytes describe candidate files.`),
    ...variants.map(([name, v]) => expandable(`${name} physical plan`, el("pre", v.plan))),
  ];
}

function render(data) {
  const {warehouse, parity, consumer, trace, cdc, repair, recovery} = data;
  const last = trace.kafka_batches.at(-1);
  const offsets = Object.values(last.end_offset)[0];
  byId("summary").replaceChildren(
    stat(`${Math.abs(warehouse.failed_candidate[0].actual - warehouse.failed_candidate[0].expected)}¢`, "Variance that blocked publication"),
    stat(count(parity.invoices), "Invoice balances matched in Spark and dbt"),
    stat(count(cdc.current_records), "Current source records reconstructed"),
  );
  bind("decision", "decision-output", (choice) => publication(choice, warehouse, parity));
  bind("stage", "lineage-output", (choice) => lineage(choice, trace, consumer));
  byId("operations-output").replaceChildren(
    card("CDC reconstruction", `${count(cdc.unique_business_events)} revisions across ${cdc.kafka_partitions} Kafka partitions. ${count(cdc.current_records)} current records matched PostgreSQL and the generated controls. Restart read ${cdc.resumed_input_records} pending revisions.`),
    card("Captured Kafka positions", `End offsets by partition: ${Object.entries(offsets).map(([partition, offset]) => `${partition} = ${offset}`).join(", ")}. Backlog ${last.backlog}. Bronze catch-up batch ${(last.milliseconds / 1000).toFixed(3)} s.`),
    card("Source reconciliation", `${repair.repaired_revisions} missing changes recovered with a duplicate payment in the input. The repaired current state matched the source.`),
    card("Restart and late data", `A separate ${recovery.scale}-shipment run caught up in ${recovery.restart_to_caught_up_seconds} s after restart. ${recovery.late_rows_dropped_from_live} beyond-watermark rows missed the provisional feed. Silver retained the valid correction and held the failed candidate back.`),
  );
  const ship = consumer.shipments;
  byId("products-output").replaceChildren(
    card("Freight", `${ship.shipment_count} shipments, ${ship.completed} deliveries, ${ship.on_time} on time. The report groups service levels by carrier.`),
    card("Finance", `${money(warehouse.expected_outstanding_cents)} outstanding across ${parity.invoices} invoices. Receivables expose allocations, credits, age bands, and contributing events.`),
    card("Memberships", `${money(warehouse.membership_mrr_cents)} monthly recurring revenue at the March close. The dimensional model tracks growth, churn, and retention.`),
    card("Locations", `${warehouse.verified_products.locations} sites and ${warehouse.verified_products.location_utilization} site-days. Utilization pairs daily visits with historically effective site capacity.`),
  );
  const change = warehouse.known_plan_correction;
  byId("correction").append(fields([["Membership", change.membership_id], ["Plan", change.plan_id],
    ["Entity revision", change.entity_version], ["From UTC", change.valid_from], ["Until UTC (exclusive)", change.valid_to],
    ["Monthly price", money(change.monthly_price_cents)], ["Site", change.location_id]]));
  byId("governance").append(
    fields([["Finance token requesting receivables", `HTTP ${consumer.access.finance_receivables_http_status}`],
      ["Analyst token requesting receivables", `HTTP ${consumer.access.analyst_finance_http_status}`],
      ["Logistic regression Brier score", consumer.ml.model_brier.toFixed(4)],
      ["Constant baseline Brier score", consumer.ml.baseline_brier.toFixed(4)]]),
    el("p", "Lower Brier scores are better. The simple baseline outperformed the trained model on the recorded chronological holdout."),
  );
  bind("benchmark", "benchmark-output", (choice) => benchmark(choice, data.performance));
}

async function load() {
  try {
    const response = await fetch("./evidence.json");
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
    render(await response.json());
    byId("status").hidden = true;
  } catch (error) {
    byId("status").textContent = "The evidence could not load. Try reloading this page.";
    console.error(error);
  }
}

load();
