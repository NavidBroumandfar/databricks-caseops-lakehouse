# Databricks CaseOps Lakehouse

[![CaseOps Lakehouse. Trace a record back to its source document.](docs/visuals/cover.svg)](https://github.com/NavidBroumandfar/databricks-caseops-lakehouse/wiki)

[Project guide](https://github.com/NavidBroumandfar/databricks-caseops-lakehouse/wiki) · [Worked example](https://github.com/NavidBroumandfar/databricks-caseops-lakehouse/wiki/Walkthrough) · [Design decisions](https://github.com/NavidBroumandfar/databricks-caseops-lakehouse/wiki/Architecture)

**A payment service goes down for 42 minutes.** The [sample incident report](examples/incident_report_sample.md) lists four affected systems, the time of the rollback and the steps taken to restore service. What should the next team receive, and how can they check it against the original?

<picture>
  <source media="(max-width: 760px)" srcset="docs/visuals/workflow-mobile.svg">
  <img width="100%" src="docs/visuals/workflow.svg" alt="Bronze, Silver and Gold keep the source traceable. Eligible records can leave the lakehouse. Exceptions go to review.">
</picture>

[Pipeline](src/pipelines/run_databricks_pipeline.py) · [Review queue](src/pipelines/review_queue.py) · [Full architecture](docs/assets/databricks-caseops-architecture-flow.svg)

I designed the pipeline to preserve the source, extract the details and decide whether a record is ready to leave the system. You can trace the example from the [incident report](examples/incident_report_sample.md) through the [expected extraction](examples/expected_silver_incident_report.json) to the [routing decision](examples/expected_gold_incident_report.json). An [unrecognised document](examples/quarantine_gold_record.json) stays in the review queue with no export path.

[Run the incident example](#run-the-incident-example) · [Inspect the contract](docs/bedrock-handoff-contract.md) · [See the workspace checks](#what-ran-in-databricks)

## Why keep three versions of a document?

If a reviewer spots a mistake, I want them to see where it first appeared. The three stages answer different questions.

| Stage | What a reviewer can check | Databricks function |
| :--- | :--- | :--- |
| [Bronze](src/pipelines/ingest_bronze.py) | Which file came in and what text did the parser recover? | `ai_parse_document` |
| [Silver](src/pipelines/extract_silver.py) | Which fields did the extractor find? Which required values are missing? | `ai_extract` |
| [Gold](src/pipelines/classify_gold.py) | Where should this case go and does the record meet the export rules? | `ai_classify` |

Each stage keeps identifiers linking it to the previous one. Separate [evaluation checks](docs/evaluation-plan.md) cover parsing, extraction, classification and traceability. The [data contracts](docs/data-contracts.md) describe what the records must contain.

## Run the incident example

Use a fresh checkout with Python 3.10 or later. This local version uses rules in place of Databricks AI Functions. It writes files to `output/` and needs no cloud account.

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-dev.txt
.venv/bin/python src/pipelines/ingest_bronze.py \
  --input examples/incident_report_sample.md \
  --document-class-hint incident_report --source-system local_dev
.venv/bin/python src/pipelines/extract_silver.py --input-dir output/bronze
.venv/bin/python src/pipelines/classify_gold.py \
  --input-dir output/silver --bronze-dir output/bronze \
  --report-dir output/reports --bundle-dir output/reports \
  --delivery-dir output/delivery --review-queue-dir output/review_queue
```

Look under `output/gold/exports/incident_management/` for incident `INC-2025-042`. Compare its `affected_systems` list with the four entries in the source.

**What that check revealed.** In a local run, the record passed the export checks even though the rule-based extractor included lines from the timeline in the systems list. A schema can check that the value is a list of strings. Checking what belongs in that list requires comparing it with the source. I would add a regression test for that section boundary before relying on this field downstream.

<details>
<summary>Run the test suite and evaluate each stage</summary>

```bash
.venv/bin/python -m pytest -q
.venv/bin/python src/evaluation/run_evaluation.py \
  --bronze-dir output/bronze --silver-dir output/silver --gold-dir output/gold
```

Look in `output/eval/` for the combined JSON and text reports. To isolate one stage, run the matching command below.

```bash
.venv/bin/python src/evaluation/eval_bronze.py --input-dir output/bronze
.venv/bin/python src/evaluation/eval_silver.py --input-dir output/silver
.venv/bin/python src/evaluation/eval_gold.py --input-dir output/gold
.venv/bin/python src/evaluation/eval_traceability.py \
  --bronze-dir output/bronze --silver-dir output/silver --gold-dir output/gold
```

The [evaluation guide](examples/evaluation/README.md) covers individual files and optional MLflow logging. To try a regulatory document, start with `examples/fda_warning_letter_sample.md` and the class hint `fda_warning_letter`. Use a separate checkout if you want to compare single-document runs.

</details>

<details>
<summary>Check the export bundle and local delivery record</summary>

The demo writes a batch manifest and report under `output/reports/`. The files under `output/delivery/` describe the delivery event and the proposed Delta Share. This check reads the latest files from the demo.

```bash
.venv/bin/python - <<'PY'
import json
from pathlib import Path
from src.pipelines.handoff_bundle_validation import validate_handoff_bundle
from src.pipelines.delivery_validation import validate_delivery_layer, write_validation_result

def latest(files):
    return max(files, key=lambda p: p.stat().st_mtime_ns)

bundle = latest(Path("output/reports").glob("handoff_bundle_*.json"))
checks = validate_handoff_bundle(bundle)
print("Bundle checks passed", checks.checks_passed, "of", checks.checks_run)

events = Path("output/delivery")
event = latest(events.glob("delivery_event_*.json"))
result = validate_delivery_layer(
    pipeline_run_id=json.loads(event.read_text())["pipeline_run_id"],
    delivery_event_path=event,
    share_manifest_path=events / "delta_share_preparation_manifest.json",
    workspace_mode="local_repo_only",
)
print(result.validation_status)
print(write_validation_result(result, Path("output/validation")))
PY
```

Expect `not_provisioned` locally. The manifest contains setup instructions and the local command creates no share in Unity Catalog. See the [delivery validation guide](docs/delivery-runtime-validation.md) for workspace checks.

</details>

<details>
<summary>Follow an exception through review and reprocessing</summary>

The [queue builder](src/pipelines/review_queue.py) collects quarantined documents, exports blocked by the contract and certain failed extractions. A clean run can leave the queue empty. Use the checked-in examples to follow a case.

1. Inspect the reason and source identifiers in the [review queue](examples/expected_review_queue.json).
2. Compare the [review decision](examples/expected_review_decision.json) with the [reprocessing request](examples/expected_reprocessing_request.json).
3. Inspect the [decision builder and validators](src/schemas/review_decision.py) to see how those records stay linked.

</details>

## What ran in Databricks

In a personal development workspace, I ran the AI Functions pipeline on public samples and logged all four evaluation stages in [MLflow](docs/roadmap.md). A separate [producer-side validation](ROADMAP.md) passed 21 of 21 checks, including share visibility and queries on the source table. The [runtime guide](docs/databricks-runtime-productionization.md) explains how that differs from the local demo.

**Where the handoff stops.** The companion [Bedrock review project](https://github.com/NavidBroumandfar/bedrock-caseops-control-tower) expects a [versioned batch](https://github.com/NavidBroumandfar/bedrock-caseops-control-tower/blob/main/tests/fixtures/databricks_gold/sample_gold_payload.json). Its local importer rejected the single incident export produced here. The next integration step is to map the fields and verify that the receiving system can trace a case back to its source.

[Architecture](ARCHITECTURE.md) · [Project specification](PROJECT_SPEC.md) · [Workspace setup](docs/databricks-bootstrap.md) · [Security](SECURITY.md) · [MIT licence](LICENSE) · [Portfolio](https://navidbr.me/work/databricks-caseops-lakehouse)

[Original technical reference](https://github.com/NavidBroumandfar/databricks-caseops-lakehouse/blob/a77098fdde2cdb571f9db69e2286e22113a46d23/README.md)
