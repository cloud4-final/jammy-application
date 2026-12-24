"""Record a sample flex report in Iceberg, MLflow and OpenLineage."""

import argparse
from collections import Counter
from datetime import datetime, timezone
from fcntl import LOCK_EX, flock
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.expressions import EqualTo


PRODUCER = "https://github.com/cloud4-final/jammy-application"
TABLE = "rehearsal.flex_evidence"
COLUMNS = pa.schema([
    ("report_sha256", pa.string()), ("instruction_id", pa.string()), ("kind", pa.string()),
    ("decision", pa.string()), ("energy_kwh", pa.float64()), ("deadline_met", pa.bool_()),
])


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def capture_snapshot(store, digest, records):
    arrow = pa.Table.from_pylist(records, schema=COLUMNS)
    catalog = SqlCatalog("flexsim", uri=f"sqlite:///{store / 'iceberg.db'}",
                         warehouse=(store / "warehouse").as_uri())
    catalog.create_namespace_if_not_exists("rehearsal")
    table = catalog.create_table_if_not_exists(TABLE, arrow.schema)
    scope = EqualTo("report_sha256", digest)
    saved = table.scan(row_filter=scope).to_arrow()
    if not saved.num_rows:
        table.append(arrow, snapshot_properties={"jammy.report.sha256": digest})
        saved = table.scan(row_filter=scope).to_arrow()
    if sorted(saved.to_pylist(), key=order) != sorted(records, key=order):
        raise ValueError("Iceberg read-back differs from the source evidence")
    snapshots = [ref for ref in table.snapshots() if ref.summary and
                 ref.summary.additional_properties.get("jammy.report.sha256") == digest]
    if len(snapshots) != 1:
        raise ValueError("expected one Iceberg snapshot for this report")
    snapshot_id = snapshots[0].snapshot_id
    return snapshot_id, table.scan(snapshot_id=snapshot_id, row_filter=scope).to_arrow()


def order(row):
    return row["instruction_id"]


def verify_spark(path, expected):
    from pyspark.sql import SparkSession, functions as F

    spark = SparkSession.builder.appName("jammy-flex-evidence").master("local[2]").getOrCreate()
    try:
        count_by_kind = spark.read.parquet(str(path)).groupBy("kind").agg(F.count("*").alias("rows")).collect()
        if {row.kind: row.rows for row in count_by_kind} != expected:
            raise ValueError("Spark and the Iceberg snapshot give different counts")
    finally:
        spark.stop()


def register_mlflow(store, digest, snapshot, raw, metrics, forecast_versions):
    import mlflow
    from mlflow.tracking import MlflowClient

    mlflow.set_tracking_uri(f"sqlite:///{store / 'mlflow.db'}")
    client = MlflowClient()
    name = "jammy-flex-rehearsal"
    experiment = client.get_experiment_by_name(name)
    experiment_id = experiment.experiment_id if experiment else client.create_experiment(
        name, artifact_location=(store / "mlflow-artifacts").as_uri()
    )
    key = f"{digest}:{snapshot}"
    existing = client.search_runs([experiment_id], f"tags.evidence_version = '{key}' and attributes.status = 'FINISHED'")
    if len(existing) > 1:
        raise ValueError("more than one finished MLflow run for this snapshot")
    if existing:
        run_id = existing[0].info.run_id
    else:
        with mlflow.start_run(experiment_id=experiment_id, run_name="flex-rehearsal") as run:
            run_id = run.info.run_id
            mlflow.set_tag("evidence_version", key)
            mlflow.log_params({"forecast_versions": ",".join(forecast_versions),
                               "report_sha256": digest, "iceberg_snapshot_id": str(snapshot),
                               "sample_only": "true"})
            mlflow.log_metrics(metrics)
            with TemporaryDirectory() as staging:
                artifact = Path(staging) / "rehearsal.json"
                artifact.write_bytes(raw)
                mlflow.log_artifact(str(artifact), artifact_path="sample")
    saved = client.get_run(run_id)
    if saved.data.metrics != metrics or saved.data.params.get("report_sha256") != digest:
        raise ValueError("registered tracking metrics differ from the evidence")
    with TemporaryDirectory() as download:
        artifact = Path(client.download_artifacts(run_id, "sample/rehearsal.json", download))
        if sha256(artifact.read_bytes()).hexdigest() != digest:
            raise ValueError("registered tracking artifact differs from the evidence")
    return run_id


def write_lineage(destination, run_id, started, digest, snapshot, tracker):
    def dataset(name, version):
        return {"namespace": "jammy-flex-rehearsal", "name": name,
                "facets": {"version": {"_producer": PRODUCER, "datasetVersion": str(version),
                                       "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/DatasetVersionDatasetFacet.json"}}}

    common = {
        "run": {"runId": str(run_id)}, "job": {"namespace": "jammy-flex-rehearsal", "name": "record_flex_evidence"},
        "producer": PRODUCER, "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent",
        "inputs": [dataset("flexsim.report", digest)],
    }
    outputs = [dataset(TABLE, snapshot)]
    if tracker:
        outputs.append(dataset("mlflow.jammy-flex-rehearsal", tracker))
    events = [{**common, "eventType": "START", "eventTime": started, "outputs": []},
              {**common, "eventType": "COMPLETE", "eventTime": utc_now(), "outputs": outputs}]
    with destination.open("w", encoding="utf-8") as out:
        for event in events:
            out.write(json.dumps(event, ensure_ascii=False) + "\n")


def analyze(input_file, store, use_spark, use_mlflow):
    raw = input_file.read_bytes()
    digest = sha256(raw).hexdigest()
    report = json.loads(raw)["report"]
    if report.get("schema_version") != 1 or report.get("sample_only") is not True or not report.get("operating_results"):
        raise ValueError("only a labelled non-empty rehearsal report can be imported")
    records = [{"report_sha256": digest, **{key: row.get(key) for key in COLUMNS.names[1:]}}
               for row in report["operating_results"]]
    if len({row["instruction_id"] for row in records}) != len(records):
        raise ValueError("duplicate execution evidence")
    started, run_id = utc_now(), uuid4()
    snapshot, rows = capture_snapshot(store, digest, records)
    result_dir = store / digest
    result_dir.mkdir(exist_ok=True)
    parquet = result_dir / "evidence.parquet"
    pq.write_table(rows, parquet)
    counts = dict(Counter(row["kind"] for row in rows.to_pylist()))
    if use_spark:
        verify_spark(parquet, counts)
    tracker = None
    if use_mlflow:
        metrics = {f"{kind}.executed": float(count) for kind, count in counts.items()}
        metrics.update({"ess_energy_kwh": sum(abs(row["energy_kwh"] or 0) for row in records),
                        "deadline_misses": float(sum(row["deadline_met"] is False for row in records)),
                        "duplicate_deliveries": float(sum(row["ack"] == "duplicate" for row in report["delivery_evidence"]))})
        versions = set()
        for rec in report["recommendations"]:
            for key in ("baseline_peak_kw", "recommended_peak_kw",
                        "simulated_baseline_peak_kw", "simulated_recommended_peak_kw"):
                metrics[f'{rec["job_id"]}.{key}'] = rec[key]
            versions.add(rec["forecast_version"])
        tracker = register_mlflow(store, digest, snapshot, raw, metrics, sorted(versions))
    lineage = result_dir / f"lineage-{run_id}.ndjson"
    write_lineage(lineage, run_id, started, digest, snapshot, tracker)
    return {"sample_only": True, "report_sha256": digest, "counts": counts,
            "iceberg_snapshot_id": snapshot, "spark_verified": use_spark,
            "mlflow_run_id": tracker, "openlineage": lineage.name}


def write_explanation_request(path, model_id, receipt):
    request = {
        "modelId": model_id,
        "system": [{"text": (
            "한국어로 운영자에게 시험 결과를 설명하세요. 제공된 근거만 인용하세요. "
            "이 값은 모의 계량에 기반합니다. 승인 여부나 실제 설비 상태는 추정하지 마세요. "
            "장비 제어, 승인, 복구 실행을 요청하거나 수행하지 마세요."
        )}],
        "messages": [{"role": "user", "content": [{"text": json.dumps(receipt, ensure_ascii=False)}]}],
        "inferenceConfig": {"maxTokens": 400, "temperature": 0.0},
    }
    path.write_text(json.dumps(request, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    parser.add_argument("store", type=Path)
    parser.add_argument("--spark", action="store_true")
    parser.add_argument("--mlflow", action="store_true")
    parser.add_argument("--bedrock-model-id", help="Prepare a Converse request file without a model call")
    args = parser.parse_args()
    store = args.store.resolve()
    store.mkdir(parents=True, exist_ok=True)
    with (store / ".record.lock").open("a", encoding="utf-8") as lock:
        flock(lock, LOCK_EX)
        receipt = analyze(args.report, store, args.spark, args.mlflow)
        if args.bedrock_model_id:
            request_path = store / receipt["report_sha256"] / "bedrock-converse-request.json"
            raw = args.report.read_bytes()
            if sha256(raw).hexdigest() != receipt["report_sha256"]:
                raise ValueError("report changed while analyzing")
            evidence = {"analysis": receipt, "report": json.loads(raw)["report"]}
            write_explanation_request(request_path, args.bedrock_model_id, evidence)
            receipt["bedrock_request"] = request_path.name
    print(json.dumps(receipt, indent=2))


if __name__ == "__main__":
    main()
