
from dataclasses import dataclass
from datetime import datetime, timezone
from uuid import uuid4

@dataclass
class Rule:
    rule_id: str
    name: str
    checked_sql: str
    failed_sql: str
    severity: str = "ERROR"
    max_failure_rate: float = 0.0

RESULT_SCHEMA = """
    run_id STRING,
    batch_id STRING,
    layer STRING,
    rule_id STRING,
    rule_name STRING,
    severity STRING,
    checked_records BIGINT,
    failed_records BIGINT,
    status STRING,
    checked_at TIMESTAMP
"""

def scalar(spark, query):
    return int(spark.sql(query).first()[0])

def run_rules(spark, batch_id, layer, rules):

    run_id = str(uuid4())

    results = []
    blocking_errors = []

    for rule in rules:

        checked = scalar(
            spark, rule.checked_sql
        )

        failed = scalar(
            spark, rule.failed_sql
        )

        failure_rate = (
            failed / checked
            if checked > 0
            else float(failed)
        )

        if failure_rate <= rule.max_failure_rate:
            status = "PASS"

        elif rule.severity == "WARN":
            status = "WARN"

        else:
            status = "FAIL"
            blocking_errors.append(rule.rule_id)

        results.append((
            run_id,
            batch_id,
            layer,
            rule.rule_id,
            rule.name,
            rule.severity,
            checked,
            failed,
            status,
            datetime.now(timezone.utc)
        ))

        print(
            f"{rule.rule_id} | {status} | "
            f"checked={checked} | failed={failed}"
        )

    # Persist results before raising an error.
    report = spark.createDataFrame(
        results,
        schema=RESULT_SCHEMA
    )

    report.writeTo(
        "lakehouse.audit.quality_results"
    ).append()

    if blocking_errors:
        raise RuntimeError(
            f"Quality gate failed: {blocking_errors}"
        )

    print(f"{layer} quality checks completed.")