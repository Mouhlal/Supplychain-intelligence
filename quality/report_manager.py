import json

from pathlib import Path
from datetime import datetime, timezone


REPORTS_DIR = Path(__file__).resolve().parent / "reports"


def save_quality_report(result, table_name: str):

    now = datetime.now(timezone.utc)

    timestamp = now.strftime("%Y%m%d_%H%M%S_%f")

    table_dir = REPORTS_DIR / table_name

    table_dir.mkdir(
        parents=True,
        exist_ok=True
    )

    report_path = (
        table_dir / f"validation_{timestamp}.json"
    )

    failed_expectations = []

    for expectation in result.results:

        if not expectation.success:

            failed_expectations.append({
                "expectation_type": (
                    expectation.expectation_config.type
                ),
                "parameters": (
                    expectation.expectation_config.kwargs
                )
            })

    report = {
        "table_name": table_name,
        "validation_timestamp": now.isoformat(),
        "success": result.success,
        "statistics": result.statistics,
        "failed_expectations": failed_expectations
    }

    with open(
        report_path,
        "w",
        encoding="utf-8"
    ) as file:

        json.dump(
            report,
            file,
            indent=4,
            ensure_ascii=False,
            default=str
        )

    print(f"Quality report saved: {report_path}")

    return report_path