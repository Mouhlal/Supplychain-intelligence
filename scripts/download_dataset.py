from pathlib import Path
import shutil
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = ROOT / "data" / "raw"

DATASET = "olistbr/brazilian-ecommerce"


def main():
    RAW_DIR.mkdir(parents=True, exist_ok=True)

    if shutil.which("kaggle") is None:
        print("ERROR: Kaggle CLI is not installed.")
        print("Install with: pip install kaggle")
        sys.exit(1)

    existing = list(RAW_DIR.glob("*.csv"))

    if existing:
        print(f"{len(existing)} CSV files already exist.")
        print("Skipping download to avoid overwriting.")
        return

    subprocess.run(
        [
            "kaggle",
            "datasets",
            "download",
            "-d", DATASET,
            "-p", str(RAW_DIR),
            "--unzip"
        ],
        check=True
    )

    csv_files = list(RAW_DIR.glob("*.csv"))

    print(f"Download completed: {len(csv_files)} CSV files.")

    if len(csv_files) != 9:
        raise RuntimeError(
            f"Expected 9 CSV files, found {len(csv_files)}"
        )


if __name__ == "__main__":
    main()