
from pathlib import Path
import csv

DATA_DIR = Path("/app/data")


def inspect_csv(file_path):
    print(f"\nFile: {file_path.name}")

    with file_path.open("r", encoding="utf-8-sig", newline="") as file:
        reader = csv.DictReader(file)

        print("Columns:", reader.fieldnames)

        row_count = sum(1 for _ in reader)
        print("Number of rows:", row_count)


def main():
    csv_files = sorted(DATA_DIR.glob("*.csv"))

    if not csv_files:
        print("No CSV files found in /app/data")
        return

    for file_path in csv_files:
        inspect_csv(file_path)


if __name__ == "__main__":
    main()
