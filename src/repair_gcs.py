from src.config import load_settings
from src.storage import upload_to_gcs


def main():
    settings = load_settings()

    processed = settings.data_dir / "processed"

    for path in processed.rglob("*.parquet"):

        if path.parent.name != "dt=2026-12-16":
            continue

        obj = path.relative_to(
            settings.data_dir
        ).as_posix()

        upload_to_gcs(
            path,
            settings.gcs_bucket,
            obj,
            overwrite=True
        )

        print(f"Recovered: {obj}")


if __name__ == "__main__":
    main()