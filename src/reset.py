"""Start from a clean slate: delete all Delta tables, checkpoints, manifests and metrics,
and recreate the Kafka topic.  Stop the streaming pipelines first.

    python -m src.reset
"""
import shutil

from src import config
from src.admin import delete_topic, ensure_topic


def main() -> None:
    for path in (config.LAKEHOUSE, config.MANIFEST_DIR, config.METRICS_DIR):
        if path.exists():
            for child in path.iterdir():        # keep the folder itself (it may be a Docker volume)
                shutil.rmtree(child) if child.is_dir() else child.unlink()
    delete_topic()
    ensure_topic()
    print("Reset complete.")


if __name__ == "__main__":
    main()
