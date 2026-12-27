"""Kill a container while events are flowing, then prove that nothing was lost or duplicated.

    python tests/recovery/run_scenario.py streaming     # kill the Spark streaming app
    python tests/recovery/run_scenario.py kafka         # kill the Kafka broker
    python tests/recovery/run_scenario.py redpanda      # run on Redpanda instead of Kafka, and kill it

Needs Docker only. It uses its own Compose project and volumes, so your own tables are not touched, but the ports
are shared: run "docker compose stop" first. SIGKILL gives the process no chance to finish its work.

  1. start the broker and the bronze, silver and gold_minute streams, and send events
  2. a third of the way through, kill and remove the container, record the backlog, and create a new one
  3. wait until the streams have caught up, then run verify
  4. run the backfill, then verify again: the very late events must be back too
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DOWNTIME_SECONDS = 10
COMPOSE = ["docker", "compose", "-p", "recovery-test"]
REDPANDA_FILES = ["-f", "docker-compose.yml", "-f", "docker-compose.redpanda.yml"]


def compose(*args: str, check: bool = True, capture: bool = False) -> subprocess.CompletedProcess:
    print("$ docker compose", *args, flush=True)
    return subprocess.run([*COMPOSE, *args], cwd=ROOT, check=check,
                          stdout=subprocess.PIPE if capture else None, text=True)


def app(*args: str, **options) -> subprocess.CompletedProcess:
    return compose("run", "--rm", "-T", "app", "python", "-m", *args, **options)


def backlog() -> dict:
    return json.loads(app("commerce_streaming.drain", "--status", capture=True).stdout.strip().splitlines()[-1])


def run(scenario: str, events: int, rate: int, output: Path) -> dict:
    service = "streaming" if scenario == "streaming" else "kafka"      # Redpanda runs as the service "kafka"
    compose("up", "-d", "kafka", "streaming")
    producer = subprocess.Popen([*COMPOSE, "run", "--rm", "-T", "app", "python", "-m", "commerce_streaming.producer",
                                 "--events", str(events), "--rate", str(rate)], cwd=ROOT)
    while True:                                          # until a third is sent and Silver has started writing
        before = backlog()
        if before["messages_in_kafka"] >= events / 3 and before["silver_batches_finished"] >= 1:
            break
        if producer.poll() is not None:
            sys.exit("The producer finished before the crash: send more events or lower the rate")
        time.sleep(2)

    compose("kill", "-s", "SIGKILL", service)
    crashed = before if service == "kafka" else backlog()
    print("Backlog at the crash:", crashed, flush=True)
    still_sending = producer.poll() is None
    compose("rm", "-f", service)                         # a new container: only the volumes survive
    time.sleep(DOWNTIME_SECONDS)
    compose("up", "-d", "--no-deps", service)

    if producer.wait() != 0:
        sys.exit("The producer failed")
    app("commerce_streaming.drain")
    compose("stop", "streaming")
    results = {}
    for step in ("after_recovery", "after_backfill"):
        if step == "after_backfill":
            app("commerce_streaming.batch", "backfill")
        app("commerce_streaming.verify", check=False)
        results[step] = json.loads((output / "metrics" / "verify.json").read_text(encoding="utf-8"))
    sent = json.loads(next((output / "manifest").glob("*_summary.json")).read_text(encoding="utf-8"))
    return {
        "scenario": f"{scenario} container killed with SIGKILL and replaced while events were being sent",
        "events_sent": sent["messages"], "producer_delivery_failures": sent["delivery_failures"],
        "producer_still_sending_at_crash": still_sending, "backlog_at_crash": crashed, **results,
        "passed": (still_sending and sent["delivery_failures"] == 0
                   and all(r["all_passed"] for r in results.values())
                   and results["after_backfill"]["too_late_dropped"] == 0),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("scenario", choices=["streaming", "kafka", "redpanda"])
    parser.add_argument("--events", type=int, default=100_000)
    parser.add_argument("--rate", type=int, default=1000)
    args = parser.parse_args()

    if args.scenario == "redpanda":
        COMPOSE.extend(REDPANDA_FILES)
    name = f"{args.scenario}_crash"
    os.environ.update(PIPELINES="bronze,silver,gold_minute", OUTPUT_DIR=f"/app/output/recovery/{name}")
    output = ROOT / "output" / "recovery" / name
    output.mkdir(parents=True, exist_ok=True)
    compose("down", "-v", "--remove-orphans")            # only this test's own project
    try:
        compose("build", "streaming")
        app("commerce_streaming.reset")                                 # also clears this scenario's previous output
        result = run(args.scenario, args.events, args.rate, output)
    except BaseException:
        compose("logs", "--tail", "80", check=False)
        raise
    finally:
        compose("down", "-v", "--remove-orphans", check=False)
    (output.parent / f"{name}.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2))
    sys.exit(0 if result["passed"] else 1)


if __name__ == "__main__":
    main()
