"""Schema evolution check, run in CI:

    python -m commerce_streaming.check_schema contracts/events_v1.json contracts/events_v2.json

Fails (exit code 1) if the new contract would break existing consumers.
"""
import sys

from commerce_streaming.contracts import is_backward_compatible, load_contract


def main() -> None:
    old, new = load_contract(sys.argv[1]), load_contract(sys.argv[2])
    ok, problems = is_backward_compatible(old, new)
    print(f"v{old['version']} -> v{new['version']}: {'compatible' if ok else 'NOT compatible'}")
    for p in problems:
        print("  -", p)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
