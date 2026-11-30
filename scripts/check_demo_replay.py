"""Prove demo import replay is a no-op; store only counts and row fingerprints.

Run with the dedicated Windows booktrade Python after `scripts/demo.sh seed`.
Checks the existing seed, replays it once, and compares every seeded SQL column
and ranking expiry. No account credentials or row contents enter the report.
"""
import argparse
from datetime import UTC, datetime
import json
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.output.exists():
        raise SystemExit("Evidence file already exists; choose a new path to preserve the prior result.")
    prefix = ["wsl.exe", "-d", "Ubuntu-24.04", "-u", "root", "--exec"]
    repo = subprocess.check_output([*prefix, "wslpath", "-a", ROOT.as_posix()], text=True).strip()

    def invoke(operation):
        result = subprocess.run([*prefix, "bash", f"{repo}/scripts/demo.sh", operation],
                                check=True, capture_output=True)
        lines = [line for line in result.stdout.decode("utf-8").splitlines() if line.startswith('{"consistency"')]
        if len(lines) != 1:
            raise RuntimeError("Expected one seed JSON report; inspect the Compose logs.")
        return json.loads(lines[0])

    before = invoke("check")
    replay = invoke("seed")
    after = invoke("check")
    assert all(count == 0 for count in replay["inserted"].values()), "Replay inserted SQL rows"
    assert before["counts"] == replay["counts"] == after["counts"], "Counts changed"
    assert before["fingerprints"] == replay["fingerprints"] == after["fingerprints"], "Seeded SQL columns changed"
    assert not any(after["consistency"]["violations"].values()), "Relational/inventory violations"
    for window in ("day", "week"):
        assert replay["rankings"][window]["inserted"] == 0, "Replay overwrote/reinserted heat"
        assert before["rankings"][window]["expires_at"] == after["rankings"][window]["expires_at"], "Ranking expiry extended"
        assert before["rankings"][window]["scores_sha256"] == after["rankings"][window]["scores_sha256"], "Ranking scores changed"
        assert after["rankings"][window]["members"] >= 40
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps({"recorded_at": datetime.now(UTC).isoformat(),
        "passed": True, "before": before, "replay": replay, "after": after},
        ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print("PASS: all SQL inserts=0; all seeded columns unchanged; ranking insertions=0 and expiries unchanged.")
    print(f"Evidence: {args.output}")


if __name__ == "__main__":
    main()
