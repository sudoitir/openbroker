#!/usr/bin/env python3
"""Lists the integration tests that passed only when Failsafe ran them again, so a flake stays visible.

    scripts/ci/flaky-tests.py [title]

Reads every module's target/failsafe-reports and target/surefire-reports, prints one warning a test, and adds a table
to the job summary when GITHUB_STEP_SUMMARY names one. It never fails the job: the test did pass.
"""

import glob
import os
import sys
import xml.etree.ElementTree as ET

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def one_line(text, limit=200):
    line = " ".join((text or "").split())
    return line if len(line) <= limit else line[: limit - 3] + "..."


def flakes():
    for kind in ("failsafe", "surefire"):
        for path in sorted(glob.glob(os.path.join(ROOT, "*", "target", kind + "-reports", "TEST-*.xml"))):
            try:
                suite = ET.parse(path).getroot()
            except ET.ParseError as error:
                print(f"{path} is not readable: {error}", file=sys.stderr)
                continue
            for case in suite.iter("testcase"):
                failed = [e for e in case if e.tag in ("flakyFailure", "flakyError")]
                if failed:
                    name = case.get("classname", "").rsplit(".", 1)[-1] + "." + case.get("name", "")
                    first = failed[0]
                    yield name, len(failed), one_line(first.get("message") or first.get("type"))


def main():
    title = sys.argv[1] if len(sys.argv) > 1 else "this job"
    found = list(flakes())
    if not found:
        print("No test needed a rerun.")
        return
    lines = [f"### Tests that needed a rerun in {title}", "", "| Test | Failed runs | First failure |", "| --- | --- | --- |"]
    for name, runs, message in found:
        escaped = message.replace("%", "%25")
        print(f"::warning title=Flaky test::{name} failed {runs} time(s) before it passed: {escaped}")
        cell = message.replace("|", "\\|").replace("<", "&lt;").replace("`", "'")
        lines.append(f"| `{name}` | {runs} | {cell} |")
    text = "\n".join(lines) + "\n"
    print(text)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as out:
            out.write(text)


if __name__ == "__main__":
    main()
