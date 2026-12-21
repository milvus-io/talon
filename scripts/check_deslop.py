#!/usr/bin/env python3
"""Report new deslop-please findings.

Fail CI on module-cycle, wide-directory, and shallow-module; warn on other
rules, including unfamiliar ones.
"""

import argparse
import html
import json
import os
import subprocess
from pathlib import Path

BLOCKING_LINTS = frozenset({"module-cycle", "wide-directory", "shallow-module"})


def escape_command(value, *, property_value=False):
    value = value.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")
    if property_value:
        value = value.replace(":", "%3A").replace(",", "%2C")
    return value


def annotate(level, message, file=None, line=None):
    properties = ""
    if file:
        properties = f" file={escape_command(file, property_value=True)}"
        if line is not None:
            properties += f",line={line}"
    print(f"::{level}{properties}::{escape_command(message)}")


def reject_json_constant(constant):
    raise ValueError(f"invalid JSON constant: {constant}")


def read_diagnostics(binary, allow):
    result = subprocess.run(
        [binary, "--lang", "rust", "--all-features", "--allow", allow, "--json"],
        capture_output=True, encoding="utf-8", check=False,
    )
    # deslop-please exits 1 for a valid report with findings and 2 for tool errors.
    if result.returncode not in (0, 1):
        message = f"deslop-please exited with status {result.returncode}"
        if result.stderr.strip():
            message += f": {result.stderr.strip()}"
        raise ValueError(message)

    report = json.loads(result.stdout, parse_constant=reject_json_constant)
    if not isinstance(report, dict):
        raise ValueError("expected a deslop-please JSON report object")

    diagnostics = report.get("diagnostics")
    count = report.get("count")
    fixed = report.get("fixed_allowed")
    if (
        not isinstance(diagnostics, list)
        or type(count) is not int
        or count != len(diagnostics)
        or type(fixed) is not int
        or fixed < 0
        or report.get("ok") is not (count == 0)
        or report.get("allow_path") != allow
        or result.returncode != int(count > 0)
    ):
        raise ValueError("inconsistent deslop-please JSON report")

    for diagnostic in diagnostics:
        if (
            not isinstance(diagnostic, dict)
            or not isinstance(diagnostic.get("lint"), str)
            or not diagnostic["lint"].strip()
            or not isinstance(diagnostic.get("key"), str)
            or not isinstance(diagnostic.get("message"), str)
            or not isinstance(diagnostic.get("notes"), list)
            or any(not isinstance(note, str) for note in diagnostic["notes"])
        ):
            raise ValueError("invalid deslop-please diagnostic")
        file, line = diagnostic.get("file"), diagnostic.get("line")
        if (file is not None and not isinstance(file, str)) or (
            line is not None and (type(line) is not int or line < 1)
        ):
            raise ValueError("invalid deslop-please diagnostic location")
    return diagnostics


def report_findings(diagnostics, summary_path):
    items = []
    errors = 0
    for diagnostic in diagnostics:
        # Block on module-cycle, wide-directory, and shallow-module; other rules, including unfamiliar ones, warn.
        blocking = diagnostic["lint"] in BLOCKING_LINTS
        level = "error" if blocking else "warning"
        errors += blocking
        file, line = diagnostic.get("file"), diagnostic.get("line")
        message = f"{diagnostic['lint']}: {diagnostic['message']}"
        annotate(level, message, file, line)

        detail = f"<li><strong>{level.capitalize()}</strong> {html.escape(message)}"
        if file:
            location = f"{file}:{line}" if line is not None else file
            detail += f" <code>{html.escape(location)}</code>"
        if diagnostic["notes"]:
            notes = "".join(f"<li>{html.escape(note)}</li>" for note in diagnostic["notes"])
            detail += f"<ul>{notes}</ul>"
        items.append(f"{detail}</li>\n")

    if summary_path:
        with Path(summary_path).open("a", encoding="utf-8") as summary:
            summary.write("## deslop-please\n\n")
            if diagnostics:
                warnings = len(diagnostics) - errors
                summary.write(f"Blocking findings: {errors}. Warnings: {warnings}.\n\n")
                summary.write("<ul>\n" + "".join(items) + "</ul>\n\n")
            else:
                summary.write("No new findings.\n\n")
    return int(errors > 0)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", default="deslop-please")
    parser.add_argument("--allow", default=".deslop-please.allow")
    parser.add_argument("--summary", default=os.environ.get("GITHUB_STEP_SUMMARY"))
    args = parser.parse_args(argv)

    try:
        diagnostics = read_diagnostics(args.binary, args.allow)
        return report_findings(diagnostics, args.summary)
    except (OSError, ValueError) as error:
        annotate("error", f"deslop-please check failed: {error}")
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
