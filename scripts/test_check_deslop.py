#!/usr/bin/env python3
"""Regression checks for the deslop-please CI gate."""

import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from subprocess import CompletedProcess
from unittest.mock import patch

from check_deslop import main


def finding(lint, **fields):
    return {
        "lint": lint,
        "key": "crate::module",
        "message": f"new {lint} finding",
        "notes": ["how to find it"],
        "file": "src/lib.rs",
        "line": 17,
        **fields,
    }


def report(*diagnostics, **fields):
    return {
        "ok": not diagnostics,
        "count": len(diagnostics),
        "fixed_allowed": 0,
        "diagnostics": list(diagnostics),
        "allow_path": "baseline.allow",
        **fields,
    }


class DeslopCheckTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.summary_path = Path(directory.name, "summary.md")

    def run_check(self, argv):
        output = io.StringIO()
        with redirect_stdout(output):
            status = main(argv)
        return status, output.getvalue()

    def run_report(self, payload, *, status=None, stdout=None, stderr=""):
        if self.summary_path.exists():
            self.summary_path.unlink()
        if stdout is None:
            stdout = json.dumps(payload)
        if status is None:
            status = int(bool(payload["diagnostics"]))
        with patch("check_deslop.subprocess.run", return_value=CompletedProcess(
            [], status, stdout, stderr,
        )):
            code, output = self.run_check([
                "--binary", "test-deslop", "--allow", "baseline.allow",
                "--summary", str(self.summary_path),
            ])
        summary = self.summary_path.read_text(encoding="utf-8") if self.summary_path.exists() else ""
        return code, output, summary

    def test_no_new_findings_with_stale_baseline_entries(self):
        code, output, summary = self.run_report(report(fixed_allowed=2))
        self.assertEqual((code, output), (0, ""))
        self.assertEqual(summary, "## deslop-please\n\nNo new findings.\n\n")

    def test_command_invocation(self):
        for binary, allow, options in (
            ("deslop-please", ".deslop-please.allow", []),
            ("test-deslop", "baseline.allow", ["--binary", "test-deslop", "--allow", "baseline.allow"]),
        ):
            with self.subTest(binary=binary):
                completed = CompletedProcess([], 0, json.dumps(report(allow_path=allow)), "")
                with patch("check_deslop.subprocess.run", return_value=completed) as run:
                    self.run_check(["--summary", "", *options])
                run.assert_called_once_with(
                    [binary, "--lang", "rust", "--all-features", "--allow", allow, "--json"],
                    capture_output=True, encoding="utf-8", check=False,
                )

    def test_environment_summary(self):
        completed = CompletedProcess([], 0, json.dumps(report(allow_path=".deslop-please.allow")), "")
        self.summary_path.write_text("Previous output\n\n", encoding="utf-8")
        with patch.dict("os.environ", {"GITHUB_STEP_SUMMARY": str(self.summary_path)}):
            with patch("check_deslop.subprocess.run", return_value=completed):
                self.assertEqual(self.run_check([]), (0, ""))
        self.assertEqual(
            self.summary_path.read_text(encoding="utf-8"),
            "Previous output\n\n## deslop-please\n\nNo new findings.\n\n",
        )

    def test_blocking_rules_fail(self):
        for rule in ("module-cycle", "wide-directory", "shallow-module"):
            with self.subTest(rule=rule):
                code, output, summary = self.run_report(report(finding(rule)))
                self.assertEqual(code, 1)
                self.assertEqual(output, f"::error file=src/lib.rs,line=17::{rule}: new {rule} finding\n")
                self.assertIn("Blocking findings: 1. Warnings: 0.", summary)
                self.assertIn(f"<strong>Error</strong> {rule}: new {rule} finding", summary)
                self.assertIn("<code>src/lib.rs:17</code>", summary)
                self.assertIn("<li>how to find it</li>", summary)

    def test_other_rules_and_unknown_rule_warn(self):
        rules = ("field-leak", "long-file", "tangle", "time-in-test", "new-rule")
        code, output, summary = self.run_report(report(*(finding(rule) for rule in rules)))
        self.assertEqual(code, 0)
        self.assertEqual(output.splitlines(), [
            f"::warning file=src/lib.rs,line=17::{rule}: new {rule} finding" for rule in rules
        ])
        self.assertIn(f"Blocking findings: 0. Warnings: {len(rules)}.", summary)
        for rule in rules:
            self.assertIn(f"<strong>Warning</strong> {rule}: new {rule} finding", summary)

    def test_mixed_findings_report_both_severities(self):
        code, output, summary = self.run_report(
            report(
                finding("field-leak"),
                finding("module-cycle"),
                finding("wide-directory"),
                finding("shallow-module"),
            )
        )
        self.assertEqual(code, 1)
        self.assertIn("::warning file=src/lib.rs,line=17::field-leak:", output)
        for rule in ("module-cycle", "wide-directory", "shallow-module"):
            self.assertIn(f"::error file=src/lib.rs,line=17::{rule}:", output)
            self.assertIn(f"<strong>Error</strong> {rule}:", summary)
        self.assertIn("Blocking findings: 3. Warnings: 1.", summary)
        self.assertIn("<strong>Warning</strong> field-leak:", summary)

    def test_missing_executable_fails_closed(self):
        missing = self.summary_path.with_name("missing-deslop")
        code, output = self.run_check(["--binary", str(missing), "--summary", str(self.summary_path)])
        self.assertEqual(code, 2)
        self.assertIn("::error::deslop-please check failed:", output)
        self.assertFalse(self.summary_path.exists())

    def test_unexpected_exits_fail_even_with_valid_output(self):
        for status, stdout, stderr in (
            (-11, "", ""),
            (2, "", "invalid flag\n"),
            (101, json.dumps(report()), "panic\n::warning::unsafe"),
        ):
            with self.subTest(status=status):
                code, output, summary = self.run_report(None, status=status, stdout=stdout, stderr=stderr)
                self.assertEqual((code, summary), (2, ""))
                self.assertIn(f"::error::deslop-please check failed: deslop-please exited with status {status}", output)
                self.assertEqual(len(output.splitlines()), 1)
                self.assertIn(stderr.strip().replace("\n", "%0A"), output)

    def test_bad_json_fails_closed_for_either_expected_exit(self):
        for status in (0, 1):
            for stdout in ("", "{", "{} trailing output"):
                with self.subTest(status=status, stdout=stdout):
                    code, output, summary = self.run_report(None, status=status, stdout=stdout)
                    self.assertEqual((code, summary), (2, ""))
                    self.assertIn("::error::deslop-please check failed:", output)

    def test_inconsistent_or_incomplete_reports_fail_closed(self):
        for payload, status in (
            ([], 0), ({}, 0), (report(allow_path="another.allow"), 0),
            (report(fixed_allowed=-1), 0), (report(count=False), 0),
            (report(ok=1), 0), (report(diagnostics={}), 0), (report(), 1),
            (report(finding("field-leak")), 0),
            (report(finding("field-leak"), count=2), 1),
            (report(finding("field-leak"), ok=True), 1),
        ):
            with self.subTest(payload=payload, status=status):
                code, output, summary = self.run_report(payload, status=status)
                self.assertEqual((code, summary), (2, ""))
                self.assertIn("::error::deslop-please check failed:", output)

    def test_nonstandard_json_numbers_fail_closed(self):
        for constant in ("NaN", "Infinity", "-Infinity"):
            with self.subTest(constant=constant):
                # Use an extra field so report validation cannot mask a permissive parser.
                code, output, summary = self.run_report(report(extra=float(constant)))
                self.assertEqual((code, summary), (2, ""))
                self.assertIn("::error::deslop-please check failed:", output)

    def test_invalid_diagnostic_fails_before_emitting_any_findings(self):
        for diagnostic in (
            None, {}, finding(" "), finding("module-cycle", message=None),
            finding("field-leak", notes=[1]), finding("field-leak", file=[]),
            finding("field-leak", line=True), finding("field-leak", line=0),
        ):
            with self.subTest(diagnostic=diagnostic):
                code, output, summary = self.run_report(report(finding("field-leak"), diagnostic))
                self.assertEqual((code, summary), (2, ""))
                self.assertIn("::error::deslop-please check failed: invalid deslop-please diagnostic", output)
                self.assertNotIn("::warning", output)

    def test_annotation_escaping_and_summary_markup(self):
        code, output, summary = self.run_report(report(finding(
            "field-leak", file="src/%,:\r\n.rs", message="10%: leaking,\r\n<field>&",
            notes=["note <tag> & text"],
        )))
        self.assertEqual(code, 0)
        self.assertEqual(
            output,
            "::warning file=src/%25%2C%3A%0D%0A.rs,line=17::field-leak: 10%25: leaking,%0D%0A<field>&\n",
        )
        self.assertIn("&lt;field&gt;&amp;", summary)
        self.assertIn("note &lt;tag&gt; &amp; text", summary)

    def test_annotation_without_location(self):
        located = finding("field-leak", line=None)
        unlocated = finding("field-leak", file=None, line=None, notes=[])
        missing = {key: value for key, value in unlocated.items() if key not in {"file", "line"}}
        code, output, summary = self.run_report(report(located, unlocated, missing))
        self.assertEqual(code, 0)
        self.assertEqual(output.splitlines(), [
            "::warning file=src/lib.rs::field-leak: new field-leak finding",
            "::warning::field-leak: new field-leak finding",
            "::warning::field-leak: new field-leak finding",
        ])
        self.assertIn("<code>src/lib.rs</code>", summary)
        self.assertEqual(summary.count("<code>"), 1)


if __name__ == "__main__":
    unittest.main()
