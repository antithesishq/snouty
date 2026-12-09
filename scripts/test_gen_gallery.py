import copy
import importlib
import json
import os
import sys
import tempfile
import textwrap
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

gallery = importlib.import_module("gen-gallery")


class TerminalCapture(unittest.TestCase):
    def setUp(self):
        self.snouty = gallery.Snouty(Path(sys.executable))
        self.addCleanup(self.snouty.cleanup)

    def test_text_capture_uses_terminal_dimensions_and_preserves_wrapping(self):
        result = self.snouty.run(
            [
                "-c",
                textwrap.dedent("""
            import os
            import textwrap
            print('tty:', *(os.isatty(fd) for fd in (0, 1, 2)))
            columns, rows = os.get_terminal_size()
            print(f'size: {columns} {rows}')
            print(textwrap.fill('A long description with many words. ' * 12,
                  width=columns, initial_indent='Details   ', subsequent_indent=' ' * 10))
        """),
            ]
        )
        lines = result.combined.splitlines()
        self.assertEqual(lines[0], "tty: True True True")
        self.assertEqual(lines[1], f"size: {gallery.TTY_COLS} {gallery.TTY_ROWS}")
        self.assertTrue(lines[2].startswith("Details   "))
        self.assertGreater(len(lines[3:]), 1)
        self.assertTrue(all(line.startswith(" " * 10) for line in lines[3:]))
        self.assertTrue(all(len(line) <= gallery.TTY_COLS for line in lines))

    def test_terminal_redraw_unicode_stream_order_and_scrollback(self):
        result = self.snouty.run(
            [
                "-c",
                textwrap.dedent("""
            import os
            import sys
            os.write(1, b'old progress\\r\\x1b[2K')
            os.write(2, '\\x1b[32m完成 e\\u0301\\x1b[0m\\n'.encode())
            arrow = '↑'.encode()
            os.write(1, arrow[:1])
            os.write(1, arrow[1:] + b'\\n')
            for i in range(1200):
                os.write(1 if i % 2 == 0 else 2, f'row {i:04}\\n'.encode())
            os.write(1, b'X' * (os.get_terminal_size().columns + 5) + b'\\n')
            sys.exit(7)
        """),
            ]
        )
        lines = result.combined.splitlines()
        self.assertEqual(lines[:2], ["完成 é", "↑"])
        self.assertEqual(lines[2:1202], [f"row {i:04}" for i in range(1200)])
        self.assertEqual(lines[1202:], ["X" * gallery.TTY_COLS, "X" * 5])
        self.assertEqual(result.returncode, 7)
        self.assertFalse(result.ok)
        self.assertNotIn("\x1b", result.combined)
        self.assertNotIn("old progress", result.combined)
        cast = [json.loads(line) for line in result.cast.splitlines()]
        self.assertEqual(
            (cast[0]["width"], cast[0]["height"]), (gallery.TTY_COLS, gallery.TTY_ROWS)
        )
        raw = "".join(event[2] for event in cast[1:])
        self.assertIn("\x1b[32m", raw)
        self.assertIn("old progress", raw)
        self.assertIn("↑", raw)
        self.assertNotIn("�", raw)

    def test_json_remains_exact_and_separate_from_stderr(self):
        result = self.snouty.run(
            [
                "-c",
                textwrap.dedent("""
            import json
            import os
            print(json.dumps({'tty': [os.isatty(1), os.isatty(2)], 'value': 'x' * 250}))
            os.write(2, b'diagnostic\\n')
        """),
                "--json",
            ]
        )
        self.assertTrue(result.ok)
        self.assertEqual(
            result.stdout,
            json.dumps({"tty": [False, False], "value": "x" * 250}) + "\n",
        )
        self.assertEqual(result.stderr, "diagnostic\n")
        self.assertIsNone(result.cast)

    def test_sample_note_is_checked_in_the_merged_terminal_output(self):
        result = self.snouty.run(
            [
                "-c",
                "import os; os.write(2, b'showing 2 randomly sampled events; raise the limit for more\\n')",
            ]
        )
        story = next(
            s
            for s in gallery.build_stories(gallery.Discovery())
            if s.slug == "runs-search-limit"
        )
        run = gallery.StoryRun(story, result, [{}, {}])
        self.assertTrue(
            gallery.rows_at_most_with_sample_note(2)(run, gallery.Registry())[0]
        )

    def test_stalled_dialogue_fails_and_closes_the_child(self):
        with tempfile.TemporaryDirectory() as directory:
            pidfile = Path(directory) / "child.pid"
            code = "import os, pathlib, sys, time; pathlib.Path(sys.argv[1]).write_text(str(os.getpid())); time.sleep(30)"
            session = gallery.TtySession(
                self.snouty.binary, ["-c", code, str(pidfile)], self.snouty.env_with({})
            )
            self.assertNotEqual(session.finish(timeout=0.5), 0)
            with self.assertRaises(ProcessLookupError):
                os.kill(int(pidfile.read_text()), 0)

    def test_pipe_timeout_kills_the_child_and_keeps_its_output(self):
        code = "import sys, time; print('before', flush=True); time.sleep(30)"
        result = self.snouty.run(["-c", code, "--json"], timeout=0.5)
        self.assertEqual(result.returncode, -9)
        self.assertEqual(result.stdout, "before\n")

    def test_kill_children_ends_running_commands_on_both_captures(self):
        code = "import sys, time; print('before', flush=True); time.sleep(30)"
        terminal = gallery.in_background(lambda: self.snouty.run(["-c", code]))
        pipe = gallery.in_background(lambda: self.snouty.run(["-c", code, "--json"]))
        deadline = time.monotonic() + 10
        while len(self.snouty._children) < 2 and time.monotonic() < deadline:
            time.sleep(0.05)
        time.sleep(0.5)
        self.snouty.kill_children()
        self.assertEqual(pipe.result(timeout=10).stdout, "before\n")
        self.assertIn("before", terminal.result(timeout=10).combined)
        self.assertFalse(terminal.result().ok)
        self.assertEqual(self.snouty._children, set())

    def test_signal_exit_keeps_the_output_and_failure_status(self):
        result = self.snouty.run(
            [
                "-c",
                "import os, signal; os.write(1, b'before signal\\n'); os.kill(os.getpid(), signal.SIGTERM)",
            ]
        )
        self.assertEqual(result.returncode, -15)
        self.assertEqual(result.combined, "before signal")
        self.assertFalse(result.ok)

    def test_story_writes_capture_mode_and_recordings_for_each_help_sample(self):
        result = self.snouty.run(["-c", "print('Usage: sample')"])
        story = gallery.Story(
            "sample",
            "Sample",
            "Read help",
            "Readable output",
            result.args,
            gallery.non_empty_table,
            help_cmd=["sample"],
        )
        run = gallery.StoryRun(story, result, None, result, [("variant", result)])
        with tempfile.TemporaryDirectory() as directory:
            out = Path(directory)
            gallery.write_story(out, story, run, True, "ok", "snouty 0.0.0")
            markdown = (out / "sample.md").read_text()
            self.assertEqual(markdown.count("Capture: terminal"), 3)
            for name in ("sample-help", "sample-default", "sample-variant-1"):
                self.assertIn(f"asciinema play {name}.cast", markdown)
                self.assertIn(f"[Download recording]({name}.cast)", markdown)
                self.assertEqual((out / f"{name}.cast").read_text(), result.cast)
            story.help_cmd = None
            gallery.write_story(out, story, run, True, "ok", "snouty 0.0.0")
            self.assertIn("asciinema play sample.cast", (out / "sample.md").read_text())
            self.assertEqual((out / "sample.cast").read_text(), result.cast)
            run.result = gallery.Result(["doctor", "--json"], "{}\n", "", 0)
            gallery.write_story(out, story, run, True, "ok", "snouty 0.0.0")
            self.assertIn("Capture: pipes (JSON)", (out / "sample.md").read_text())

    def test_wording_checks_accept_wrapping_but_require_the_text_and_exit(self):
        story = next(
            s
            for s in gallery.build_stories(gallery.Discovery(fail="run-1"))
            if s.slug == "runs-properties-incomplete"
        )
        output = "No properties\nfound."
        run = gallery.StoryRun(story, gallery.Result(story.args, output, "", 0), None)
        self.assertTrue(story.check(run, gallery.Registry())[0])
        run.result.returncode = 1
        self.assertFalse(story.check(run, gallery.Registry())[0])
        run.result.returncode = 0
        run.result.stdout = "No properties match (failing)."
        self.assertFalse(story.check(run, gallery.Registry())[0])


class DoctorGalleryChecks(unittest.TestCase):
    def setUp(self):
        self.stories = {
            story.slug: story for story in gallery.build_stories(gallery.Discovery())
        }
        self.ready = {
            "ok": True,
            "checks": [
                {"id": "tenant", "status": "ok", "message": "tenant is set"},
                {
                    "id": "credentials",
                    "status": "ok",
                    "kind": "api_key",
                    "message": "API key provided",
                },
            ],
        }
        self.missing = {
            "ok": False,
            "checks": [
                {"id": "tenant", "status": "error", "message": "tenant is not set"},
                {
                    "id": "credentials",
                    "status": "error",
                    "message": "No Antithesis credentials found",
                },
            ],
        }

    def check(self, slug, stdout, returncode):
        story = self.stories[slug]
        result = gallery.Result(story.args, stdout, "", returncode)
        return story.check(gallery.StoryRun(story, result, None), gallery.Registry())

    def test_json_accepts_both_configurations(self):
        for slug, report, returncode in (
            ("doctor-json", self.missing, 1),
            ("doctor-json", self.missing, 2),
            ("doctor-json-ready", self.ready, 0),
        ):
            with self.subTest(slug=slug, returncode=returncode):
                passed, detail = self.check(slug, json.dumps(report), returncode)
                self.assertTrue(passed, detail)

        self.ready["checks"].append(
            {
                "id": "registry",
                "status": "warn",
                "message": "container registry is not set",
            }
        )
        passed, detail = self.check("doctor-json-ready", json.dumps(self.ready), 0)
        self.assertTrue(passed, detail)

    def test_json_rejects_exit_and_outcome_mismatches(self):
        for slug, report, returncode in (
            ("doctor-json", self.missing, 1),
            ("doctor-json-ready", self.ready, 0),
        ):
            with self.subTest(slug=slug):
                passed, _ = self.check(slug, json.dumps(report), 1 - returncode)
                self.assertFalse(passed, "the exit status must agree with ok")

                changed = copy.deepcopy(report)
                changed["ok"] = not changed["ok"]
                passed, _ = self.check(slug, json.dumps(changed), returncode)
                self.assertFalse(passed, "ok must match the expected configuration")

        passed, _ = self.check("doctor-json", json.dumps(self.ready), 0)
        self.assertFalse(
            passed, "a healthy report does not exercise missing configuration"
        )
        passed, _ = self.check("doctor-json-ready", json.dumps(self.missing), 1)
        self.assertFalse(passed, "an error report does not exercise a ready setup")

    def test_json_requires_the_credential_kind(self):
        for kind in (None, "oauth"):
            with self.subTest(kind=kind):
                changed = copy.deepcopy(self.ready)
                changed["checks"][1].pop("kind")
                if kind:
                    changed["checks"][1]["kind"] = kind
                passed, _ = self.check("doctor-json-ready", json.dumps(changed), 0)
                self.assertFalse(passed, "the ready story sets an API key")

        changed = copy.deepcopy(self.missing)
        changed["checks"][1]["kind"] = "api_key"
        passed, _ = self.check("doctor-json", json.dumps(changed), 1)
        self.assertFalse(passed, "no credential means no kind")

    def test_json_requires_the_correct_checks_and_statuses(self):
        for slug, report, returncode in (
            ("doctor-json", self.missing, 1),
            ("doctor-json-ready", self.ready, 0),
        ):
            for index in range(len(report["checks"])):
                for mutation in ("remove", "rename", "status"):
                    with self.subTest(slug=slug, index=index, mutation=mutation):
                        changed = copy.deepcopy(report)
                        if mutation == "remove":
                            changed["checks"].pop(index)
                        elif mutation == "rename":
                            changed["checks"][index]["id"] = "unrelated"
                        else:
                            changed["checks"][index]["status"] = "warn"
                        passed, _ = self.check(slug, json.dumps(changed), returncode)
                        self.assertFalse(
                            passed, "an unrelated check must not satisfy this story"
                        )

        self.ready["checks"].append(
            {"id": "container_runtime", "status": "error", "message": "no runtime"}
        )
        passed, _ = self.check("doctor-json-ready", json.dumps(self.ready), 0)
        self.assertFalse(passed, "an error check must make the overall report fail")
        self.ready["ok"] = False
        passed, _ = self.check("doctor-json-ready", json.dumps(self.ready), 1)
        self.assertFalse(
            passed, "a failed runtime check must fail the ready-setup story"
        )

    def test_json_rejects_malformed_reports_without_raising(self):
        invalid = [
            "not JSON",
            "null",
            "[]",
            "true",
            "{}",
            '{"ok": 0, "checks": []}',
            '{"ok": false, "checks": []}',
            '{"ok": false, "checks": {}}',
            '{"ok": false, "checks": [null]}',
            '{"ok": false, "checks": [{}]}',
        ]
        for key, value in (("id", 1), ("status", "failed"), ("message", None)):
            changed = copy.deepcopy(self.missing)
            changed["checks"][0][key] = value
            invalid.append(json.dumps(changed))
        changed = copy.deepcopy(self.missing)
        changed["ok"] = 0
        invalid.append(json.dumps(changed))
        for stdout in invalid:
            with self.subTest(stdout=stdout):
                passed, _ = self.check("doctor-json", stdout, 1)
                self.assertFalse(passed)

    def test_no_auth_requires_setup_actions(self):
        output = """No Antithesis credentials found
run `snouty login` or set ANTITHESIS_API_KEY
"""
        passed, detail = self.check("doctor-no-auth", output, 1)
        self.assertTrue(passed, detail)
        for action in ("snouty login", "ANTITHESIS_API_KEY"):
            with self.subTest(action=action):
                passed, _ = self.check("doctor-no-auth", output.replace(action, ""), 1)
                self.assertFalse(passed)
        for variable in ("ANTITHESIS_USERNAME", "ANTITHESIS_PASSWORD"):
            with self.subTest(variable=variable):
                passed, _ = self.check("doctor-no-auth", output + variable, 1)
                self.assertFalse(
                    passed, "fresh setup must not recommend legacy credentials"
                )
        passed, _ = self.check("doctor-no-auth", output, 0)
        self.assertFalse(passed)

    def test_legacy_auth_requires_restrictions_and_migration_actions(self):
        output = """  ⚠ username/password for user [alice] only works for `snouty launch` and `snouty debug`
      WARNING: username/password is deprecated, and `snouty runs` and other API commands refuse it
      NOTE: read from the `ANTITHESIS_USERNAME` and `ANTITHESIS_PASSWORD` environment variables
      NOTE: run `snouty login` to store an API key, then `unset ANTITHESIS_USERNAME ANTITHESIS_PASSWORD`
"""
        passed, detail = self.check("doctor-legacy-auth", output, 0)
        self.assertTrue(passed, detail)
        for action in (
            "refuse it",
            "deprecated",
            "snouty launch",
            "snouty debug",
            "snouty login",
            "unset ANTITHESIS_USERNAME",
        ):
            with self.subTest(action=action):
                passed, _ = self.check(
                    "doctor-legacy-auth", output.replace(action, ""), 0
                )
                self.assertFalse(passed)


class ExecJsonCheck(unittest.TestCase):
    """The `--json runs exec` check tells the script's lines from the run's."""

    SCRIPT = {"command_id": "echidna-cmd-1", "name": "bash_command"}
    RESULT = {"status": "exited", "exit_code": 0, "end_moment": {"vtime": 23.2}}

    def line(self, text, **source):
        return {"moment": {"vtime": 13.2}, "source": source, "output_text": text}

    def check(self, rows, *, system_events):
        stdout = "".join(json.dumps(row) + "\n" for row in [*rows, self.RESULT])
        result = gallery.Result([], stdout, "", 0)
        story = gallery.Story("exec", "", "", "", [], None)
        chk = gallery.exec_json("hello from", system_events=system_events)
        return chk(gallery.StoryRun(story, result, None), gallery.Registry())

    def script_lines(self):
        return [
            self.line("hello from the run", **self.SCRIPT, stream="info"),
            self.line("a warning on stderr", **self.SCRIPT, stream="error"),
        ]

    def test_events_pass_with_a_text_bearing_container_event(self):
        # A quiet moment: no container changed state, so every event has text.
        workload = self.line(
            "workload: the bank is up", container="workload", name="workload"
        )
        passed, detail = self.check(
            [workload, *self.script_lines()], system_events=True
        )
        self.assertTrue(passed, detail)
        self.assertIn("1 from the run, not the script", detail)

    def test_events_count_another_commands_lines(self):
        setup = self.line("ContainerCreating", command_id="setup-1", name="setup")
        passed, detail = self.check([setup, *self.script_lines()], system_events=True)
        self.assertTrue(passed, detail)
        self.assertIn("1 from the run, not the script", detail)

    def test_events_fail_with_only_the_scripts_events(self):
        received = {"moment": {}, "source": {"meta_for": "echidna-cmd-1"}}
        rewarm = {"status": "rewarming", "percent_complete": 50}
        rows = [rewarm, received, *self.script_lines()]
        passed, detail = self.check(rows, system_events=True)
        self.assertFalse(passed, detail)

    def test_fails_without_the_scripts_command_id(self):
        line = self.line("hello from the run", name="bash_command", stream="info")
        passed, detail = self.check([line], system_events=False)
        self.assertFalse(passed, detail)

    def test_events_count_a_row_with_a_null_source(self):
        null_source = {"moment": {}, "source": None}
        passed, detail = self.check(
            [null_source, *self.script_lines()], system_events=True
        )
        self.assertTrue(passed, detail)

    def test_without_events_only_script_lines_pass(self):
        passed, detail = self.check(self.script_lines(), system_events=False)
        self.assertTrue(passed, detail)
        workload = self.line("workload: up", container="workload", name="workload")
        passed, _ = self.check([workload, *self.script_lines()], system_events=False)
        self.assertFalse(passed, "a run event must not appear without --events")


class GalleryRunHelpers(unittest.TestCase):
    RUN = "0123456789abcdef0123456789abcdef-66-0"
    BUG = gallery.EXAMPLE_BUG_PROPERTY

    def setUp(self):
        self.snouty = gallery.Snouty(Path(sys.executable))
        self.addCleanup(self.snouty.cleanup)

    def test_launched_run_id_reads_the_json_launch_output(self):
        self.assertEqual(gallery.launched_run_id('{\n  "runId": "run-1"\n}\n'), "run-1")
        for stdout in (
            "",
            "Test run started: run_id run-1",
            "{}",
            '{"runId": ""}',
            "[]",
        ):
            with self.subTest(stdout=stdout):
                self.assertIsNone(gallery.launched_run_id(stdout))

    def test_launch_args_mark_the_run_as_the_gallery_s(self):
        args = gallery.gallery_launch_args("snouty gen-gallery end-to-end run now")
        self.assertEqual(args[:2], ["--json", "launch"])
        self.assertIn("attrs.source=snouty-gallery", args)
        self.assertEqual(args[args.index("--max-compute-hours") + 1], "12")
        self.assertNotIn("--duration", args)
        self.assertTrue(
            args[args.index("--description") + 1].startswith(
                gallery.GALLERY_RUN_DESCRIPTION
            )
        )

    def test_earliest_moments_sorts_by_vtime_and_drops_duplicates(self):
        rows = [
            {"moment": {"input_hash": "3", "vtime": 30.5}},
            {"moment": {"input_hash": "1", "vtime": 9.25}},
            {"moment": {"input_hash": "2", "vtime": 12.0}},
            {"moment": {"input_hash": "1", "vtime": 9.25}},
        ]
        picked = gallery.earliest_moments(rows, 2)
        self.assertEqual([m["input_hash"] for m in picked], ["1", "2"])
        self.assertEqual(gallery.earliest_moments([], 2), [])

    def test_property_id_named_matches_a_grouped_name(self):
        rows = [
            {"id": "a", "name": "bank: Total money in the bank is conserved"},
            {"id": "b", "name": f"bank: {self.BUG}"},
        ]
        self.assertEqual(gallery.property_id_named(rows, self.BUG), "b")
        self.assertEqual(gallery.property_id_named(rows[:1], self.BUG), "")

    def test_live_story_needs_a_pending_row_and_the_note(self):
        story = self.ready_story("runs-properties-live")
        self.assertFalse(story.json_capable)
        header = "STATUS   ✓    ✗  ID  NAME\n"
        pending = f"pending  106  0  p1  {self.BUG}\n"
        failing = "fail     3    1  p2  Total money in the bank is conserved\n"
        note = f"\n{gallery.PENDING_NOTE}\n"
        for table, stderr, rc, passed in (
            (pending, note, 0, True),
            (pending + failing, note, 0, True),
            ("", note, 0, False),
            (failing, note, 0, False),
            (pending, "", 0, False),
            (pending, note, 1, False),
        ):
            with self.subTest(table=table, stderr=stderr, rc=rc):
                result = gallery.Result(story.args, header + table, stderr, rc)
                run = gallery.StoryRun(story, result, None)
                self.assertEqual(story.check(run, gallery.Registry())[0], passed)

    def test_live_story_counts_the_captured_table(self):
        story = self.ready_story("runs-properties-live")
        header = "STATUS   ✓    ✗  ID  NAME\n"
        for table, counts, mixed in (
            (
                "bank\n"
                f"fail     3  1  p1  {self.BUG}\n"
                "pending  9  0  p2  Total money in the bank is conserved,\n"
                "                   fail or not\n"
                "pending  2  0  p3  Transfers complete\n",
                "{'fail': 1, 'pending': 2}",
                True,
            ),
            ("pending  9  0  p2  Transfers complete\n", "{'pending': 1}", False),
        ):
            with self.subTest(table=table):
                result = gallery.Result(
                    story.args, header + table, gallery.PENDING_NOTE, 0
                )
                # Rows from a later fetch must not change what the check reports.
                later = [{"status": "Passing"}] * 5
                ok, detail = story.check(
                    gallery.StoryRun(story, result, later), gallery.Registry()
                )
                self.assertTrue(ok)
                self.assertIn(counts, detail)
                self.assertEqual("no pass or fail row" not in detail, mixed)

    class Polls:
        def __init__(self, answers):
            self.answers = list(answers)
            self.calls = 0

        def json_lines(self, args):
            self.calls += 1
            answer = self.answers.pop(0) if self.answers else []
            if isinstance(answer, Exception):
                raise answer
            return answer

    def test_pending_wait_retries_until_the_statuses_mix(self):
        pending, passing, failing = (
            {"status": s} for s in ("Pending", "Passing", "Failing")
        )
        with (
            mock.patch.object(gallery, "MOMENT_SEARCH_POLL", 0),
            mock.patch.object(gallery, "MOMENT_SEARCH_DEADLINE", 5),
        ):
            for final in (passing, failing):
                with self.subTest(final=final):
                    polls = self.Polls(
                        [
                            gallery.GalleryError("exit 1"),
                            json.JSONDecodeError("bad", "", 0),
                            [],
                            [pending, pending],
                            [final, final],
                            [pending, final],
                        ]
                    )
                    gallery.wait_for_pending_properties(polls, self.RUN)
                    self.assertEqual(polls.calls, 6)

    def test_pending_wait_gives_up_without_raising(self):
        with (
            mock.patch.object(gallery, "MOMENT_SEARCH_POLL", 0),
            mock.patch.object(gallery, "MOMENT_SEARCH_DEADLINE", 0.2),
        ):
            polls = self.Polls([gallery.GalleryError("exit 1")])
            gallery.wait_for_pending_properties(polls, self.RUN)
            self.assertGreater(polls.calls, 1)

    def test_story_capture_runs_its_before_step_first(self):
        steps = []
        story = gallery.Story(
            "sample",
            "Sample",
            "Goal",
            "Judge",
            ["-c", "print('captured')"],
            gallery.non_empty_table,
            json_capable=False,
            before=lambda sn: steps.append(sn),
        )
        run = gallery.run_story(self.snouty, story)
        self.assertEqual(steps, [self.snouty])
        self.assertIn("captured", run.result.combined)

    def transcript(self, *, verdict="failed", last=None):
        lines = [
            f"property   p1  {self.BUG}",
            "property   p2  Total money in the bank is conserved",
            "sample     p1  counterexample  -4242424242  81.5",
            'sample     p2  example         {"total": 300}',
            "verdict    p2  passed",
            f"verdict    p1  {verdict}",
            last or f"completed  {self.RUN}",
        ]
        return "\n".join(lines)

    def test_stream_events_read_the_terminal_lines(self):
        rows = gallery.stream_events("an unrelated line\n" + self.transcript())
        self.assertEqual(
            [r["event"] for r in rows],
            [
                "property",
                "property",
                "sample",
                "sample",
                "verdict",
                "verdict",
                "completed",
            ],
        )
        self.assertEqual(rows[0]["name"], self.BUG)
        self.assertEqual(rows[2]["kind"], "counterexample")
        self.assertEqual(rows[5]["verdict"], "failed")
        self.assertEqual(rows[-1]["run_id"], self.RUN)

    def test_stream_verdict_requires_a_whole_run(self):
        rows = gallery.stream_events(self.transcript())
        self.assertTrue(gallery.stream_verdict(rows, self.RUN, self.BUG, True)[0])
        self.assertFalse(gallery.stream_verdict(rows, self.RUN, self.BUG, False)[0])
        failing = [
            ("no failed verdict", self.transcript(verdict="passed")),
            ("not completed", self.transcript(last="verdict    p2  failed")),
            ("another run", self.transcript(last="completed  other-run")),
            (
                "no samples",
                "\n".join(
                    line
                    for line in self.transcript().splitlines()
                    if not line.startswith("sample")
                ),
            ),
        ]
        for name, text in failing:
            with self.subTest(name):
                rows = gallery.stream_events(text)
                self.assertFalse(
                    gallery.stream_verdict(rows, self.RUN, self.BUG, True)[0]
                )

    def story(self, slug):
        x = gallery.GalleryRun(run=self.RUN)
        stories = gallery.build_final_stories(x, gallery._LISTED_FINAL)
        return next(s for s in stories if s.slug == slug)

    def ready_story(self, slug):
        x = gallery.GalleryRun(run=self.RUN)
        stories = gallery.build_ready_stories(
            gallery.Discovery(), x, gallery.Result([], "", "", 0)
        )
        return next(s for s in stories if s.slug == slug)

    def cast(self, line):
        return "\n".join(
            [json.dumps({"version": 2}), json.dumps([0.1, "o", f"\u280b {line}\r"])]
        )

    def test_terminal_stream_story_needs_the_stream_to_open(self):
        story = self.story("runs-stream-run")
        for name, cast, ok in [
            ("waited", self.cast(gallery.STREAM_WAITING), True),
            (
                "opened at once",
                self.cast(gallery.STREAM_SPINNER.format(run=self.RUN)),
                True,
            ),
            (
                "another run",
                self.cast(gallery.STREAM_SPINNER.format(run="other")),
                False,
            ),
            ("never opened", None, False),
        ]:
            with self.subTest(name):
                result = gallery.Result([], self.transcript(), "", 0, cast=cast)
                run = gallery.StoryRun(story, result, None)
                self.assertEqual(story.check(run, gallery.Registry())[0], ok)
        failed = gallery.Result(
            [], self.transcript(), "", 1, cast=self.cast(gallery.STREAM_WAITING)
        )
        run = gallery.StoryRun(story, failed, None)
        self.assertFalse(story.check(run, gallery.Registry())[0])

    def test_final_stream_story_allows_last_events_before_completed(self):
        story = self.story("runs-stream-run-final")
        for name, stdout, code, ok in [
            ("completed only", f"completed  {self.RUN}\n", 0, True),
            ("last events", self.transcript(), 0, True),
            ("not completed", self.transcript(last="verdict    p2  failed"), 0, False),
            ("another run", self.transcript(last="completed  other-run"), 0, False),
            ("unknown event", f"unknown  X  {{}}\ncompleted  {self.RUN}\n", 0, False),
            ("failed", self.transcript(), 1, False),
        ]:
            with self.subTest(name):
                result = gallery.Result([], stdout, "", code)
                run = gallery.StoryRun(story, result, None)
                self.assertEqual(story.check(run, gallery.Registry())[0], ok)

    def test_json_stream_story_reads_ndjson_and_stderr(self):
        rows = [
            {"event": "property", "property_id": "p1", "name": self.BUG},
            {
                "event": "sample",
                "property_id": "p1",
                "kind": "counterexample",
                "input_hash": "-1",
                "vtime": 2.5,
            },
            {"event": "verdict", "property_id": "p1", "verdict": "failed"},
            {"event": "completed", "run_id": self.RUN},
        ]
        stdout = "".join(json.dumps(r) + "\n" for r in rows)
        story = self.story("runs-stream-run--json")
        for name, stderr, ok in [
            ("waited", f"{gallery.STREAM_WAITING} (5s)\n", True),
            ("opened at once", gallery.STREAM_OPEN.format(run=self.RUN) + "\n", True),
            ("another run", gallery.STREAM_OPEN.format(run="other") + "\n", False),
            ("never opened", "", False),
        ]:
            with self.subTest(name):
                run = gallery.StoryRun(
                    story, gallery.Result([], stdout, stderr, 0), None
                )
                self.assertEqual(story.check(run, gallery.Registry())[0], ok)
        run = gallery.StoryRun(story, gallery.Result([], "not json\n", "", 0), None)
        self.assertFalse(story.check(run, gallery.Registry())[0])

    def test_timeout_keeps_the_output_of_a_killed_command(self):
        code = "import time; print('before the timeout', flush=True); time.sleep(30)"
        for pipe in (True, False):
            with self.subTest(pipe=pipe):
                result = self.snouty.run(["-c", code], pipe=pipe, timeout=1)
                self.assertFalse(result.ok)
                self.assertIn("before the timeout", result.combined)


class RunReuse(unittest.TestCase):
    def test_only_a_young_run_is_reused(self):
        now = gallery.datetime.fromisoformat("2026-10-26T03:20:00Z")
        young = {"started_at": "2026-10-26T03:14:00Z"}
        old = {"started_at": "2026-10-26T03:10:00Z"}
        self.assertTrue(gallery.young_enough(young, now))
        self.assertFalse(gallery.young_enough(old, now))


class BuildLogsTimeCheck(unittest.TestCase):
    def check(self, stdout: str, rows: int, footer: bool = True) -> tuple[bool, str]:
        # A terminal capture merges stderr into stdout, so the footer follows
        # the log lines there and stderr is empty.
        if footer:
            stdout += f"\n{gallery.END_OF_STREAM}\n"
        story = gallery.Story("s", "t", "g", "j", [], gallery.build_logs_with_times)
        result = gallery.Result(story.args, stdout, "", 0)
        run = gallery.StoryRun(story, result, [{}] * rows)
        return gallery.build_logs_with_times(run, gallery.Registry())

    def test_passes_when_every_line_has_a_time(self):
        stdout = "2026-10-31 18:38:50 [stdout] one\n2026-10-31 18:38:51 [stderr] two\n"
        passed, detail = self.check(stdout, rows=2)
        self.assertTrue(passed, detail)

    def test_fails_when_a_line_falls_back_to_the_raw_time(self):
        stdout = "2026-10-31 18:38:50 [stdout] one\n2025-03-20T02:01:12Z [stdout] two\n"
        passed, detail = self.check(stdout, rows=2)
        self.assertFalse(passed, detail)

    def test_fails_when_a_line_has_an_offset(self):
        stdout = "2026-10-31 18:38:50 -07:00 [stdout] one\n"
        passed, detail = self.check(stdout, rows=1)
        self.assertFalse(passed, detail)

    def test_fails_without_the_footer(self):
        stdout = "2026-10-31 18:38:50 [stdout] one\n"
        passed, detail = self.check(stdout, rows=1, footer=False)
        self.assertFalse(passed, detail)


class PropertyExamplesCheck(unittest.TestCase):
    RUN = "e65f5c4e7ef6dd47505b5c48070b98d0-67-6"
    DETAIL = textwrap.dedent(
        """\
        Name      Peak memory usage
        Examples  showing 1 out of 22378 passing examples and 1 out of 1 failing example
          STATUS   HASH                  VTIME
          failing  -2397511140710350372  67.13026605779305
          passing  2370721563506907892   5.867114728782326
        """
    )

    def check(self, hint: str) -> tuple[bool, str]:
        args = ["runs", "property", self.RUN, "c4386cb75c3a5407227cac7868a1249d"]
        story = gallery.Story("s", "t", "g", "j", args, gallery.property_has_examples)
        result = gallery.Result(args, self.DETAIL + hint, "", 0)
        run = gallery.StoryRun(story, result, None)
        return gallery.property_has_examples(run, gallery.Registry())

    def test_passes_with_one_logs_command_for_the_run(self):
        passed, detail = self.check(
            f"\nview logs:\n  snouty runs logs {self.RUN} <hash> <vtime>\n"
        )
        self.assertTrue(passed, detail)

    def test_fails_without_a_logs_command(self):
        passed, detail = self.check("\nview logs leading up to an example:\n")
        self.assertFalse(passed, detail)

    def test_fails_with_a_logs_command_for_another_run(self):
        passed, detail = self.check("\n  snouty runs logs <run> <hash> <vtime>\n")
        self.assertFalse(passed, detail)

    def test_fails_with_more_than_one_next_step(self):
        line = f"  snouty runs logs {self.RUN} 1 2\n"
        passed, detail = self.check("\n" + line + line)
        self.assertFalse(passed, detail)


class GalleryStoryChecks(unittest.TestCase):
    def story(self, slug, d=None):
        stories = gallery.build_stories(d or gallery.Discovery(success="run-1"))
        return next(s for s in stories if s.slug == slug)

    def check(self, story, stdout, rows=None, returncode=0):
        result = gallery.Result(story.args, stdout, "", returncode)
        run = gallery.StoryRun(story, result, rows)
        return story.check(run, gallery.Registry())

    def test_caret_must_point_at_the_bad_field(self):
        story = self.story("runs-search-check-invalid")
        query = gallery.INVALID_QUERY
        field = query.index(gallery.INVALID_QUERY_FIELD)
        segment_end = query.index(gallery.INVALID_QUERY_SEGMENT) + len(
            gallery.INVALID_QUERY_SEGMENT
        )
        for col, ok in ((field, True), (field + 3, True), (segment_end - 1, False)):
            with self.subTest(col=col):
                output = f"  {query}\n  {' ' * col}^\ninvalid not_matches"
                self.assertEqual(self.check(story, output, returncode=1)[0], ok)

    def test_created_after_leaves_out_a_run_at_the_boundary(self):
        ts = "2026-11-24T22:21:12+00:00"
        d = gallery.Discovery(success="run-1", created_after=ts)
        story = self.story("runs-list--created-after", d)
        later = {"created_at": "2026-11-24T22:21:13+00:00"}
        self.assertTrue(self.check(story, "", rows=[later])[0])
        self.assertFalse(self.check(story, "", rows=[later, {"created_at": ts}])[0])

    def test_modules_help_story_without_a_run_shows_only_the_help(self):
        story = gallery.modules_help_story(None)
        self.assertEqual(story.slug, "help-runs-modules")
        self.assertEqual(story.args, [])
        self.assertEqual(story.align_tokens, ())
        self.assertIn("run-1", gallery.modules_help_story("run-1").args)


class RateLimit(unittest.TestCase):
    LIMITED = (
        "Error: you exceeded the Antithesis API rate limit\n\n"
        'Note: {"statusCode":429}\n'
    )

    def setUp(self):
        self.snouty = gallery.Snouty(Path(sys.executable))
        self.addCleanup(self.snouty.cleanup)

    def result(self, stderr, returncode=1):
        return gallery.Result(["runs", "list"], "", stderr, returncode)

    def test_wait_reads_the_retry_after_that_snouty_prints(self):
        stderr = (
            self.LIMITED + "Suggestion: retry after 42s (2026-12-09T10:00:00Z) to "
            "respect the server's rate limit\n"
        )
        self.assertEqual(gallery.rate_limit_wait(self.result(stderr), 1), 42.0)

    def test_wait_is_never_shorter_than_the_backoff(self):
        stderr = self.LIMITED + "Suggestion: retry after 0s (2026-12-09T10:00:00Z)\n"
        wait = gallery.rate_limit_wait(self.result(stderr), 2)
        self.assertEqual(wait, 2 * gallery.RATE_LIMIT_BACKOFF)

    def test_wait_backs_off_without_a_retry_after(self):
        limited = self.result(self.LIMITED)
        waits = [gallery.rate_limit_wait(limited, n) for n in (1, 2, 3, 10)]
        backoff = gallery.RATE_LIMIT_BACKOFF
        self.assertEqual(waits, [backoff, 2 * backoff, 4 * backoff, 600.0])

    def test_wait_finds_a_message_that_the_terminal_wrapped(self):
        wrapped = "Error: you exceeded the Antithesis API rate\nlimit\n"
        self.assertIsNotNone(gallery.rate_limit_wait(self.result(wrapped), 1))

    def test_no_wait_without_a_rate_limit(self):
        for stderr in ("Error: bad config\n", ""):
            with self.subTest(stderr=stderr):
                self.assertIsNone(gallery.rate_limit_wait(self.result(stderr), 1))

    def test_a_rate_limited_command_runs_again_after_the_wait(self):
        outcomes = [self.result(self.LIMITED), self.result("", 0)]
        calls = []

        def call():
            calls.append(time.monotonic())
            return outcomes[len(calls) - 1]

        with mock.patch.object(gallery, "RATE_LIMIT_BACKOFF", 0.05):
            result = self.snouty.respecting_rate_limit(["runs"], call, lambda r: r)
        self.assertEqual(result.returncode, 0)
        self.assertEqual(len(calls), 2)
        self.assertGreaterEqual(calls[1] - calls[0], 0.05)

    def test_a_limit_that_never_lifts_stops_the_gallery(self):
        limited = self.result(self.LIMITED)
        with (
            mock.patch.object(gallery, "RATE_LIMIT_BACKOFF", 0.01),
            mock.patch.object(gallery, "RATE_LIMIT_MAX_WAIT", 0.05),
        ):
            with self.assertRaises(gallery.GalleryError):
                self.snouty.respecting_rate_limit(
                    ["runs"], lambda: limited, lambda r: r
                )
        # Once one command gives up, every other command stops before it runs.
        calls = []
        with self.assertRaises(gallery.GalleryError):
            self.snouty.respecting_rate_limit(
                ["runs", "list"], lambda: calls.append(1), lambda r: r
            )
        self.assertEqual(calls, [])

    def test_a_waiting_command_stops_when_another_gives_up(self):
        self.snouty._resume_at = time.monotonic() + 60
        threading.Timer(0.05, self.snouty._gave_up.set).start()
        started = time.monotonic()
        with self.assertRaises(gallery.GalleryError):
            self.snouty.respecting_rate_limit(["runs"], lambda: None, lambda r: r)
        self.assertLess(time.monotonic() - started, 5)

    def test_the_cancel_of_an_abandoned_run_is_sent_after_giving_up(self):
        self.snouty._gave_up.set()
        cancelled = gallery.Result(["runs", "cancel"], "{}", "", 0)
        with mock.patch.object(
            self.snouty, "_run_once", return_value=cancelled
        ) as run_once:
            gallery.abandon_run(self.snouty, "run-1")
        self.assertEqual(
            run_once.call_args.args[0], ["--json", "runs", "cancel", "run-1"]
        )


if __name__ == "__main__":
    unittest.main()
