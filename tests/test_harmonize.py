import os
import shutil
import socket
import subprocess
import tempfile
import time
import unittest
from pathlib import Path

from P4 import P4

from p4harmonize_git_ue import LOG, P4HarmonizeGit, P4SegmentUtil


P4D_EXE = shutil.which("p4d")
P4_EXE = shutil.which("p4")
GIT_EXE = shutil.which("git")

_MISSING_TOOLS = [name for name, path in (("p4d", P4D_EXE), ("p4", P4_EXE), ("git", GIT_EXE)) if not path]
if _MISSING_TOOLS:
    LOG.warning(f"WARNING: Skipping harmonize tests, missing on PATH: {', '.join(_MISSING_TOOLS)}")


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _git_env() -> dict[str, str]:
    env = os.environ.copy()
    env["GIT_CONFIG_GLOBAL"] = "NUL" if os.name == "nt" else "/dev/null"
    env["GIT_CONFIG_NOSYSTEM"] = "1"
    env["GIT_AUTHOR_NAME"] = "Test User"
    env["GIT_AUTHOR_EMAIL"] = "test@example.com"
    env["GIT_COMMITTER_NAME"] = "Test User"
    env["GIT_COMMITTER_EMAIL"] = "test@example.com"
    return env


def _run_git(repo: Path, *args: str) -> str:
    res = subprocess.run(
        ["git", *args],
        cwd=str(repo),
        env=_git_env(),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        check=True,
    )
    return res.stdout


class EphemeralP4Server:
    """Starts an isolated local p4d instance in a temp directory with a stream depot."""

    def __init__(self, case_sensitive: bool = False):
        self.case_sensitive = case_sensitive
        self.tmpdir = tempfile.TemporaryDirectory()
        self.root = Path(self.tmpdir.name) / "p4root"
        self.root.mkdir()
        self.port_num = _free_port()
        self.p4port = f"127.0.0.1:{self.port_num}"
        self.p4user = "testuser"
        self.p4passwd = "TestPass123!"
        self.tickets_file = Path(self.tmpdir.name) / "p4tickets.txt"
        self._prev_p4tickets: str | None = None
        self.stream = "//UE5/Main"
        self.proc: subprocess.Popen | None = None

    def start(self):
        if P4D_EXE is None:
            raise RuntimeError("p4d not found on PATH")
        self._prev_p4tickets = os.environ.get("P4TICKETS")
        os.environ["P4TICKETS"] = str(self.tickets_file)

        case_flag = "-C0" if self.case_sensitive else "-C1"
        proc = subprocess.Popen(
            [P4D_EXE, "-r", str(self.root), "-p", self.p4port, case_flag, "-q"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        self.proc = proc
        # Wait for p4d to bind the TCP port before connecting with P4Python
        deadline = time.time() + 10.0
        last_err = None
        while time.time() < deadline:
            if proc.poll() is not None:
                raise RuntimeError(f"p4d exited early with code {proc.returncode}")
            try:
                with socket.create_connection(("127.0.0.1", self.port_num), timeout=0.2):
                    break
            except OSError as exc:
                last_err = exc
                time.sleep(0.05)
        else:
            raise RuntimeError(f"Timed out waiting for p4d to start: {last_err}")

        self._login()
        self._init_stream_depot()

    def _login(self):
        base = ["p4", "-p", self.p4port, "-u", self.p4user]
        subprocess.run(
            [*base, "passwd"],
            input=f"{self.p4passwd}\n{self.p4passwd}\n",
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=True,
        )
        subprocess.run(
            [*base, "login"],
            input=f"{self.p4passwd}\n",
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=True,
        )

    def connect(self, client: str | None = None) -> P4:
        p4 = P4()
        p4.port = self.p4port
        p4.user = self.p4user
        if client:
            p4.client = client
        p4.connect()
        p4.exception_level = P4.RAISE_ERRORS
        return p4

    def _init_stream_depot(self):
        p4 = self.connect()
        try:
            depot = p4.fetch_depot("UE5")
            depot["Type"] = "stream"
            depot["Map"] = "UE5/..."
            p4.save_depot(depot)

            stream = p4.fetch_stream("-t", "mainline", self.stream)
            p4.save_stream(stream)
        finally:
            p4.disconnect()

    def submit_pending_changelists(self, client: str) -> list[dict]:
        p4 = self.connect(client=client)
        try:
            changes = p4.run("changes", "-s", "pending", "-c", client)
            for ch in changes:
                p4.run("submit", "-c", ch["change"])
            return changes
        finally:
            p4.disconnect()

    def list_opened(self, client: str, change: str | None = None) -> list[dict]:
        p4 = self.connect(client=client)
        try:
            args = ["opened", "-C", client]
            if change is not None:
                args.extend(["-c", change])
            return p4.run(*args)
        finally:
            p4.disconnect()

    def list_depot_files(self) -> dict[str, dict]:
        p4 = self.connect()
        try:
            try:
                fstats = p4.run("fstat", "-T", "depotFile,headAction,headType,digest", f"{self.stream}/...")
            except Exception:
                return {}
            return {
                f["depotFile"]: f
                for f in fstats
                if f.get("headAction") not in ("delete", "move/delete", "purge", "archive")
            }
        finally:
            p4.disconnect()

    def read_depot_file(self, depot_path: str) -> bytes:
        res = subprocess.run(
            ["p4", "-p", self.p4port, "-u", self.p4user, "print", "-q", depot_path],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=True,
        )
        return res.stdout

    def stop(self):
        if self._prev_p4tickets is None:
            os.environ.pop("P4TICKETS", None)
        else:
            os.environ["P4TICKETS"] = self._prev_p4tickets
        if self.proc is not None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5)
            self.proc = None
        self.tmpdir.cleanup()


@unittest.skipUnless(not _MISSING_TOOLS, f"Missing on PATH: {', '.join(_MISSING_TOOLS)}")
class TestHarmonize(unittest.TestCase):
    def _setup_env(self, case_sensitive: bool = False):
        server = EphemeralP4Server(case_sensitive=case_sensitive)
        self.addCleanup(server.stop)
        server.start()

        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        work_path = Path(work.name)

        git_repo = work_path / "repo"
        git_repo.mkdir()
        _run_git(git_repo, "init")

        dst_root = work_path / "p4ws"
        client_name = "test_harmonize_client"
        cfg_path = work_path / "config.toml"
        cfg_path.write_text(
            f'[source]\nroot = "{git_repo.as_posix()}"\nis_unreal = false\n\n'
            f'[destination]\np4port = "{server.p4port}"\np4user = "{server.p4user}"\n'
            f'p4client = "{client_name}"\nstream = "{server.stream}"\n'
            f'root = "{dst_root.as_posix()}"\n\n'
            f'[segment]\np4port = "{server.p4port}"\np4user = "{server.p4user}"\n'
            f'p4client = "{client_name}"\npattern = "STUDIO_MARKER"\n',
            encoding="utf-8",
        )
        return server, git_repo, dst_root, client_name, cfg_path

    def _write_and_commit(self, repo: Path, files: dict[str, bytes], msg: str, tag: str | None = None):
        for rel, data in files.items():
            full = repo / rel
            full.parent.mkdir(parents=True, exist_ok=True)
            full.write_bytes(data)
        _run_git(repo, "add", "-A")
        _run_git(repo, "commit", "-m", msg)
        if tag:
            _run_git(repo, "tag", tag)

    def test_full_sync_digests_and_incremental_updates(self):
        server, repo, dst_root, client, cfg = self._setup_env(case_sensitive=False)

        # Initial commit with text (CRLF), utf8+BOM, utf16+BOM, binary, and spaces in filename
        self._write_and_commit(
            repo,
            {
                "readme.txt": b"hello\r\nworld\r\n",
                "utf8_bom.txt": b"\xef\xbb\xbfcaf\xc3\xa9\r\nline2\r\n",
                "utf16_bom.txt": "wide text\r\nline2\r\n".encode("utf-16"),
                "data.bin": b"\x00\x01\x02\r\n\xff\xfe",
                "sub dir/spaced file.txt": b"spaces work\n",
                "to_delete.txt": b"goodbye\n",
            },
            "Initial commit",
            tag="v1.0.0",
        )

        # 1. Initial harmonize -> all files added
        # Untracked files are allowed, but modified tracked files must fail validation
        (repo / "untracked_dep.bin").write_bytes(b"untracked")
        p4h = P4HarmonizeGit(str(cfg))
        self.assertIsNone(p4h.get_latest_dst_change())

        (repo / "readme.txt").write_bytes(b"local uncommitted edit\n")
        with self.assertRaises(SystemExit) as cm:
            p4h.ensure_git_repo_clean()
        self.assertEqual(cm.exception.code, 1)
        _run_git(repo, "checkout", "--", "readme.txt")

        p4h.run()
        (repo / "untracked_dep.bin").unlink()

        opened = server.list_opened(client)
        actions = {o["depotFile"]: o["action"] for o in opened}
        self.assertEqual(len(actions), 6)
        self.assertTrue(all(a == "add" for a in actions.values()))
        server.submit_pending_changelists(client)

        # 2. Clean and re-run with NO changes -> digests for text/utf8/utf16/binary must all match real p4d!
        p4h.clean()
        self.assertFalse(dst_root.exists())

        p4h2 = P4HarmonizeGit(str(cfg))
        latest = p4h2.get_latest_dst_change()
        self.assertIsNotNone(latest)
        self.assertIn("P4 Harmonize v1.0.0-", latest["desc"])
        p4h2.run()
        self.assertEqual(server.list_opened(client), [])

        # 3. Second commit: add, edit text, edit binary, delete, and CRLF-only change (should NOT be edited!)
        (repo / "to_delete.txt").unlink()
        self._write_and_commit(
            repo,
            {
                "readme.txt": b"hello\nworld\n",  # CRLF -> LF only: logically identical in P4
                "utf8_bom.txt": b"\xef\xbb\xbfcaf\xc3\xa9\r\nupdated\r\n",
                "data.bin": b"\x00\x01\x02\r\n\xff\x00",  # same length, 1 byte changed
                "added.txt": b"new file\n",
            },
            "Second commit",
        )

        p4h2.clean()
        p4h3 = P4HarmonizeGit(str(cfg))
        p4h3.run()

        opened = server.list_opened(client)
        actions = {o["depotFile"]: o["action"] for o in opened}
        self.assertEqual(
            actions,
            {
                f"{server.stream}/added.txt": "add",
                f"{server.stream}/utf8_bom.txt": "edit",
                f"{server.stream}/data.bin": "edit",
                f"{server.stream}/to_delete.txt": "delete",
            },
        )
        server.submit_pending_changelists(client)

        depot = server.list_depot_files()
        self.assertNotIn(f"{server.stream}/to_delete.txt", depot)
        self.assertIn(f"{server.stream}/added.txt", depot)

    def test_file_type_changes_utf8_and_utf16_to_binary(self):
        server, repo, _dst_root, client, cfg = self._setup_env(case_sensitive=False)

        self._write_and_commit(
            repo,
            {
                "was_utf8.dat": b"\xef\xbb\xbfhello utf8\n",
                "was_utf16.dat": "hello utf16\n".encode("utf-16"),
            },
            "Initial unicode files",
        )

        p4h = P4HarmonizeGit(str(cfg))
        p4h.run()
        server.submit_pending_changelists(client)

        # Replace both with invalid UTF-8 / invalid UTF-16 binary bytes
        self._write_and_commit(
            repo,
            {
                "was_utf8.dat": b"\x80\x81\xfe\xff\x00binary",
                "was_utf16.dat": b"\xff\xfe\x00",
            },
            "Convert to binary",
        )

        p4h.clean()
        p4h2 = P4HarmonizeGit(str(cfg))
        p4h2.run()

        opened = server.list_opened(client)
        actions = {o["depotFile"]: o["action"] for o in opened}
        self.assertEqual(
            actions,
            {
                f"{server.stream}/was_utf8.dat": "edit",
                f"{server.stream}/was_utf16.dat": "edit",
            },
        )

    def test_case_mismatch_on_case_sensitive_server(self):
        server, repo, _dst_root, client, cfg = self._setup_env(case_sensitive=True)

        self._write_and_commit(
            repo,
            {
                "dir/file.txt": b"same content\n",
                "old.txt": b"old content\n",
            },
            "Initial",
        )

        p4h = P4HarmonizeGit(str(cfg))
        p4h.run()
        server.submit_pending_changelists(client)

        # Case-only rename + case-and-content rename in Git
        _run_git(repo, "mv", "dir/file.txt", "dir/file.tmp")
        _run_git(repo, "mv", "dir/file.tmp", "Dir/File.txt")
        _run_git(repo, "mv", "old.txt", "old.tmp")
        _run_git(repo, "mv", "old.tmp", "Old.txt")
        (repo / "Old.txt").write_bytes(b"new content\n")
        _run_git(repo, "add", "-A")
        _run_git(repo, "commit", "-m", "Case renames")

        p4h.clean()
        p4h2 = P4HarmonizeGit(str(cfg))
        self.assertTrue(p4h2.is_p4_case_sensitive())
        p4h2.run()

        opened = server.list_opened(client)
        actions = {o["depotFile"]: o["action"] for o in opened}
        self.assertEqual(
            actions,
            {
                f"{server.stream}/dir/file.txt": "move/delete",
                f"{server.stream}/Dir/File.txt": "move/add",
                f"{server.stream}/old.txt": "move/delete",
                f"{server.stream}/Old.txt": "move/add",
            },
        )
        server.submit_pending_changelists(client)

        depot = server.list_depot_files()
        self.assertIn(f"{server.stream}/Dir/File.txt", depot)
        self.assertIn(f"{server.stream}/Old.txt", depot)
        self.assertNotIn(f"{server.stream}/dir/file.txt", depot)
        self.assertNotIn(f"{server.stream}/old.txt", depot)
        self.assertEqual(
            server.read_depot_file(f"{server.stream}/Old.txt").replace(b"\r\n", b"\n"),
            b"new content\n",
        )

    def test_case_mismatch_on_case_insensitive_server(self):
        server, repo, _dst_root, client, cfg = self._setup_env(case_sensitive=False)

        self._write_and_commit(repo, {"dir/file.txt": b"content\n"}, "Initial")
        p4h = P4HarmonizeGit(str(cfg))
        p4h.run()
        server.submit_pending_changelists(client)

        _run_git(repo, "mv", "dir/file.txt", "dir/file.tmp")
        _run_git(repo, "mv", "dir/file.tmp", "Dir/File.txt")
        _run_git(repo, "commit", "-m", "Case rename")

        # Pass 1: deletes old casing
        p4h.clean()
        p4h2 = P4HarmonizeGit(str(cfg))
        self.assertFalse(p4h2.is_p4_case_sensitive())
        p4h2.run()

        opened = server.list_opened(client)
        self.assertEqual({o["depotFile"]: o["action"] for o in opened}, {f"{server.stream}/dir/file.txt": "delete"})
        server.submit_pending_changelists(client)

        # Pass 2: re-adds with new casing
        p4h2.clean()
        p4h3 = P4HarmonizeGit(str(cfg))
        p4h3.run()

        opened = server.list_opened(client)
        self.assertEqual({o["depotFile"]: o["action"] for o in opened}, {f"{server.stream}/Dir/File.txt": "add"})
        server.submit_pending_changelists(client)

        depot = server.list_depot_files()
        self.assertIn(f"{server.stream}/Dir/File.txt", depot)

    def test_segment_against_real_p4(self):
        server, repo, _dst_root, client, cfg = self._setup_env(case_sensitive=False)

        self._write_and_commit(
            repo,
            {
                "match.cpp": b"// STUDIO_MARKER edit\n",
                "match_utf16.txt": "// STUDIO_MARKER utf16\n".encode("utf-16"),
                "plain.txt": b"no marker here\n",
                "binary.bin": b"\x00\x01STUDIO_MARKER\x00\xff",
            },
            "Initial",
        )

        # Stage all 4 files as opened adds on the client
        p4h = P4HarmonizeGit(str(cfg))
        p4h.run()

        # Run segment: only match.cpp and match_utf16.txt should move to a new CL
        seg = P4SegmentUtil(str(cfg))
        seg.segment()

        p4 = server.connect(client=client)
        try:
            changes = p4.run("changes", "-s", "pending", "-c", client)
            seg_cls = [c for c in changes if "Segment" in c["desc"]]
            self.assertEqual(len(seg_cls), 1)
            seg_cl_id = seg_cls[0]["change"]
        finally:
            p4.disconnect()

        moved = {o["depotFile"] for o in server.list_opened(client, change=seg_cl_id)}
        self.assertEqual(moved, {f"{server.stream}/match.cpp", f"{server.stream}/match_utf16.txt"})

        # Non-matching pattern should not create an empty changelist
        seg.segment("NO_MATCH_PATTERN_XYZ")
        p4 = server.connect(client=client)
        try:
            changes_after = p4.run("changes", "-s", "pending", "-c", client)
            self.assertEqual(len(changes_after), len(changes))
        finally:
            p4.disconnect()

    def test_p4_special_characters(self):
        server, repo, _dst_root, client, cfg = self._setup_env(case_sensitive=True)

        # Files with Perforce wildcard/revision characters: @, #, %
        self._write_and_commit(
            repo,
            {
                "icons/Icon@2x.png": b"\x89PNG\r\n\x1a\nv1",
                "notes/item#1.txt": b"STUDIO_MARKER v1\n",
                "data/100%valid.txt": b"percent v1\n",
                "dir/case@2x.txt": b"case content\n",
            },
            "Initial special chars",
        )

        # 1. Add all special-char files and test segment on item#1.txt
        p4h = P4HarmonizeGit(str(cfg))
        p4h.run()

        opened = server.list_opened(client)
        actions = {o["depotFile"]: o["action"] for o in opened}
        self.assertEqual(
            actions,
            {
                f"{server.stream}/icons/Icon%402x.png": "add",
                f"{server.stream}/notes/item%231.txt": "add",
                f"{server.stream}/data/100%25valid.txt": "add",
                f"{server.stream}/dir/case%402x.txt": "add",
            },
        )

        seg = P4SegmentUtil(str(cfg))
        seg.segment()
        p4 = server.connect(client=client)
        try:
            changes = p4.run("changes", "-s", "pending", "-c", client)
            seg_cls = [c for c in changes if "Segment" in c["desc"]]
            self.assertEqual(len(seg_cls), 1)
            seg_cl_id = seg_cls[0]["change"]
        finally:
            p4.disconnect()
        self.assertEqual(
            {o["depotFile"] for o in server.list_opened(client, change=seg_cl_id)},
            {f"{server.stream}/notes/item%231.txt"},
        )
        server.submit_pending_changelists(client)

        # 2. Edit, delete, and case-move special-char files
        (repo / "icons/Icon@2x.png").unlink()
        _run_git(repo, "mv", "dir/case@2x.txt", "dir/case@2x.tmp")
        _run_git(repo, "mv", "dir/case@2x.tmp", "dir/Case@2x.txt")
        self._write_and_commit(
            repo,
            {
                "notes/item#1.txt": b"STUDIO_MARKER v2\n",
                "data/100%valid.txt": b"percent v2\n",
            },
            "Edit, delete, case-move special chars",
        )

        p4h.clean()
        p4h2 = P4HarmonizeGit(str(cfg))
        p4h2.run()

        opened = server.list_opened(client)
        actions = {o["depotFile"]: o["action"] for o in opened}
        self.assertEqual(
            actions,
            {
                f"{server.stream}/icons/Icon%402x.png": "delete",
                f"{server.stream}/notes/item%231.txt": "edit",
                f"{server.stream}/data/100%25valid.txt": "edit",
                f"{server.stream}/dir/case%402x.txt": "move/delete",
                f"{server.stream}/dir/Case%402x.txt": "move/add",
            },
        )
        server.submit_pending_changelists(client)


if __name__ == "__main__":
    unittest.main()
