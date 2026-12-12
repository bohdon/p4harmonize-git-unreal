import hashlib
import os
import stat
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

from click.testing import CliRunner

from p4harmonize_git_ue import (
    GitFile,
    P4File,
    P4GitFileDiff,
    P4HarmonizeGit,
    P4HarmonizeGitUnreal,
    P4SegmentUtil,
    cli,
    compute_digest,
)


def _md5_upper(data: bytes) -> str:
    return hashlib.md5(data).hexdigest().upper()


def _make_p4_file(root: str, rel_path: str, content: bytes, head_type: str = "text") -> P4File:
    client_path = os.path.join(root, rel_path.replace("/", os.sep))
    if "text" in head_type or "utf8" in head_type or "unicode" in head_type:
        digest = _md5_upper(content.removeprefix(b"\xef\xbb\xbf").replace(b"\r\n", b"\n"))
    else:
        digest = _md5_upper(content)
    fstat = {
        "depotFile": f"//UE5/Main/{rel_path}",
        "clientFile": client_path,
        "headAction": "add",
        "headType": head_type,
        "headChange": "1",
        "fileSize": str(len(content)),
        "digest": digest,
    }
    return P4File(fstat, root)


class TestComputeDigest(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.root = Path(self.tmpdir.name)

    def tearDown(self):
        self.tmpdir.cleanup()

    def test_text_normalizes_crlf(self):
        p = self.root / "file.txt"
        p.write_bytes(b"line1\r\nline2\r\n")
        self.assertEqual(compute_digest(str(p), "text"), _md5_upper(b"line1\nline2\n"))

    def test_utf8_and_unicode_strip_bom_and_normalize_crlf(self):
        p = self.root / "file.utf8"
        p.write_bytes(b"\xef\xbb\xbfhello\r\nworld\r\n")
        expected = _md5_upper(b"hello\nworld\n")
        self.assertEqual(compute_digest(str(p), "utf8"), expected)
        self.assertEqual(compute_digest(str(p), "unicode"), expected)

    def test_utf8_invalid_bytes_do_not_crash(self):
        p = self.root / "invalid.utf8"
        p.write_bytes(b"\x80\xff\xfehello\r\n")
        self.assertEqual(compute_digest(str(p), "utf8"), _md5_upper(b"\x80\xff\xfehello\n"))

    def test_utf16_strips_bom_and_hashes_as_utf8_lf(self):
        p = self.root / "file.utf16"
        p.write_bytes("hello\r\nworld\r\n".encode("utf-16"))
        self.assertEqual(compute_digest(str(p), "utf16"), _md5_upper(b"hello\nworld\n"))

    def test_utf16_invalid_bytes_fall_back_to_raw(self):
        p = self.root / "bad.utf16"
        raw = b"\xff\xfe\x00"  # odd byte count -> invalid UTF-16
        p.write_bytes(raw)
        self.assertEqual(compute_digest(str(p), "utf16"), _md5_upper(raw))

    def test_binary_preserves_crlf(self):
        p = self.root / "data.bin"
        raw = b"\x00\x01\r\n\x02\x03"
        p.write_bytes(raw)
        self.assertEqual(compute_digest(str(p), "binary"), _md5_upper(raw))


class TestP4GitFileDiff(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.src_root = Path(self.tmpdir.name) / "src"
        self.dst_root = Path(self.tmpdir.name) / "dst"
        self.src_root.mkdir()
        self.dst_root.mkdir()

    def tearDown(self):
        self.tmpdir.cleanup()

    def _write_src(self, rel_path: str, data: bytes) -> GitFile:
        full = self.src_root / rel_path
        full.parent.mkdir(parents=True, exist_ok=True)
        full.write_bytes(data)
        return GitFile(str(self.src_root), rel_path)

    def test_diff_classification(self):
        same = self._write_src("same.txt", b"hello\r\n")
        changed_txt = self._write_src("changed.txt", b"new content\n")
        changed_bin = self._write_src("changed.bin", b"\x01\x02\x03")
        added = self._write_src("added.txt", b"only in src")
        cased = self._write_src("Dir/File.txt", b"abc")

        dst_files = [
            _make_p4_file(str(self.dst_root), "same.txt", b"hello\n", "text"),
            _make_p4_file(str(self.dst_root), "changed.txt", b"old content\n", "text"),
            _make_p4_file(str(self.dst_root), "changed.bin", b"\x01\x02", "binary"),
            _make_p4_file(str(self.dst_root), "deleted.txt", b"only in dst", "text"),
            _make_p4_file(str(self.dst_root), "dir/file.txt", b"abc", "text"),
        ]

        diff = P4GitFileDiff([same, changed_txt, changed_bin, added, cased], dst_files)

        self.assertEqual([f.relative_path for f in diff.src_only], ["added.txt"])
        self.assertEqual([f.relative_path for f in diff.dst_only], ["deleted.txt"])
        self.assertEqual([s.relative_path for s, _ in diff.case_mismatch], ["Dir/File.txt"])
        self.assertEqual(sorted(s.relative_path for s, _ in diff.changed), ["changed.bin", "changed.txt"])
        self.assertTrue(diff.has_difference())

    def test_has_difference_true_for_case_mismatch_only(self):
        src = self._write_src("Foo.txt", b"same")
        dst = _make_p4_file(str(self.dst_root), "foo.txt", b"same", "text")
        diff = P4GitFileDiff([src], [dst])

        self.assertEqual(len(diff.case_mismatch), 1)
        self.assertEqual(len(diff.changed), 0)
        self.assertEqual(len(diff.src_only), 0)
        self.assertEqual(len(diff.dst_only), 0)
        self.assertTrue(diff.has_difference())

    def test_has_difference_false_when_identical(self):
        src = self._write_src("same.txt", b"same\r\n")
        dst = _make_p4_file(str(self.dst_root), "same.txt", b"same\n", "text")
        diff = P4GitFileDiff([src], [dst])
        self.assertFalse(diff.has_difference())

    def test_case_collision_logs_warning(self):
        f1 = GitFile(str(self.src_root), "Dir/File.txt")
        f2 = GitFile(str(self.src_root), "dir/file.txt")
        with self.assertLogs("src", level="WARNING") as cm:
            P4GitFileDiff._build_path_map([f1, f2], "source", MagicMock(wraps=__import__("logging").getLogger("src")))
        self.assertTrue(any("Case-insensitive path collision" in msg for msg in cm.output))


class TestIgnorePatterns(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.cfg_path = Path(self.tmpdir.name) / "config.toml"
        self.cfg_path.write_text(
            '[source]\nroot = "src"\nis_unreal = true\n\n'
            '[destination]\np4port = "p:1666"\np4user = "u"\np4client = "c"\nstream = "//S/Main"\nroot = "dst"\n',
            encoding="utf-8",
        )
        self.harmonizer = P4HarmonizeGitUnreal(str(self.cfg_path))

    def tearDown(self):
        self.tmpdir.cleanup()

    def test_ds_store_ignored_at_root_and_nested(self):
        self.assertTrue(self.harmonizer.should_ignore_src(GitFile("src", ".DS_Store")))
        self.assertTrue(self.harmonizer.should_ignore_src(GitFile("src", "Engine/Content/.DS_Store")))
        self.assertTrue(self.harmonizer.should_ignore_src(GitFile("src", "Setup.bat")))
        self.assertFalse(self.harmonizer.should_ignore_src(GitFile("src", "Engine/Source/Core.cpp")))

    def test_default_dst_ignore(self):
        dst_root = self.tmpdir.name
        self.assertTrue(self.harmonizer.should_ignore_dst(_make_p4_file(dst_root, ".p4ignore.txt", b"")))
        self.assertTrue(self.harmonizer.should_ignore_dst(_make_p4_file(dst_root, "RunUAT.bat", b"")))
        self.assertFalse(self.harmonizer.should_ignore_dst(_make_p4_file(dst_root, "Engine/Build.cs", b"")))


class TestClean(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.dst_root = Path(self.tmpdir.name) / "dst"
        self.dst_root.mkdir()
        self.ro_file = self.dst_root / "readonly.txt"
        self.ro_file.write_text("locked", encoding="utf-8")
        os.chmod(self.ro_file, stat.S_IREAD)

        self.cfg_path = Path(self.tmpdir.name) / "config.toml"
        self.cfg_path.write_text(
            f'[source]\nroot = "src"\n\n'
            f'[destination]\np4port = "p:1666"\np4user = "u"\np4client = "c"\n'
            f'stream = "//S/Main"\nroot = "{self.dst_root.as_posix()}"\n',
            encoding="utf-8",
        )

    def tearDown(self):
        if self.ro_file.exists():
            os.chmod(self.ro_file, stat.S_IWRITE)
        self.tmpdir.cleanup()

    def test_clean_removes_readonly_files(self):
        p4h = P4HarmonizeGit(str(self.cfg_path), dry_run=False)
        with patch.object(p4h, "delete_p4_client") as mock_del:
            p4h.clean()
        mock_del.assert_called_once_with("c")
        self.assertFalse(self.dst_root.exists())

    def test_clean_dry_run_preserves_files(self):
        p4h = P4HarmonizeGit(str(self.cfg_path), dry_run=True)
        with patch.object(p4h, "delete_p4_client"):
            p4h.clean()
        self.assertTrue(self.dst_root.exists())


class TestP4SegmentUtil(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.client_root = Path(self.tmpdir.name) / "ws"
        self.client_root.mkdir()

        self.cfg_path = Path(self.tmpdir.name) / "config.toml"
        self.cfg_path.write_text(
            '[segment]\np4port = "p:1666"\np4user = "u"\np4client = "my_client"\npattern = "MARKER"\n',
            encoding="utf-8",
        )

    def tearDown(self):
        self.tmpdir.cleanup()

    def _make_util_with_mock_p4(self, opened_entries: list[dict]) -> tuple[P4SegmentUtil, MagicMock]:
        util = P4SegmentUtil(str(self.cfg_path))
        mock_p4util = MagicMock()
        mock_p4util.p4.client = "my_client"

        def fake_run(args, always_run=False):
            if args == ["opened"]:
                return opened_entries
            if args == ["client", "-o"]:
                return [{"Root": str(self.client_root)}]
            return []

        mock_p4util.run.side_effect = fake_run
        mock_p4util.create_changelist.return_value = "42"
        util._p4util = mock_p4util
        return util, mock_p4util

    def test_segment_filters_binaries_and_batches_matches(self):
        (self.client_root / "match.cpp").write_text("// MARKER here\n", encoding="utf-8")
        (self.client_root / "match.utf16").write_bytes("// MARKER utf16\n".encode("utf-16"))
        (self.client_root / "nomatch.txt").write_text("plain text\n", encoding="utf-8")
        (self.client_root / "skip.dll").write_bytes(b"\x00MARKER\x00")

        opened = [
            {"clientFile": "//my_client/match.cpp", "type": "text"},
            {"clientFile": "//my_client/match.utf16", "type": "utf16"},
            {"clientFile": "//my_client/nomatch.txt", "type": "utf8"},
            {"clientFile": "//my_client/skip.dll", "type": "binary+l"},
        ]
        util, mock_p4util = self._make_util_with_mock_p4(opened)
        util.segment()

        mock_p4util.create_changelist.assert_called_once()
        mock_p4util.cmd_batch.assert_called_once()
        args, files, _prefix = mock_p4util.cmd_batch.call_args[0]
        self.assertEqual(args, ["reopen", "-c", "42"])
        self.assertEqual(len(files), 2)
        self.assertTrue(any(f.endswith("match.cpp") for f in files))
        self.assertTrue(any(f.endswith("match.utf16") for f in files))

    def test_segment_does_not_create_empty_cl_when_no_matches(self):
        (self.client_root / "nomatch.txt").write_text("nothing here\n", encoding="utf-8")
        opened = [{"clientFile": "//my_client/nomatch.txt", "type": "text"}]
        util, mock_p4util = self._make_util_with_mock_p4(opened)
        util.segment()

        mock_p4util.create_changelist.assert_not_called()
        mock_p4util.cmd_batch.assert_not_called()


class TestCLI(unittest.TestCase):
    def test_help_flag_supported(self):
        runner = CliRunner()
        for args in (["-h"], ["run", "-h"], ["clean", "-h"], ["segment", "-h"], ["config", "-h"]):
            result = runner.invoke(cli, args)
            self.assertEqual(result.exit_code, 0, msg=f"Failed for {args}: {result.output}")

    def test_clean_aborts_on_decline(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            dst_root = Path(tmpdir) / "dst"
            dst_root.mkdir()
            cfg = Path(tmpdir) / "config.toml"
            cfg.write_text(
                f'[source]\nroot = "src"\n\n'
                f'[destination]\np4port = "p:1666"\np4user = "u"\np4client = "c"\n'
                f'stream = "//S/Main"\nroot = "{dst_root.as_posix()}"\n',
                encoding="utf-8",
            )
            runner = CliRunner()
            result = runner.invoke(cli, ["clean", "-c", str(cfg)], input="n\n")
            self.assertEqual(result.exit_code, 0)
            self.assertTrue(dst_root.exists())


if __name__ == "__main__":
    unittest.main()
