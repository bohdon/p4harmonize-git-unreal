import hashlib
import logging
import os
import stat
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

from click.testing import CliRunner
from P4 import P4Exception

from p4harmonize_git_ue import (
    GitFile,
    P4File,
    P4GitFileDiff,
    P4HarmonizeGit,
    P4HarmonizeGitUnreal,
    P4Util,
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

    def test_text_chunk_boundary_crlf_and_bom(self):
        from p4harmonize_git_ue import DIGEST_CHUNK_SIZE

        # \r\n split across chunk boundary, \r\r\n across boundary, standalone \r across boundary
        payload = (
            b"a" * (DIGEST_CHUNK_SIZE - 1)
            + b"\r\n"
            + b"b" * (DIGEST_CHUNK_SIZE - 3)
            + b"\r\r\n"
            + b"c" * (DIGEST_CHUNK_SIZE - 2)
            + b"\rx\r\n"
        )
        p = self.root / "large.txt"
        p.write_bytes(payload)
        self.assertEqual(compute_digest(str(p), "text"), _md5_upper(payload.replace(b"\r\n", b"\n")))

        # UTF-8 BOM on a file slightly larger than one chunk (must not stop early after stripping BOM)
        utf8_payload = b"\xef\xbb\xbf" + b"x" * DIGEST_CHUNK_SIZE + b"\r\ntail\r\n"
        p_utf8 = self.root / "large.utf8"
        p_utf8.write_bytes(utf8_payload)
        expected = _md5_upper(utf8_payload.removeprefix(b"\xef\xbb\xbf").replace(b"\r\n", b"\n"))
        self.assertEqual(compute_digest(str(p_utf8), "utf8"), expected)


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

    def test_binary_size_mismatch_skips_digest(self):
        src = self._write_src("asset.bin", b"\x00\x01\x02\x03\x04")
        dst = _make_p4_file(str(self.dst_root), "asset.bin", b"\x00\x01", "binary")
        diff = P4GitFileDiff([src], [dst])
        self.assertEqual([s.relative_path for s, _ in diff.changed], ["asset.bin"])
        self.assertIsNone(src.digest)

    def test_has_difference_true_for_case_mismatch_only(self):
        src = self._write_src("Foo.txt", b"same")
        dst = _make_p4_file(str(self.dst_root), "foo.txt", b"same", "text")
        diff = P4GitFileDiff([src], [dst])

        self.assertEqual(len(diff.case_mismatch), 1)
        self.assertEqual(len(diff.changed), 0)
        self.assertEqual(len(diff.src_only), 0)
        self.assertEqual(len(diff.dst_only), 0)
        self.assertTrue(diff.has_difference())

    def test_case_collision_logs_warning(self):
        f1 = GitFile(str(self.src_root), "Dir/File.txt")
        f2 = GitFile(str(self.src_root), "dir/file.txt")
        with self.assertLogs("src", level="WARNING") as cm:
            P4GitFileDiff._build_path_map([f1, f2], "source", logging.getLogger("src"))
        self.assertTrue(any("Case-insensitive path collision" in msg for msg in cm.output))

    def test_dry_run_path_only_diff_without_client_file(self):
        src_same = self._write_src("icons/Icon@2x.png", b"new bytes")
        src_added = self._write_src("added.txt", b"new")
        src_cased = self._write_src("Dir/File.txt", b"abc")

        def make_dry_p4(depot_rel: str) -> P4File:
            return P4File(
                {
                    "depotFile": f"//UE5/Main/{depot_rel}",
                    "headAction": "add",
                    "headType": "binary",
                    "headChange": "1",
                    "fileSize": "1",
                    "digest": "00",
                },
                str(self.dst_root),
                stream="//UE5/Main",
            )

        dst_files = [
            make_dry_p4("icons/Icon%402x.png"),
            make_dry_p4("deleted.txt"),
            make_dry_p4("dir/file.txt"),
        ]

        diff = P4GitFileDiff([src_same, src_added, src_cased], dst_files, compare_contents=False)
        self.assertEqual([f.relative_path for f in diff.src_only], ["added.txt"])
        self.assertEqual([f.relative_path for f in diff.dst_only], ["deleted.txt"])
        self.assertEqual([s.relative_path for s, _ in diff.case_mismatch], ["Dir/File.txt"])
        self.assertEqual(diff.changed, [])
        self.assertIsNone(src_same.digest)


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


class TestHelpersAndErrors(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.root = Path(self.tmpdir.name)
        self.dst_root = self.root / "dst"
        self.dst_root.mkdir()
        self.cfg_path = self.root / "config.toml"
        self.cfg_path.write_text(
            f'[source]\nroot = "{self.root.as_posix()}"\nis_unreal = true\n\n'
            f'[destination]\np4port = "p:1666"\np4user = "u"\np4client = "c"\n'
            f'stream = "//S/Main"\nroot = "{self.dst_root.as_posix()}"\n',
            encoding="utf-8",
        )

    def tearDown(self):
        self.tmpdir.cleanup()

    def test_list_git_files_handles_nul_delimited_special_and_unicode_paths(self):
        p4h = P4HarmonizeGit(str(self.cfg_path))
        fake_git = MagicMock()
        fake_git.ls_tree.return_value = "plain.txt\0Assets/Café/über file.txt\0"
        with patch("p4harmonize_git_ue.git.cmd.Git", return_value=fake_git):
            files = p4h.list_git_files()
        self.assertEqual([f.relative_path for f in files], ["plain.txt", "Assets/Café/über file.txt"])

        fake_git.ls_tree.return_value = ""
        with patch("p4harmonize_git_ue.git.cmd.Git", return_value=fake_git):
            self.assertEqual(p4h.list_git_files(), [])

    def test_get_ue_dependencies_parses_xml_and_skips_invalid_entries(self):
        (self.root / ".uedependencies").write_text(
            "<WorkingManifest><Files>"
            '<File Name="Engine/Binaries/foo.dll" Hash="abc" />'
            "<File />"
            '<File Name="Engine/Content/bar.uasset" Hash="def" />'
            "</Files></WorkingManifest>",
            encoding="utf-8",
        )
        p4h = P4HarmonizeGitUnreal(str(self.cfg_path))
        with self.assertLogs("src", level="ERROR"):
            deps = p4h.get_ue_dependencies()
        self.assertEqual([d.relative_path for d in deps], ["Engine/Binaries/foo.dll", "Engine/Content/bar.uasset"])
        self.assertTrue(all(not d.is_tracked for d in deps))

    def test_run_validate_rejects_non_empty_dest_root(self):
        (self.dst_root / "leftover.txt").write_text("oops", encoding="utf-8")
        p4h = P4HarmonizeGit(str(self.cfg_path))
        p4h._p4util = MagicMock()
        p4h._p4util.run.return_value = []
        with self.assertRaises(SystemExit) as cm:
            p4h.run_validate()
        self.assertEqual(cm.exception.code, 1)

    def test_run_validate_rejects_existing_p4_client(self):
        p4h = P4HarmonizeGit(str(self.cfg_path))
        p4h._p4util = MagicMock()
        p4h._p4util.run.return_value = [{"client": "c"}]
        with self.assertRaises(SystemExit) as cm:
            p4h.run_validate()
        self.assertEqual(cm.exception.code, 1)

    def test_p4util_run_catches_p4exception_with_connection_info(self):
        util = P4Util(dry_run=False, log=logging.getLogger("dst"))
        util.p4 = MagicMock()
        util.p4.port = "p4server:1666"
        util.p4.user = "testuser"
        util.p4.client = "my_client"
        util.p4.run.side_effect = P4Exception("Your session has expired, please login again")

        with self.assertLogs("dst", level="ERROR") as cm:
            with self.assertRaises(SystemExit) as exc:
                util.run(["clients", "-e", "my_client"], always_run=True)

        self.assertEqual(exc.exception.code, 1)
        self.assertTrue(any("port=p4server:1666" in msg and "session has expired" in msg for msg in cm.output))

    def test_p4util_cmd_exits_on_nonzero_returncode(self):
        util = P4Util(dry_run=False, log=logging.getLogger("dst"))
        util.p4 = MagicMock()
        util.p4.port = "p4server:1666"
        util.p4.user = "testuser"
        util.p4.client = "my_client"

        failed = MagicMock(returncode=1, stdout="", stderr="Access for user 'testuser' has not been enabled")
        with patch("p4harmonize_git_ue.subprocess.run", return_value=failed):
            with self.assertLogs("dst", level="ERROR") as cm:
                with self.assertRaises(SystemExit) as exc:
                    util.cmd(["add", "foo.txt"])

        self.assertEqual(exc.exception.code, 1)
        self.assertTrue(any("port=p4server:1666" in msg for msg in cm.output))


class TestCLI(unittest.TestCase):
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
