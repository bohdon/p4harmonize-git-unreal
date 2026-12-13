#! python
"""
Util for syncing a git commit into perforce, purpose built for Unreal Engine.
"""

from __future__ import annotations

import fnmatch
import hashlib
import logging
import os.path
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import time
import tomllib
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Iterable
from xml.etree import ElementTree

import click
import git
from P4 import P4, P4Exception


class ColorFormatter(logging.Formatter):
    def __init__(self, fg: str | None = None, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.colors: dict[int, str | None] = {
            logging.NOTSET: None,
            logging.DEBUG: "bright_black",
            logging.INFO: fg,
            logging.WARNING: "yellow",
            logging.ERROR: "red",
            logging.CRITICAL: "red",
        }

    def format(self, record):
        message = super().format(record)
        fg = self.colors.get(record.levelno)
        return click.style(message, fg=fg) if fg else message


class ClickLogHandler(logging.Handler):
    def emit(self, record):
        click.echo(self.format(record), err=True)


def get_colored_log_handler(fg: str | None = None) -> logging.Handler:
    handler = ClickLogHandler()
    handler.setFormatter(ColorFormatter(fg, fmt="%(message)s"))
    return handler


logging.basicConfig(level=logging.DEBUG, format="%(message)s")

# colored loggers for general, source, destination, and success messages
LOG = logging.getLogger("main")
LOG.addHandler(get_colored_log_handler())
LOG.propagate = False
SRC_LOG = logging.getLogger("src")
SRC_LOG.addHandler(get_colored_log_handler("blue"))
SRC_LOG.propagate = False
DST_LOG = logging.getLogger("dst")
DST_LOG.addHandler(get_colored_log_handler("magenta"))
DST_LOG.propagate = False
SUCCESS_LOG = logging.getLogger("success")
SUCCESS_LOG.addHandler(get_colored_log_handler("green"))
SUCCESS_LOG.propagate = False

ALL_LOGGERS = (LOG, SRC_LOG, DST_LOG, SUCCESS_LOG)


def add_log_file(log_file: str) -> logging.FileHandler:
    """
    Attach a plain-text FileHandler to all application loggers.
    """
    log_path = Path(log_file)
    log_path.parent.mkdir(parents=True, exist_ok=True)
    handler = logging.FileHandler(log_path, mode="w", encoding="utf-8")
    handler.setFormatter(
        logging.Formatter("%(asctime)s [%(name)s] %(levelname)s: %(message)s", datefmt="%Y-%m-%d %H:%M:%S")
    )
    for logger in ALL_LOGGERS:
        logger.addHandler(handler)
    LOG.debug(f"Logging to file: {log_path.resolve().as_posix()}")
    return handler


MAX_CPU_COUNT = os.cpu_count() or 8


def _compile_ignore_patterns(patterns: list[str]) -> re.Pattern | None:
    if not patterns:
        return None
    flags = re.IGNORECASE if os.name == "nt" else 0
    return re.compile("|".join(fnmatch.translate(p) for p in patterns), flags)


def escape_p4_path(path: str) -> str:
    """
    Escape Perforce special/wildcard characters (%, @, #, *) in a file path.
    """
    return path.replace("%", "%25").replace("@", "%40").replace("#", "%23").replace("*", "%2A")


def unescape_p4_path(path: str) -> str:
    """
    Unescape Perforce special/wildcard characters (%40, %23, %2A, %25) in a file path.
    """
    return path.replace("%40", "@").replace("%23", "#").replace("%2A", "*").replace("%25", "%")


DIGEST_CHUNK_SIZE = 262144  # 256 KB


def _hash_text_stream(f, h, strip_bom: bool = False, chunk_size: int = DIGEST_CHUNK_SIZE):
    """
    Hash a binary file stream with CRLF -> LF normalization (and optional UTF-8 BOM stripping)
    using chunked reads so hashlib releases the GIL and avoids per-line Python overhead.
    """
    chunk = f.read(chunk_size)
    if not chunk:
        return

    is_eof = len(chunk) < chunk_size
    if strip_bom:
        chunk = chunk.removeprefix(b"\xef\xbb\xbf")
    if is_eof:
        h.update(chunk.replace(b"\r\n", b"\n"))
        return

    while True:
        next_chunk = f.read(chunk_size)
        if not next_chunk:
            h.update(chunk.replace(b"\r\n", b"\n"))
            return
        if chunk.endswith(b"\r") and next_chunk.startswith(b"\n"):
            h.update(chunk[:-1].replace(b"\r\n", b"\n"))
        else:
            h.update(chunk.replace(b"\r\n", b"\n"))
        chunk = next_chunk


def compute_digest(path: str, file_type: str) -> str:
    """
    Compute the MD5 digest of a file, knowing its expected type (e.g. from perforce).
    If the file type has changed, the digests will just mismatch and so perforce will handle
    actually comparing the difference, which is nbd.
    """
    # perforce stores/hashes all text files with LF line endings, convert any CRLF -> LF
    # also remove BOM from utf files if present, since p4 seems to also ignore them when hashing
    with open(path, "rb") as f:
        if "text" in file_type:
            h = hashlib.md5()
            _hash_text_stream(f, h, strip_bom=False)

        elif "utf8" in file_type or "unicode" in file_type:
            h = hashlib.md5()
            _hash_text_stream(f, h, strip_bom=True)

        elif "utf16" in file_type:
            # read in utf-16 to strip BOMs, p4 seems to always hash in utf-8...
            h = hashlib.md5()
            raw = f.read()
            try:
                data = raw.decode("utf-16").encode("utf-8").replace(b"\r\n", b"\n")
            except UnicodeDecodeError:
                # file type/encoding likely changed; hash raw bytes so p4 handles the diff
                data = raw
            h.update(data)

        else:
            # binary
            h = hashlib.file_digest(f, "md5")

    # p4 digests are all uppercase
    return h.hexdigest().upper()


class P4Util(object):
    """
    Helper to log and run (or dry-run) p4 commands.
    """

    @classmethod
    def from_config(cls, config: dict, dry_run=False, log: logging.Logger = LOG) -> P4Util:
        """
        Create a P4 connection from a config containing at least 'p4port', 'p4user', and 'p4client' keys
        """
        util = cls(dry_run=dry_run, log=log)
        util.p4.port = config["p4port"]
        util.p4.user = config["p4user"]
        util.p4.client = config["p4client"]
        util.connect()
        return util

    def __init__(self, dry_run=False, log: logging.Logger = LOG):
        self.p4 = P4()
        self.log = log
        self.dry_run = dry_run

    def get_dry_run_msg(self, always_run=False) -> str:
        return " (skipped for dry-run)" if self.dry_run and not always_run else ""

    def _connection_info(self) -> str:
        return f"port={self.p4.port}, user={self.p4.user}, client={self.p4.client}"

    def _handle_p4_error(self, exc: P4Exception):
        conn = self._connection_info()
        errors = getattr(exc, "errors", None) or [str(exc)]
        for err in errors:
            self.log.error(f"P4 error ({conn}): {str(err).strip()}")
        sys.exit(1)

    def connect(self):
        try:
            self.p4.connect()
        except P4Exception as e:
            self._handle_p4_error(e)
        self.p4.exception_level = P4.RAISE_ERRORS

        if not self.p4.connected():
            self.log.error(f"Failed to create P4 connection ({self._connection_info()})")
            sys.exit(1)

    def run(self, args, always_run=False) -> list | None:
        """
        Log and run a p4 command.
        """
        self.log.debug(f"p4 {' '.join(args)}{self.get_dry_run_msg(always_run)}")
        if not self.dry_run or always_run:
            try:
                result = self.p4.run(*args)
            except P4Exception as e:
                self._handle_p4_error(e)
        else:
            result = None
        for warning in self.p4.warnings:
            self.log.warning(warning)
        return result

    def cmd(self, args, always_run=False):
        args = ["p4", "-p", self.p4.port, "-c", self.p4.client, "-u", self.p4.user] + args
        self.log.debug(f"{subprocess.list2cmdline(args)}{self.get_dry_run_msg(always_run)}")
        if not self.dry_run or always_run:
            result = subprocess.run(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            if result.returncode != 0:
                err_msg = result.stderr.strip() or result.stdout.strip() or f"exit code {result.returncode}"
                self.log.error(f"P4 command failed ({self._connection_info()}): {err_msg}")
                sys.exit(result.returncode)
            if result.stderr:
                for line in result.stderr.strip().splitlines():
                    self.log.warning(line)
            return result
        return None

    def cmd_batch(self, args, files: Iterable[str], prefix: str, always_run=False):
        """
        Run p4 commandline, passing a list of files in by writing it to a temp file and using '-x <tmpfile>'.
        Used to bypass command line length limits for large amounts of files.
        """
        if not self.dry_run or always_run:
            with tempfile.NamedTemporaryFile(mode="w+", delete=True, delete_on_close=False, prefix=prefix) as tmp:
                tmp_path = tmp.name.replace("\\", "/")
                tmp.writelines([f"{f}\n" for f in files])
                tmp.flush()
                tmp.close()
                return self.cmd(["-x", tmp_path, *args])
        else:
            self.log.debug(f"p4 -x ... {subprocess.list2cmdline(args)}{self.get_dry_run_msg()}")
            return None

    def create_client(self, name: str, root: str, stream: str):
        self.log.info(f"Creating p4 client {name}")
        clients = self.run(["client", "-o", name], True)
        if clients is None:
            self.log.error(f"Failed to create p4 client spec for: {name}")
            sys.exit(1)
        client = clients[0]
        client._root = root
        client._stream = stream
        client["SubmitOptions"] = "leaveunchanged"
        self.log.debug(f"p4 client -i ... {self.get_dry_run_msg()}")
        if not self.dry_run:
            try:
                self.p4.save_client(client)
            except P4Exception as e:
                self._handle_p4_error(e)

    def create_changelist(self, description: str) -> str:
        """
        Create a new Perforce changelist and return the changelist number as a string ("0" for dry-run)
        """
        self.log.info(f"Creating changelist: {description}{self.get_dry_run_msg()}")
        if self.dry_run:
            return "0"

        try:
            change_spec = self.p4.fetch_change()
            change_spec["Description"] = description
            result = self.p4.save_change(change_spec)
        except P4Exception as e:
            self._handle_p4_error(e)

        # Result can be a list or string, parse out the changelist number
        out = " ".join([str(x) for x in result]) if isinstance(result, (list, tuple)) else str(result)
        m = re.search(r"Change\s*(\d+)", out)
        if not m:
            self.log.error(f"Failed to parse changelist id from p4 response: {out}")
            sys.exit(1)

        cl = m.group(1)
        self.log.info(f"Created changelist {cl}")
        return cl


class GitFile(object):
    def __init__(self, root: str, path: str, is_tracked=True):
        self.root = root
        self.relative_path = path
        self.full_path = os.path.join(self.root, self.relative_path)
        self.digest = None
        # is the file actually tracked in git? or some additional dependency synced from elsewhere
        self.is_tracked = is_tracked

    def __repr__(self):
        return f"<GitFile '{self.relative_path}'>"

    def __str__(self):
        return self.relative_path

    def compute_digest(self, file_type: str) -> str:
        if not self.digest:
            self.digest = compute_digest(self.full_path, file_type)
        return self.digest


class P4File(object):
    def __init__(self, fstat: dict, client_root: str, stream: str | None = None):
        try:
            self.depot_path: str = fstat["depotFile"]
            self.head_action: str = fstat["headAction"]
            self.head_type: str = fstat["headType"]
            self.head_change: str = fstat["headChange"]
            self.file_size: str = fstat["fileSize"]
            self.digest: str = fstat["digest"]
        except Exception as e:
            raise ValueError(f"Invalid fstat ({e}): {fstat}")

        # accept missing clientFile for dry-run, falling back to depotFile relative to stream
        client_path = fstat.get("clientFile")
        if client_path is not None:
            self.client_path: str = client_path
            # important that this is normalized, since it's used for comparison
            norm_path = client_path.replace("\\", "/")
            norm_root = client_root.replace("\\", "/").rstrip("/") + "/"
            if norm_path.startswith(norm_root) or (os.name == "nt" and norm_path.lower().startswith(norm_root.lower())):
                self.relative_path = norm_path[len(norm_root) :]
            else:
                self.relative_path = os.path.relpath(self.client_path, client_root).replace("\\", "/")
        else:
            self.client_path = ""
            stream_prefix = stream.rstrip("/") + "/" if stream else ""
            if stream_prefix and self.depot_path.startswith(stream_prefix):
                self.relative_path = unescape_p4_path(self.depot_path[len(stream_prefix) :])
            else:
                self.relative_path = ""

    def __repr__(self):
        return f"<P4File '{self.relative_path}'>"

    def __str__(self):
        return self.relative_path


class P4GitFileDiff(object):
    """
    Represents a diff between a source Git repo and destination P4 stream.

    GitFiles don't actually have to be tracked (there can be extras) but usually
    come from git ls-tree. Content-only differences are checked first by file size
    (for binary files only, since ascii line endings can affect this),
    then by computing a digest for the source files and comparing with p4's digest.

    The results are in the lists `src_only`, `dst_only`, `case_mismatch` and `changed`.
    """

    def __init__(self, src_files: list[GitFile], dst_files: list[P4File], compare_contents: bool = True):
        self.src_files = src_files
        self.dst_files = dst_files
        self.compare_contents = compare_contents

        self.src_only: list[GitFile] = []
        self.dst_only: list[P4File] = []
        self.case_mismatch: list[tuple[GitFile, P4File]] = []
        self.changed: list[tuple[GitFile, P4File]] = []

        self.compare()

    @staticmethod
    def _build_path_map(files, label: str, log: logging.Logger) -> dict:
        path_map = {}
        for f in files:
            key = f.relative_path.lower()
            if key and key in path_map and path_map[key].relative_path != f.relative_path:
                log.warning(
                    f"Case-insensitive path collision in {label}: "
                    f"'{path_map[key].relative_path}' vs '{f.relative_path}'"
                )
            path_map[key] = f
        return path_map

    def compare(self):
        start = time.perf_counter()
        LOG.debug(f"Comparing {len(self.src_files)} source files against {len(self.dst_files)} destination files...")
        src_map = self._build_path_map(self.src_files, "source", SRC_LOG)
        dst_map = self._build_path_map(self.dst_files, "destination", DST_LOG)
        src_paths = set(src_map.keys())
        dst_paths = set(dst_map.keys())

        # find exclusive paths
        self.src_only = [src_map[p] for p in src_paths - dst_paths]
        self.dst_only = [dst_map[p] for p in dst_paths - src_paths]

        # compare matching files: handle case mismatches up front (pure in-memory)
        to_hash: list[tuple[GitFile, P4File]] = []
        for p in src_paths & dst_paths:
            src, dst = src_map[p], dst_map[p]
            if src.relative_path != dst.relative_path:
                self.case_mismatch.append((src, dst))
                LOG.warning(f"Case-only change: {dst.relative_path} -> {src.relative_path}")
            else:
                to_hash.append((src, dst))

        total_matching = len(to_hash) + len(self.case_mismatch)
        LOG.debug(f"Comparing {total_matching} files with matching paths...")

        if to_hash and self.compare_contents:
            # Batch small files to cut ThreadPoolExecutor Future/lock overhead;
            # dispatch large files individually first (largest first) so a huge binary doesn't stall the tail.
            large_threshold = 16 * 1024 * 1024  # 16 MB
            batch_size = 500
            large_pairs: list[tuple[GitFile, P4File]] = []
            small_batches: list[list[tuple[GitFile, P4File]]] = []
            small_batch: list[tuple[GitFile, P4File]] = []
            for pair in to_hash:
                if int(pair[1].file_size) >= large_threshold:
                    large_pairs.append(pair)
                else:
                    small_batch.append(pair)
                    if len(small_batch) >= batch_size:
                        small_batches.append(small_batch)
                        small_batch = []
            if small_batch:
                small_batches.append(small_batch)

            large_pairs.sort(key=lambda pair: int(pair[1].file_size), reverse=True)
            batches = [[pair] for pair in large_pairs] + small_batches

            completed = len(self.case_mismatch)
            last_log = start
            progress_interval = 5.0
            with ThreadPoolExecutor(max_workers=MAX_CPU_COUNT) as executor:
                futures = [executor.submit(self.compare_batch, batch) for batch in batches]
                for fut in as_completed(futures):
                    batch_changed, batch_count = fut.result()
                    if batch_changed:
                        self.changed.extend(batch_changed)
                    completed += batch_count
                    now = time.perf_counter()
                    if now - last_log >= progress_interval and completed < total_matching:
                        pct = (completed / total_matching) * 100
                        LOG.debug(f"Comparing [{completed}/{total_matching}] ({pct:.1f}%)")
                        last_log = now

        end = time.perf_counter()
        LOG.debug(f"Finished comparison ({end - start:.1f}s)")

    @staticmethod
    def compare_batch(
        batch: list[tuple[GitFile, P4File]],
    ) -> tuple[list[tuple[GitFile, P4File]], int]:
        changed: list[tuple[GitFile, P4File]] = []
        for src, dst in batch:
            # quick check size (binary files only, since line endings can affect this)
            if "binary" in dst.head_type:
                size = os.stat(src.full_path).st_size
                if str(size) != dst.file_size:
                    changed.append((src, dst))
                    continue

            # compute and check digest
            src.compute_digest(dst.head_type)
            if src.digest != dst.digest:
                changed.append((src, dst))
        return changed, len(batch)

    def has_difference(self) -> bool:
        return bool(self.changed or self.src_only or self.dst_only or self.case_mismatch)

    def log_diff(self):
        SRC_LOG.info(f"Source only: {len(self.src_only)}")
        DST_LOG.info(f"Destination only: {len(self.dst_only)}")
        LOG.log(
            logging.WARNING if len(self.case_mismatch) > 0 else logging.INFO,
            f"Case-only change: {len(self.case_mismatch)}",
        )
        if self.compare_contents:
            LOG.info(f"Content Changed: {len(self.changed)}")
        else:
            LOG.info("Content Changed: (skipped for dry-run)")


def load_toml_config(file_path: str) -> dict:
    with open(file_path, "rb") as fp:
        return tomllib.load(fp)


class P4HarmonizeGit(object):
    # the default set of source files to ignore, as fnmatch patterns against relative paths
    default_src_ignore = []

    # the default set of destination files to ignore (to not delete them), as fnmatch patterns against relative paths
    default_dst_ignore = []

    default_cl_description = "P4 Harmonize {git_desc}"

    def __init__(self, config_file: str, dry_run=False):
        self.config = load_toml_config(config_file)
        self.src_ignore = self.config["source"].get("ignore", self.default_src_ignore)
        self.dst_ignore = self.config["destination"].get("ignore", self.default_dst_ignore)
        self._src_ignore_re = _compile_ignore_patterns(self.src_ignore)
        self._dst_ignore_re = _compile_ignore_patterns(self.dst_ignore)
        self._p4util = None
        self.p4_info = None
        self.dry_run = dry_run

    @property
    def p4util(self) -> P4Util:
        self.ensure_p4_connection()
        return self._p4util

    def ensure_p4_connection(self):
        if self._p4util is None:
            self._p4util = P4Util.from_config(self.config["destination"], dry_run=self.dry_run, log=DST_LOG)
            # also gather p4 info for case-sensitive checks
            self.p4_info = self._p4util.run(["info"], always_run=True)[0]

    def is_p4_case_sensitive(self) -> bool:
        self.ensure_p4_connection()
        if self.p4_info is not None:
            return self.p4_info.get("caseHandling") != "insensitive"
        return False

    def list_git_files(self) -> list[GitFile]:
        git_dir = self.config["source"]["root"]
        g = git.cmd.Git(git_dir)
        output = g.ls_tree(["-r", "-z", "--name-only", "HEAD"])
        paths = [p for p in output.split("\0") if p]
        return [GitFile(git_dir, p) for p in paths]

    def git_describe(self) -> str:
        git_dir = self.config["source"]["root"]
        g = git.cmd.Git(git_dir)
        return g.describe(["--tags", "--long", "--always"])

    def get_dirty_git_files(self) -> list[str]:
        git_dir = self.config["source"]["root"]
        g = git.cmd.Git(git_dir)
        output = g.status(["--porcelain", "--untracked-files=no"])
        return [line for line in output.splitlines() if line.strip()]

    def ensure_git_repo_clean(self):
        dirty_files = self.get_dirty_git_files()
        if dirty_files:
            SRC_LOG.error(f"Source git repo has {len(dirty_files)} modified/staged tracked file(s):")
            for line in dirty_files[:10]:
                SRC_LOG.error(f"  {line}")
            if len(dirty_files) > 10:
                SRC_LOG.error(f"  ... and {len(dirty_files) - 10} more")
            SRC_LOG.error("Run git checkout or commit these changes before running harmonize")
            sys.exit(1)

    def get_latest_dst_change(self) -> dict | None:
        p4_stream = self.config["destination"]["stream"]
        changes = self.p4util.run(["changes", "-m", "1", "-s", "submitted", "-l", f"{p4_stream}/..."], always_run=True)
        return changes[0] if changes else None

    def get_cl_description(self, git_desc: str) -> str:
        template = self.config["destination"].get("cl_description", self.default_cl_description)
        try:
            return template.format(git_desc=git_desc, stream=self.config["destination"]["stream"])
        except (KeyError, ValueError) as e:
            DST_LOG.error(f"Invalid destination cl_description template {template!r}: {e}")
            sys.exit(1)

    def list_p4_files(self, depot_path: str) -> list[P4File]:
        args = [
            "fstat",
            "-T depotFile,clientFile,headAction,headChange,headType,fileSize,digest",
            "-Ol",
            "-F",
            "^headAction=delete & ^headAction=move/delete & ^headAction=purge & ^headAction=archive",
            depot_path,
        ]
        fstats = self.p4util.run(args, True)

        if fstats is None:
            DST_LOG.error("Failed to get fstat results from Perforce")
            return []

        len_before_ignore = len(fstats)
        ignore_actions = ("delete", "move/delete", "purge", "archive")
        fstats[:] = [f for f in fstats if f["headAction"] not in ignore_actions]
        len_after_ignore = len(fstats)
        if len_before_ignore != len_after_ignore:
            DST_LOG.debug(
                f"Ignoring {len_before_ignore - len_after_ignore} files that were deleted, purged, or archived"
            )

        if not self.dry_run:
            if fstats and "clientFile" not in fstats[0]:
                DST_LOG.error("Failed to get 'clientFile' from fstat, make sure destination client exists")
                sys.exit(1)

        client_root = self.config["destination"]["root"]
        stream = self.config["destination"]["stream"]
        return [P4File(fstat, client_root, stream=stream) for fstat in fstats]

    def ensure_dst_p4_client_doesnt_exist(self):
        client_name = self.config["destination"]["p4client"]
        existing_client = self.p4util.run(["clients", "-e", client_name], always_run=True)
        if existing_client:
            DST_LOG.error(f"Destination p4 client already exists: {client_name}, run clean first or delete it manually")
            sys.exit(1)

    def create_dest_p4_client(self):
        dest_config = self.config["destination"]
        self.p4util.create_client(dest_config["p4client"], dest_config["root"], dest_config["stream"])

    def delete_p4_client(self, p4client: str):
        clients = self.p4util.run(["clients", "-e", p4client], always_run=True)
        if not clients:
            DST_LOG.info(f"Client not found: {p4client}")
            return
        else:
            DST_LOG.info(f"Deleting client: {p4client}")

        self.p4util.run(["client", "-df", p4client])

    def should_ignore_src(self, src: GitFile):
        return bool(self._src_ignore_re and self._src_ignore_re.match(src.relative_path))

    def should_ignore_dst(self, dst: P4File):
        return bool(self._dst_ignore_re and self._dst_ignore_re.match(dst.relative_path))

    def get_src_files(self) -> list[GitFile]:
        src_files = self.list_git_files()
        SRC_LOG.info(f"Found {len(src_files)} source files from git ls-tree")
        return src_files

    def get_dst_files(self) -> list[P4File]:
        p4_stream = self.config["destination"]["stream"]
        dst_files = self.list_p4_files(f"{p4_stream}/...")
        DST_LOG.info(f"Found {len(dst_files)} tracked files in the destination: {p4_stream}")
        return dst_files

    def get_diff(self) -> P4GitFileDiff:
        SRC_LOG.info(f"Finding files in source ({self.config['source']['root']})...")
        src_files = self.get_src_files()
        src_files = [src for src in src_files if not self.should_ignore_src(src)]
        SRC_LOG.info(f"Found {len(src_files)} total source files (after ignores)")

        # list files from dest depot
        DST_LOG.info(f"Finding files in destination ({self.config['destination']['stream']})...")
        dst_files = self.get_dst_files()
        dst_files = [dst for dst in dst_files if not self.should_ignore_dst(dst)]
        DST_LOG.info(f"Found {len(dst_files)} total destination files (after ignores)")

        # calculate the actual difference (src only, dst only, changed, etc.)
        return P4GitFileDiff(src_files, dst_files, compare_contents=not self.dry_run)

    def run_validate(self):
        """
        Perform some initial checks to make sure we can run successfully.
        """
        self.ensure_dst_p4_client_doesnt_exist()

        dest_root = self.config["destination"]["root"]
        if os.path.isdir(dest_root) and os.listdir(dest_root):
            DST_LOG.error(f"Destination root must be empty: {dest_root}")
            sys.exit(1)

        self.ensure_git_repo_clean()

    def pre_run(self):
        pass

    def post_run(self, diff: P4GitFileDiff):
        pass

    def run(self):
        start = time.perf_counter()
        self.run_validate()

        git_desc = self.git_describe()
        cl_desc = self.get_cl_description(git_desc)
        LOG.info(f"Harmonizing {self.config['source']['root']} ({git_desc}) -> {self.config['destination']['stream']}")

        self.pre_run()

        # create destination workspace, must be done first so we can get clientFile
        # paths from p4 fstat (to match relative paths from src -> dst)
        self.create_dest_p4_client()

        diff = self.get_diff()
        diff.log_diff()

        if not diff.has_difference():
            SUCCESS_LOG.info("All files in source and destination already match")
            self.post_run(diff)
            return

        # slam files to head revision without syncing anything
        p4_stream = self.config["destination"]["stream"]
        self.p4util.run(["flush", f"{p4_stream}/..."])

        # copy files to dest
        files_to_add = [src for src in diff.src_only]
        files_to_edit = [src for src, dst in diff.changed]
        files_to_copy = files_to_add + files_to_edit

        DST_LOG.info(f"Copying {len(files_to_copy)} files to destination workspace...")
        if not self.dry_run and files_to_copy:
            start_time = time.perf_counter()

            dst_root = self.config["destination"]["root"].replace("\\", "/").rstrip("/")
            copy_pairs = [(src.full_path, f"{dst_root}/{src.relative_path}") for src in files_to_copy]

            # make unique parent directories up-front
            for d in {os.path.dirname(dst_path) for _, dst_path in copy_pairs}:
                os.makedirs(d, exist_ok=True)

            batch_size = 200
            copy_batches = [copy_pairs[i : i + batch_size] for i in range(0, len(copy_pairs), batch_size)]
            total_copy = len(copy_pairs)
            copied = 0
            progress_interval = 5.0
            last_log_time = start_time

            with ThreadPoolExecutor(max_workers=MAX_CPU_COUNT) as executor:
                futures = [executor.submit(self._copy_batch, batch) for batch in copy_batches]
                for fut in as_completed(futures):
                    copied += fut.result()
                    now = time.perf_counter()
                    if now - last_log_time >= progress_interval and copied < total_copy:
                        pct = (copied / total_copy) * 100
                        DST_LOG.debug(f"Copying [{copied}/{total_copy}] ({pct:.1f}%)")
                        last_log_time = now

            DST_LOG.debug(f"Finished copying ({time.perf_counter() - start_time:.1f}s)")

        # mark files for delete (`dst_only`, as well as `case_mismatch` on a case-insensitive server)
        files_to_delete = {dst.client_path for dst in diff.dst_only}

        if not (files_to_add or files_to_edit or files_to_delete or diff.case_mismatch):
            LOG.info("No changes to stage in Perforce")
            return

        # Create a changelist now
        change_id = self.p4util.create_changelist(cl_desc)

        if diff.case_mismatch:
            if self.is_p4_case_sensitive():
                # check out, move in metadata (-k since workspace was flushed without syncing),
                # and copy the source file so both casing and any content changes are staged
                for src, dst in diff.case_mismatch:
                    src_escaped = escape_p4_path(dst.client_path)
                    dst_escaped = escape_p4_path(self.get_dst_path(src))
                    self.p4util.run(["edit", "-k", "-c", change_id, src_escaped])
                    self.p4util.run(["move", "-k", "-c", change_id, src_escaped, dst_escaped])
                    self.copy_file_to_dst(src)
            else:
                # mark case mismatches for delete, and require a re-run of this tool
                DST_LOG.warning(
                    "Found files differing in case only, but the p4 server is case insensitive, "
                    "and can't update the case in one submit. The mismatching files will be staged for delete. "
                    "After submitting, re-run this tool to add back the deleted files with the correct case. "
                    "See https://portal.perforce.com/s/article/3448 for more details."
                )
                files_to_delete.update({dst.client_path for src, dst in diff.case_mismatch})

        if files_to_delete:
            paths = [escape_p4_path(p) for p in files_to_delete]
            self.p4util.cmd_batch(["delete", "-c", change_id], paths, "p4harmonize_git_delete_")

        # check out files
        if files_to_add:
            paths = [self.get_dst_path(f) for f in files_to_add]
            self.p4util.cmd_batch(["add", "-f", "-c", change_id], paths, "p4harmonize_git_add_")
        if files_to_edit:
            paths = [escape_p4_path(self.get_dst_path(f)) for f in files_to_edit]
            self.p4util.cmd_batch(["edit", "-c", change_id], paths, "p4harmonize_git_edit_")

        self.post_run(diff)

        end = time.perf_counter()
        minutes, secs = divmod(end - start, 60)
        SUCCESS_LOG.info(f"Finished ({int(minutes)}m {secs:.1f}s)")
        SUCCESS_LOG.info("Any changes are staged in p4, review and submit when ready.")

    def get_dst_path(self, src: GitFile) -> str:
        return os.path.join(self.config["destination"]["root"], src.relative_path).replace("\\", "/")

    @staticmethod
    def _copy_batch(pairs: list[tuple[str, str]]) -> int:
        for src_path, dst_path in pairs:
            shutil.copyfile(src_path, dst_path, follow_symlinks=False)
        return len(pairs)

    def copy_file_to_dst(self, src: GitFile):
        dst_path = self.get_dst_path(src)
        if not self.dry_run:
            os.makedirs(os.path.dirname(dst_path), exist_ok=True)
            shutil.copyfile(src.full_path, dst_path, follow_symlinks=False)

    def clean(self):
        """
        Clean up destination workspace and files.
        """
        p4client = self.config["destination"]["p4client"]
        self.delete_p4_client(p4client)

        dest_root = self.config["destination"]["root"]
        if os.path.isdir(dest_root):
            DST_LOG.info(f"Deleting destination root: {dest_root}")
            if not self.dry_run:
                start = time.perf_counter()

                def on_rm_error(func, path, exc):
                    if isinstance(exc, PermissionError):
                        os.chmod(path, stat.S_IWRITE)
                        func(path)
                    else:
                        raise exc

                shutil.rmtree(dest_root, onexc=on_rm_error)
                DST_LOG.debug(f"Deleted destination root ({time.perf_counter() - start:.1f}s)")
        else:
            DST_LOG.info(f"Destination root not found: {dest_root}")


class P4SegmentUtil(object):
    """
    Util for moving files to separate changelists based on text file regex search.
    """

    default_cl_description = "P4 Harmonize Segment re:{pattern}"

    def __init__(self, config_file: str, dry_run=False):
        self.config = load_toml_config(config_file)
        self._p4util = None
        self.dry_run = dry_run

    def get_cl_description(self, pattern: str) -> str:
        template = self.config["segment"].get("cl_description", self.default_cl_description)
        try:
            return template.format(pattern=pattern)
        except (KeyError, ValueError) as e:
            DST_LOG.error(f"Invalid segment cl_description template {template!r}: {e}")
            sys.exit(1)

    @property
    def p4util(self) -> P4Util:
        self.ensure_p4_connection()
        return self._p4util

    def ensure_p4_connection(self):
        if self._p4util is None:
            self._p4util = P4Util.from_config(self.config["segment"], dry_run=self.dry_run, log=DST_LOG)

    def segment(self, pattern: str = None):
        """
        Moves all files with the config["pattern"] to a different cl for resolving changes.

        Looks at all opened files on the client in config["segment"]["p4client"] and moves
        those whose contents contain a match for config["segment"]["pattern"] to a new changelist.
        """
        segment_cfg = self.config["segment"]

        if pattern is not None:
            DST_LOG.info(f"Using pattern: {pattern!r}")
        elif config_pattern := self.config["segment"].get("pattern"):
            DST_LOG.info(f"No pattern given, using pattern from config: {config_pattern!r}")
            pattern = config_pattern
        else:
            DST_LOG.error("No pattern given, and none in config['segment']['pattern']")
            sys.exit(1)

        try:
            regex = re.compile(pattern)
        except re.error as entry:
            DST_LOG.error(f"Invalid segment pattern '{pattern}': {entry}")
            return

        # p4 opened lists files opened in the current client.
        opened = self.p4util.run(["opened"], True) or []

        # Normalize opened entries: p4 returns dicts with 'clientFile' for tagged output
        text_types = ("text", "utf8", "utf16", "unicode")
        text_entries = []
        for entry in opened:
            if isinstance(entry, dict) and "clientFile" in entry:
                file_type = entry.get("type")
                if not file_type or not any(t in file_type for t in text_types):
                    continue
                text_entries.append(entry)
            elif isinstance(entry, str):
                # untagged output is harder to parse; for safety skip it
                DST_LOG.debug(f"Skipping untagged opened entry: {entry}")

        if not text_entries:
            DST_LOG.info(f"No opened text files found on segment client to inspect ({self.p4util.p4.client})")
            return

        # get client root
        client_info = self.p4util.run(["client", "-o"], True)
        client_root: str = client_info[0]["Root"]
        if not os.path.isdir(client_root):
            DST_LOG.error(f"Client root doesn't exist: {client_root}")
            return

        DST_LOG.info(f"Searching {len(text_entries)} opened files...")

        # Gather files whose contents match the pattern
        matches = []
        for entry in text_entries:
            client_path = unescape_p4_path(
                entry.get("clientFile").replace(f"//{segment_cfg['p4client']}/", f"{client_root}/")
            )
            if not client_path or not os.path.exists(client_path):
                continue

            # Prefer reading the workspace file if available, else skip.
            file_type = entry.get("type", "")
            encoding = "utf-16" if "utf16" in file_type else "utf-8"
            try:
                with open(client_path, "rb") as fh:
                    content = fh.read().decode(encoding, errors="ignore")
            except OSError:
                DST_LOG.debug(f"Unable to read content for opened file: {client_path}")
                continue

            if regex.search(content):
                matches.append(escape_p4_path(client_path))

        if not matches:
            DST_LOG.info("No opened files matched segment pattern; nothing to move")
            return

        # create a changelist for the pattern and move matched files
        change_id = self.p4util.create_changelist(self.get_cl_description(pattern))
        self.p4util.cmd_batch(["reopen", "-c", change_id], matches, "p4harmonize_git_reopen_")

        SUCCESS_LOG.info(
            f"Found {len(matches)} opened files matching pattern {pattern}; moved to changelist {change_id}"
        )


class P4HarmonizeGitUnreal(P4HarmonizeGit):
    git_dependencies_path = "Engine/Binaries/DotNET/GitDependencies/win-x64/GitDependencies.exe"
    ue_dependencies_path = ".uedependencies"

    # if not specified in the config, the default set of files
    # to ignore, specific to GitHub UnrealEngine
    default_src_ignore = [
        ".gitattributes",
        ".gitignore",
        ".tgitconfig",
        "LICENSE.md",
        "PULL_REQUEST_TEMPLATE.md",
        "README.md",
        "SECURITY.md",
        "Setup.bat",
        "Setup.command",
        "Setup.sh",
        ".DS_Store",
        "*/.DS_Store",
    ]

    default_dst_ignore = [
        ".p4ignore.txt",
        "RunUAT.bat",
        "RunUAT.sh",
        "RunUBT.bat",
        "RunUBT.sh",
        "vs-chromium-project.txt",
    ]

    def pre_run(self):
        """
        Update Unreal Git dependencies.
        """
        super().pre_run()
        self.update_ue_dependencies()

    def get_src_files(self):
        src_files = super().get_src_files()
        dep_files = self.get_ue_dependencies()
        SRC_LOG.info(f"Found {len(dep_files)} source files from {self.ue_dependencies_path}")
        src_files.extend(dep_files)
        return src_files

    def update_ue_dependencies(self):
        """
        Run GitDependencies.exe for an UnrealEngine repo.
        """
        src_root = self.config["source"]["root"]
        git_deps_exe = os.path.join(src_root, self.git_dependencies_path)
        if not os.path.isfile(git_deps_exe):
            SRC_LOG.error(f"GitDependencies.exe not found: {git_deps_exe}")
            sys.exit(1)

        args = [git_deps_exe]
        dry_run_msg = " (skipped for dry-run)" if self.dry_run else ""
        SRC_LOG.info(f"Running {subprocess.list2cmdline(args)}{dry_run_msg}")
        if self.dry_run:
            return None

        result = subprocess.run(args, cwd=src_root)
        if result.returncode != 0:
            SRC_LOG.error(f"GitDependencies.exe failed with exit code {result.returncode}")
            sys.exit(result.returncode)
        return result

    def get_ue_dependencies(self) -> list[GitFile]:
        """
        Return a list of all additional dependency file paths that were downloaded by GitDependencies.exe
        """
        src_root = self.config["source"]["root"]
        deps_file_path = os.path.join(self.config["source"]["root"], self.ue_dependencies_path)
        if not os.path.isfile(deps_file_path):
            SRC_LOG.error(f"{deps_file_path} doesn't exist, run Setup.Bat or GitDependencies.exe first")
            sys.exit(1)

        tree = ElementTree.parse(deps_file_path)
        root = tree.getroot()
        paths = []
        for f in root.findall(".//File"):
            name = f.get("Name")
            if not name:
                SRC_LOG.error(f"Invalid dependency entry in {self.ue_dependencies_path}: {ElementTree.tostring(f)}")
                continue
            paths.append(GitFile(src_root, name, False))
        return paths


def confirm_operation(
    details: list[tuple[str, str] | tuple[str, str, logging.Logger]],
    prompt: str = "Continue?",
    default: bool = True,
    yes: bool = False,
    dry_run: bool = False,
):
    """
    Print a summary of important config values and ask for confirmation
    unless skipped via --yes or --dry-run.
    """
    for item in details:
        if len(item) == 3:
            label, value, log = item
        else:
            label, value = item
            log = LOG
        log.info(f"{label}: {value}")
    click.echo("")
    if not yes and not dry_run:
        if not click.confirm(prompt, default=default):
            LOG.info("Aborted.")
            sys.exit(0)


@click.group(context_settings={"help_option_names": ["-h", "--help"]})
def cli():
    """
    A tool for mirroring a git branch's latest commit to perforce.
    Purpose built for syncing GitHub UnrealEngine releases to a local p4 server.
    """
    pass


@cli.command(name="config")
@click.option("-c", "config_file", default="config.toml")
def _config(config_file: str):
    """
    Show the contents of the config file and exit.
    """
    LOG.info(f"Config file: {Path(config_file).resolve().as_posix()}\n")
    with open(config_file, "r") as fp:
        LOG.info(fp.read())


@cli.command()
@click.option("-c", "config_file", default="config.toml")
@click.option("-n", "dry_run", is_flag=True)
@click.option("-y", "--yes", is_flag=True, help="Skip confirmation prompt.")
@click.option("-l", "--log", "log_file", default=None, help="Write log output to a file.")
def run(config_file: str, dry_run=False, yes=False, log_file: str | None = None):
    """
    Run the harmonize tool to stage all differences in files between
    the git HEAD commit (source) and a perforce stream (destination).
    """
    if log_file:
        add_log_file(log_file)

    # peek at the config to see if this is for UnrealEngine
    config = load_toml_config(config_file)
    is_unreal = config["source"].get("is_unreal", False)

    harmonize_cls = P4HarmonizeGitUnreal if is_unreal else P4HarmonizeGit
    p4h = harmonize_cls(config_file, dry_run=dry_run)

    git_desc = p4h.git_describe()
    latest_change = p4h.get_latest_dst_change()
    if latest_change:
        desc_lines = latest_change.get("desc", "").strip().splitlines()
        desc_summary = desc_lines[0] if desc_lines else "<no description>"
        latest_cl_str = f"CL {latest_change['change']} {desc_summary}"
    else:
        latest_cl_str = "<none>"

    dst = config["destination"]
    confirm_operation(
        [
            ("Config", Path(config_file).resolve().as_posix()),
            ("Source", f"{Path(config['source']['root']).as_posix()} (unreal={is_unreal})", SRC_LOG),
            ("Source Commit", git_desc, SRC_LOG),
            (
                "Dest",
                f"{Path(dst['root']).as_posix()} ({dst['stream']}, {dst['p4user']}@{dst['p4port']}, {dst['p4client']})",
                DST_LOG,
            ),
            ("Dest Latest", latest_cl_str, DST_LOG),
        ],
        prompt="Run harmonize with these settings?",
        default=True,
        yes=yes,
        dry_run=dry_run,
    )

    p4h.run()

    if dry_run:
        LOG.info("This was a dry-run.")


@cli.command()
@click.option("-c", "config_file", default="config.toml")
@click.option("-n", "dry_run", is_flag=True)
@click.option("-y", "--yes", is_flag=True, help="skip confirmation prompts")
@click.option("-l", "--log", "log_file", default=None, help="Write log output to a file.")
def clean(config_file: str, dry_run=False, yes=False, log_file: str | None = None):
    """
    Cleanup destination workspaces and files that were auto generated during the last run.
    """
    if log_file:
        add_log_file(log_file)

    p4h = P4HarmonizeGit(config_file, dry_run=dry_run)
    dst = p4h.config["destination"]
    confirm_operation(
        [
            ("Config", Path(config_file).resolve().as_posix()),
            ("P4 Server", f"{dst['p4user']}@{dst['p4port']}", DST_LOG),
            ("P4 Client (to delete)", dst["p4client"], DST_LOG),
            ("Dest Root (to delete)", Path(dst["root"]).as_posix(), DST_LOG),
        ],
        prompt="Delete this P4 client and destination directory?",
        default=False,
        yes=yes,
        dry_run=dry_run,
    )

    p4h.clean()

    if dry_run:
        LOG.info("This was a dry-run.")


@cli.command()
@click.option("-c", "config_file", default="config.toml")
@click.option("-n", "dry_run", is_flag=True)
@click.option("-y", "--yes", is_flag=True, help="Skip confirmation prompt.")
@click.option("-l", "--log", "log_file", default=None, help="Write log output to a file.")
@click.argument("pattern", required=False)
def segment(config_file: str, pattern: str, dry_run=False, yes=False, log_file: str | None = None):
    """
    Move files to a new changelist by searching for a regex pattern.
    """
    if log_file:
        add_log_file(log_file)

    p4h = P4SegmentUtil(config_file, dry_run=dry_run)
    seg = p4h.config["segment"]
    effective_pattern = pattern if pattern is not None else seg.get("pattern", "<none>")
    confirm_operation(
        [
            ("Config", Path(config_file).resolve().as_posix()),
            ("P4 Server", f"{seg['p4user']}@{seg['p4port']}", DST_LOG),
            ("P4 Client", seg["p4client"], DST_LOG),
            ("Pattern", repr(effective_pattern)),
        ],
        prompt="Segment opened files with these settings?",
        default=True,
        yes=yes,
        dry_run=dry_run,
    )

    p4h.segment(pattern)


if __name__ == "__main__":
    cli()
