# P4 Harmonize for Git UnrealEngine

- A tool for mirroring a git commit to perforce.
- Purpose built for syncing [UnrealEngine](https://github.com/EpicGames/UnrealEngine/) releases to a local p4 server.
- Based on [p4harmonize](https://github.com/danbrakeley/p4harmonize) which is a tool for mirroring p4-to-p4.

## Setup

Install globally with [uv](https://docs.astral.sh/uv/) (requires Python 3.12+):

```shell
uv tool install -e .
```

Or install with `pip`:

```shell
pip install -e .
```

## Usage

- Create a `config.toml` mapping the source git repo and destination p4 server.
- Set `is_unreal` to True to enable some Unreal-specific behavior:
  - Runs `GitDependencies.exe` and gathers additional source files from `.uedependencies`.
  - Provides default lists of files to ignore, like `.gitattributes`, `Setup.bat`, etc.

```toml
[source]
root = "D:/github/EpicGames/UnrealEngine"
is_unreal = true

[destination]
p4port = "perforce:1666"
p4user = "myuser"
p4client = "myuser_my-machine_UE5-harmonize"
stream = "//UE5/Main"
root = "D:/p4/UE5-harmonize"
# optional customize pending CL description (supports {git_desc} and {stream})
cl_description = "P4 Harmonize {git_desc}"
```

- Clone or checkout the desired source branch in the git repo.
- Run the `run` command, starting in the same directory as the config, or pass it via `-c my/config.toml`.
- Pass `-y` to skip confirmation prompts, or `-n` for a dry-run.
- Use `-l myp4harmonize.log` for file logging.

```bash
$ p4harmonize-git-ue run
```

A confirmation shows the tag of the git src, and latest CL in the destination:

```
Config: D:/path/to/config.toml
Source: D:/github/EpicGames/UnrealEngine (unreal=True)
Source Commit: 5.9.0-release-0-g3eff67728f3a
Dest: D:/p4/UE5-harmonize (//UE5/Main, myuser@perforce:1666, myuser_my-machine_UE5-harmonize)
Dest Latest: CL 1379 p4harmonize-ue-git 5.8.4-release-0-gf45729c0b6f0 from github
Run harmonize with these settings? [Y/n]:
```

- All differences between the git repo and p4 stream will be staged to a changelist.
- Review and submit!
- Optional `ignore = [...]` fnmatch pattern lists can be set under `[source]` or `[destination]` to override the defaults.
- Run `p4harmonize-git-ue config` to print the active config file, or pass `-h` on any command for all options.

## Cleaning and Re-running

- The destination workspace and root dir shouldn't exist before running.
- Use the `clean` command to delete the workspace and root directory (make sure it's set correctly!).

```bash
$ p4harmonize-git-ue clean
```

## Segmenting Changelists

- Use `segment` to search opened text files for a regex pattern and move them into separate changelists.
- Add a `[segment]` section in `config.toml` (and optionally pass a pattern override):

> Useful to isolate studio-modified files marked with a custom comment/tag during merge.

```toml
[segment]
p4port = "perforce:1666"
p4user = "myuser"
p4client = "myuser_my-machine_MyGame"
pattern = "MY_STUDIO_PATCH"
# optional: customize pending CL description (supports {pattern})
cl_description = "P4 Harmonize Segment re:{pattern}"
```

```bash
$ p4harmonize-git-ue segment
$ p4harmonize-git-ue segment "custom.*regex"
```

## How it works

- Files are listed from source and destination using `git ls-tree` and `p4 fstat`, so untracked files are ignored.
- Additional UnrealEngine files are discovered from `.uedependencies` (stuff downloaded via `Setup.bat`)
- An initial difference is calculated manually:
  - Source or destination only files are easily marked for add/delete
  - Case mismatches are handled as `p4 move` (case-sensitive server) or `p4 delete`, which requires a second run
  - A quick file size check is done (for binary files only), and if file sizes roughly match (or it's text),
    a `md5` digest is calculated and compared against p4's known digest.
- Any files that could possibly differ are copied from git repo -> p4 workspace and staged.
- Unchanged files are reverted with `p4 revert -a`, which handles any false-positives from the file size or digest
  checks.

> Nothing is ever submitted automatically, review and submit after running the tool.

## Tests

```shell
uv run -m unittest
```

## TODO

- Run `git checkout` to ensure the source repo has no local modifications.
- Add some p4 type hinting based on Epic's p4 type rules, or verify the p4 servers typemap, etc.
