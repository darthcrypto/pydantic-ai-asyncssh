# SSH filesystem benchmarks

How much of the time spent reading and writing a file comes from the filesystem protocol? Both sides of each pair used **the same warm SSH connection**. A command-only wrapper selected Pydantic AI's shell fallback. The other side called the native SFTP implementation in this repository.

## Results

Median milliseconds per UTF-8 operation with 20 ms of added round-trip delay, six pairs per comparison. Lower is faster. Both experiments measured SFTP independently.

| Operation | Size | 2.81.0 shell | SFTP (first run) | Experimental shell | SFTP (second run) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Read | 4 KiB | 144.23 | 84.54 | **70.69** | 86.29 |
| Read | 128 KiB | 203.85 | 84.84 | **72.85** | 86.38 |
| Read | 1 MiB | 1,233.41 | 93.81 | **91.00** | 94.59 |
| Overwrite | 4 KiB | 216.86 | 169.91 | 215.96 | 169.83 |
| Overwrite | 128 KiB | 352.05 | 168.53 | 358.38 | 171.24 |
| Overwrite | 1 MiB | 1,729.39 | 183.05 | 1,701.41 | 183.64 |

- **Read performance depends on the shell implementation.** The released fallback issued 17 commands for 1 MiB. The [experiment](https://github.com/pydantic/pydantic-ai/issues/18337) combined the size and first page in one command. Its median beat SFTP for all three sizes at +20 ms. At 1 MiB the ranges overlapped, with SFTP faster in two of six pairs. With no added delay, SFTP took 11.64 ms versus 25.66 ms for the experimental 1 MiB read.
- **The experiment left writes unchanged.** A 1 MiB overwrite still took 24 shell commands. SFTP won all six pairs at +20 ms in both runs. SFTP still makes network requests even when the shell command count is zero.
- **Tool timings include extra work.** With 2.81.0, requesting just the first line of a 1 MiB file took 1,419.03 ms through the shell and 164.63 ms through SFTP at +20 ms. The tool's line limit constrains the response. This test does not demonstrate a bounded transfer.

[Summary with ranges and paired wins](results/summary.csv) · [UTF-8](results/utf8.csv) · [ASCII](results/ascii.csv) · [Tools](results/tools.csv) · [Large tools](results/tools_large.csv) · [Experimental shell](results/optimized.csv)

## What was measured

- One Linux host running Python 3.12.16, OpenSSH 10.0p2, AsyncSSH 2.24.2, pydantic-ai-slim 2.81.0 and pydantic-ai-harness 0.81.0. A loopback TCP relay added either zero or 10 ms each way. A separate echo test measured the relay delay. SSH login, SFTP startup, fixture setup and correctness checks were outside the timer.
- [The runner](bench_text.py) alternates order, uses identical synthetic text per pair, checks direct reads and on-disk bytes, counts shell commands and fails on a reconnect. Direct writes either replace different content of equal byte length or create a new file.
- [Tool tests](agent_tools.py) time the interval between deterministic local model callbacks around a real FileSystem tool call. They request one line with `read_file(limit=1)` or create a file with `write_file`. Each condition has four pairs, as does the direct ASCII check.
- The samples cover serial operations with warm caches and files up to 1 MiB. No external model, Docker daemon, SSH CLI startup, separate VMs, bandwidth cap, packet loss or concurrent load was measured. The small samples describe these runs only. The ratio in `speedup` divides the shell median by the SFTP median. Values below one favor the shell.

## Check the recorded data

From the repository root, using only the Python standard library, validate all 632 observations across 316 pairs and compare the regenerated summary. The verifier checks the condition matrix, pair order, fixture hashes, byte and character counts, timing values and direct shell command counts.

```sh
python benchmarks/verify.py | diff -u benchmarks/results/summary.csv -
```

## Run new trials

Use a disposable Linux host as a non-root user with OpenSSH client and server, an account that allows local public-key login, GNU coreutils and Python 3.12. The runner starts a temporary loopback-only sshd with ephemeral keys and a pinned host key. It uses the current account's permissions. Run the following from the repository root in a single shell.

```sh
set -eu
python3.12 -m venv .venv
. .venv/bin/activate
python -m pip install -r benchmarks/requirements.txt
python -m pip install --no-deps .
out=$(mktemp -d)
echo "$out"
python benchmarks/bench_text.py > "$out/utf8.csv"
python benchmarks/bench_text.py --mode agent --reps 4 --size 4096 131072 > "$out/tools.csv"
python benchmarks/bench_text.py --mode agent --reps 4 --size 1048576 > "$out/tools_large.csv"
python benchmarks/bench_text.py --ascii --reps 4 --size 131072 --skip-create > "$out/ascii.csv"
python benchmarks/verify.py "$out" --runs utf8 tools tools_large ascii
```

### Optional experimental shell comparison

Apply the [read-only change](optimized.diff) to a temporary copy of [Pydantic AI](https://github.com/pydantic/pydantic-ai) under its [MIT license](LICENSE.pydantic). This requires GNU patch. The hash checks pin the original and modified source. The installed package stays unchanged.

```sh
site=$(python -c 'import sysconfig; print(sysconfig.get_path("purelib"))')
cp -r "$site/pydantic_ai" "$out/"
f="$out/pydantic_ai/workspaces/workspace.py"
echo "61e304df211c467df59a9f362c5985f23a1c539acc232ed2685e66e7878f0c7f  $f" | sha256sum -c -
patch -s "$f" < benchmarks/optimized.diff
echo "a9d7b8ec9bd0d61248ec30b10b9aa8603908320a772832726053524a6658fcb6  $f" | sha256sum -c -
PYTHONPATH="$out" python benchmarks/bench_text.py --size 4096 131072 1048576 --skip-create > "$out/optimized.csv"
python benchmarks/verify.py "$out" > "$out/summary.csv"
```
