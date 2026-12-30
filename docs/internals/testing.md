# Testing DittoFS

Every DittoFS test suite, from `go vet` to the SMB conformance suites, is registered in one file,
[`test/suites.yaml`](../../test/suites.yaml), and run by one command, `test/harness/bin/dt`. The
command runs the same way on a laptop and in CI: it builds DittoFS from your checkout, starts what
the suite needs, runs it, grades the results against the suite's list of known failures, and
writes one report. This page is everything a contributor needs to run, read and add tests. The
design and its reasons are in [RFC 29](rfcs/rfc-29-test-harness.md).

## Contents

- [Quick start](#quick-start)
- [How the harness is organized](#how-the-harness-is-organized)
- [Setting up a machine](#setting-up-a-machine)
- [Running tests](#running-tests)
- [Results and reports](#results-and-reports)
- [Known failures, expected skips and quarantine](#known-failures-expected-skips-and-quarantine)
- [When a test fails](#when-a-test-fails)
- [CI](#ci)
- [Fuzzing](#fuzzing)
- [Git hooks](#git-hooks)
- [Writing tests](#writing-tests)
- [Adding or changing a suite](#adding-or-changing-a-suite)
- [The Go suites: unit, integration, e2e, operator](#the-go-suites-unit-integration-e2e-operator)
- [Conformance test suites](#conformance-test-suites)
- [Performance and benchmarks](#performance-and-benchmarks)
- [Running DittoFS by hand](#running-dittofs-by-hand)
- [Real NFSv3 NLM lock testing (network-namespace isolation)](#real-nfsv3-nlm-lock-testing-network-namespace-isolation)
- [Command reference](#command-reference)
- [Troubleshooting](#troubleshooting)
- [Further reading](#further-reading)

## Quick start

You need Git, Go 1.26 (see [Go version](#go-version)) and, for most suites, Docker. From the
repository root:

```bash
test/harness/bin/dt doctor               # which needs this machine meets, and how to meet the rest
test/harness/bin/dt list --tier pr       # the suites a pull request runs; HERE says if this machine can run each
test/harness/bin/dt run lint-go          # gofmt, go vet, golangci-lint, gosec G115 on changed lines and the other Go checks
test/harness/bin/dt run unit --changed   # the unit tests of the packages your branch changed
test/harness/bin/dt report               # the last run again, with its new failures
```

To complete `dt`'s arguments with TAB, alias it once from the repository root, then load the
script. This is zsh's; bash's is `dt completion bash`, which needs the bash-completion package, and
cobra also writes one for fish and for powershell:

```bash
alias dt="$PWD/test/harness/bin/dt"
source <(dt completion zsh)
```

A suite that needs Linux runs from a Mac in dtc, the harness's Linux container:

```bash
test/harness/bin/dt services up localstack                     # the S3 endpoint the badger-s3 profile writes to
test/harness/bin/dt run pjdfstest/badger-s3/4.1 chmod/00.t     # dt moves the run into dtc by itself
```

To see what CI will run for your branch, `test/harness/bin/dt plan --tier pr --base origin/develop`.

## How the harness is organized

- **Suite:** one entry in `test/suites.yaml`: the command, the format its results come in, its
  tier, what it needs and the fixture it runs against. The table below lists each one.
- **Option:** a named variant of a suite, such as `unit/windows` or `smbtorture/kerberos`. Each
  option is also a flag of `dt run`: `dt run smbtorture --kerberos`.
- **Matrix:** the axes a suite runs across, such as the storage profile and the NFS version.
- **Shard:** a suite's tests dealt over N cells, so a long suite fits a runner's time budget.
- **Cell:** the unit dt runs, grades and reports. Its name is
  `SUITE[/OPTION][/matrix values][/shard-N]`, such as `pjdfstest/badger-s3/4.1` or
  `smbtorture/badger-s3/shard-2`.
- **Fixture:** what dt starts for a cell: a `dfs` built from your checkout with a storage profile
  (`memory`, `badger` or `badger-s3`, the last against Localstack), its shares and users, NFS and
  SMB mounts, a Kerberos KDC.
- **Tier:** when a suite runs: `pr` on every pull request, `merge` after a merge, `nightly` each
  night, `manual` only when asked. Each tier includes the ones before it.
- **Group:** a name for several suites: `lint`, `go`, `conformance`, `perf`, `journal`, `engine` and
  `adapters`.
- **Needs:** what a cell requires of the machine, such as `linux`, `root`, `nfs-client` or
  `service:localstack`. `dt doctor` checks each one and says how to meet it.
- **Place:** where CI runs a cell: a hosted `ubuntu`, `windows` or `macos` runner, or the
  `dedicated` host for what a hosted runner can't hold.
- **Known file:** a suite's list of known failures and expected skips, each with its reason.

### The suites

| Suite | What it tests | Tier | Runs on |
|---|---|---|---|
| `lint-go` | `go mod verify`, `gofmt -s`, `go vet` with every build tag, spec citations, the pinned tests, golangci-lint, and gosec G115 on the lines changed since `{base}` against `.golangci-nightly.yml`'s baseline (the "Go Checks" job) | pr | any machine |
| `lint-repo` | `dt docs --check`, `dt doctor`, the harness's own tests, the journal's fixed-wait check (`test/journal-test-sleeps`), the commit checks (the "Repo Checks" job) | pr | any machine |
| `shellcheck` | every tracked shell script, at `--severity=warning` (the "ShellCheck" job) | pr | any machine |
| `lint-extra` | gosec G115 (integer-overflow conversion) on the whole default build, the nightly backstop for findings no line diff sees, against the baselined non-test findings in `.golangci-nightly.yml`; reported in the nightly score Slack thread | nightly | Linux, or dtc |
| `deadcode` | `dt deadcode`: `golang.org/x/tools/cmd/deadcode` over every package and test on the default production build plus test tags (excluding `foundationdb`, `journal_plant_*` and `race`), for functions and methods no entry point can reach, against the baseline in `test/deadcode/baseline.txt`; regenerate with `dt deadcode --update`, and set `ALLOW_SHRINK=1` when a cleanup intentionally drops more than 20% of the baseline; reported in the nightly score Slack thread | nightly | Linux, or dtc |
| `unit` | `go test -race` over every package; `-short` on pull requests | pr | any machine; `unit/windows` on Windows |
| `journal-conformance` | the journal's conformance checks, behind their own tag: they fail until the journal they check is written, each a known failure | pr | any machine |
| `engine-conformance` | the engine's conformance checks against the real journal, behind their own tag, red until the engine and journal calls they need land | pr | any machine |
| `engine-offload` | the engine's offload rows over the real journal and an in-memory remote store, behind their own tag, red until the offload path they need lands, and the check that a restart finds all work after a crash, over 1,000 files, and 100,000 nightly in the `long` option | pr | any machine |
| `syncer-fairness` | the syncer's fairness rows over the in-memory store, behind their own tag, red until the issue each names lands | pr | any machine |
| `syncer-bench` | RFC 3 §7.4's syncer benchmarks on the real clock, B1 and B3 over the in-memory store with a simulated link and B2 on the scheduler alone, ten counts each, failing when go test fails or the sub-benchmarks' result lines are not the expected names, one per count | manual | any machine |
| `syncer-bench-smoke` | the syncer benchmarks `syncer-bench` runs, once each per change, through `syncer-bench`'s script and guard, non-blocking on pull requests | pr | any machine |
| `engine-soak` | the crash-and-restart soak over the composed engine, a short fixed list of seeds, and seeds 1 to 40 nightly in the `long` option | pr | any machine |
| `engine-bench` | the engine's benchmarks, RFC 8 §15.4's B5, B7 and B9, on a real directory and an on-disk store; `engine-bench/smoke` runs each once per change at a small scale, non-blocking | manual | any machine, with `DITTOFS_BENCH_DIR` on the device under test |
| `vfs-bench` | RFC 17 §8's per-operation benchmarks of the filesystem service, each beside the store's or the engine's own call, and its recall benchmark, over the service as the node composes it, with admission's cached and uncached benchmark over its own fixture in the two options; `vfs-bench/smoke` runs each once per change, non-blocking, and `vfs-bench/nightly` on the dedicated host | manual | any machine, with `DITTOFS_BENCH_DIR` on the device under test |
| `nfs-hotpath-bench` | NFS requests end to end on one whole node, from the scripted client on loopback through the NFS adapter, the filesystem service and the engine to the journal and Badger, each case serial with its p50 and p99 and parallel, beside the node's own series per layer and a CPU profile; `nfs-hotpath-bench/smoke` runs each case once per change, non-blocking | manual | any machine, with `DITTOFS_BENCH_DIR` on the device under test |
| `reconcile-bench` | the reconcile pass at 10⁴ shares, cold and under share churn, against RFC 23 §8's 5 s | manual | any machine, with `DITTOFS_BENCH_DIR` |
| `version-limit-probe-bench` | the engine's version-limit probe alone | manual | any machine |
| `nfs-adapter-bench` | the NFS adapter alone: each NFSv3 procedure and NFSv4.1 COMPOUND over loopback against a null filesystem service, serial with p50 and p99 and parallel | manual | any machine |
| `compress-bench` | the compressors' encode and decode throughput, compared with benchstat over ten counts, and their ratio and largest body against `Attempt.MaxEncodedLen`, RFC 5 §8.3 | manual | any machine, with `DITTOFS_CORPUS_DIR` for the corpus |
| `settings-gen-bench` | the commit rate of eight concurrent secret writers with the settings generation's raise and without it, RFC 13 plan §4.3's trigger | manual | any machine, with `DITTOFS_BENCH_DIR` |
| `settings-scan-bench` | the reconcile's walk and diff at 10⁴ shares' settings, sparse and dense; its `walk`, `scan_above/none` and `scan_above/one_share_key` cases against RFC 13 plan §4.3's 100 ms, the others with no limit | manual | any machine, with `DITTOFS_BENCH_DIR` |
| `settings-scan-smoke` | the reconcile scan benchmark once per change at `-benchtime=1x`, non-blocking | pr | any machine |
| `reconcile-settings-smoke` | the reconcile benchmark's settings case, the whole settings reconcile, once per change at `-benchtime=1x`, non-blocking | pr | any machine |
| `adapter-conformance` | the adapters' conformance specifications, behind their own tag | pr | any machine |
| `fuzz` | the fuzz targets it lists, past their seeds, five minutes each, eight of the NFS and SMB codecs among them; a crasher lands in the cell's output, to commit as a seed ([Fuzzing](#fuzzing)) | nightly | any machine |
| `fuzz-weekly` | every target of `fuzz`, the NFSv3 and NFSv4 codecs, DCE/RPC, a CREATE's contexts, SMB's paths, masks and security descriptors, a link's target, what a `SET_INFO` carries and a copy's chunks, an hour each (the NFSv4 codec two), one cell per owner and shard ([Fuzzing](#fuzzing)) | manual; the weekly schedule runs it | any machine |
| `fuzz-engine` | `FuzzEngine`'s operation sequences against its model, ten minutes, non-blocking until #7939 | nightly | Linux; `/dev/shm` when writable and executable, else `TMPDIR` |
| `fs-fuzz` | random 12-step plans of filesystem calls beside a reference server; the SMB control runs a random 900-round block, non-blocking until it holds; the DittoFS base cell is skipped; `knfsd` is the NFS reference control on a random 800-round generator 6 block and `nfs` runs DittoFS as the NFS DUT on a random 200-round generator 6 block; generator 6's v4 epochs draw NFS 4.0/4.1 on a v3 base | nightly | Linux, root; SMB: Docker, `smb-client`; NFS: `knfsd`, `nfs-client`, `rpcbind` (knfsd control also `port:2049`) |
| `integration` | `-tags=integration` tests against real services | pr | Docker with KMIP and LocalStack up; `integration/portmap` needs a Linux host with rpcbind |
| `remote-service` | the remote tier's rows against one production S3 service, in disposable namespaces of a bucket `test/remote/run.sh` makes for the run, and a fresh bucket for each row that sets a bucket setting; `test/remote/s3run check`, holding the keys in its own memory, searches its output for them, raw and URL-encoded, and for a signature before printing it, and deletes a file it hits. To check the search, run it once with `DITTOFS_TEST_S3_PLANT=dittofs-remote-service-canary-6b1f0c2e`, the string a passing row logs: every row passes and the cell fails on the search alone, naming `remote-service.txt` | manual | Docker with LocalStack up; run as `test/remote/run.sh test/harness/bin/dt run remote-service`, with `DITTOFS_TEST_S3_SERVICE`, `_ENDPOINT` and `_REGION` naming the service, and its keys from `DITTOFS_TEST_S3_PROFILE` (`aws:PROFILE`, or `scw` for the Scaleway CLI's active profile) or from `_ACCESS_KEY_ID` and `_SECRET_ACCESS_KEY`. `run.sh` sets `_BUCKET` and `DITTOFS_TEST_S3_LEDGER`, a ledger under `${XDG_STATE_HOME:-$HOME/.local/state}/dittofs/s3run/` recording each bucket before it is made, and on every exit removes the buckets it lists and no other; the cell exits 2 without it. A run killed before its removal leaves the ledger, whose path it printed: with the same `DITTOFS_TEST_S3_*` variables set, `go run ./test/remote/s3run remove LEDGER` removes them, refusing a ledger whose first line names another endpoint or region, or none; delete the ledger once it exits 0. Run from the repository root. The credential must create and delete buckets, set versioning, lifecycle, intelligent-tiering and default encryption on them, and list and delete object versions |
| `remote-bench` | RFC 4 §7.5's benchmarks of the remote tier, each beside its raw SDK call: the codec's encode and decode beside the plaintext hash, and its put with and without a measuring pass; the put at 1 to 16 workers; ranged gets of 4 KiB to 1 MiB with p50 and p99, and the whole-block get; the health probe; the listing of 100,000 blocks; and the steady-load row with its planted twin. One test per group (`codec`, `put`, `get`, `list`, `steady`), its figures in dt history; it fails on a count (a ranged get sending a second request, a listing holding a second page, the steady-load bound broken, its twin not breaking it), on an op that errs, since the client does not retry, and on a group any of whose benchmarks skipped, never on a throughput or latency figure. Without the `DITTOFS_TEST_S3_*` variables it runs on LocalStack. Run as `test/remote/run.sh test/harness/bin/dt run remote-bench`, with the variables `remote-service` takes, it runs against that service in a bucket and a ledger of the run's own, as `remote-service` does, and `s3run check` searches each group's output for the keys before printing it | merge | Docker with LocalStack up |
| `carver-bench` | RFC 2 §9.1's K1 to K3, the boundary search and a whole `Cut` at every `Target`, each beside BLAKE3 alone over the same bytes, ten passes into one file with the box beside it; the ratio checker fails the cell on a run whose `meta.txt` names a box other than RFC 2 §10.5's reference box, or has no `meta.txt`, then on a ratio below its §10.5 target, a missing sub-benchmark or an allocation. Its `arm64` option runs the carver's tests once, with no race detector, then the same passes with their figures recorded, not held to a ratio. Its manual `corpus` option runs RFC 2 §9.1's K4 and K5 once over the pinned corpus, failing a missed target | nightly | the dedicated host; `arm64` on the macOS runner; `corpus` on any Linux or macOS machine, with `DITTOFS_CORPUS_DIR` |
| `carver-fault-sweep` | RFC 2 §10.3's fault sweep at full size: `TestFaultSweep` with `-carver.sweep-full`, the reader failing at every byte offset; the cell fails when the test did not run, or when its log does not count every offset | nightly | any Linux machine |
| `operator` | the Kubernetes operator: `make test`, `make lint`, manifests, kustomize | pr | any machine with `make` and `kubectl` |
| `e2e` | `-tags=e2e` tests through real kernel NFS and SMB mounts, as root | merge | Linux, or dtc |
| `pjdfstest` | POSIX semantics over an NFS mount, on NFSv3, v4 and v4.1 | pr | Linux, or dtc |
| `pynfs` | NFSv4.0, v4.1 and v4.2 protocol conformance, and RPCSEC_GSS over krb5 | pr | Linux, or dtc |
| `xfstests` | filesystem operations over NFSv4.2: `SEEK_HOLE`/`SEEK_DATA`, `copy_file_range`, `FICLONE`, hole punching, xattrs, ACLs, `fsstress` and `fsx` | merge | Linux, or dtc |
| `wpts` | the SMB2 build verification tests of Microsoft's Windows Protocol Test Suites | pr | Linux with Docker, or dtc |
| `smbtorture` | SMB2 protocol torture tests, in two shards | pr | Linux with Docker, or dtc |
| `cthon04` | Connectathon over the kernel NFS client, once per mount-option set | pr | a Linux host only |
| `nfstest` | nfstest modules over the kernel NFS client, with two clients | nightly | a Linux host only |
| `clients` | file, rename and S3 checks over an SMB mount from real clients | merge | Linux; `clients/macos` on a Mac, `clients/windows` on Windows |
| `fio-verify` | fio jobs with data verification over an NFS or SMB mount | nightly | Linux, or dtc |
| `bench-smoke` | a short run of the benchmark tool, non-blocking | pr | any machine with `fio` |
| `e2e/system` | whole-system scenarios: DittoFS in a container, real clients, injected faults | merge | the dedicated host |
| `perf-night` | the nightly performance run | nightly | the dedicated host |
| `nfs-night` | the NFS end-to-end benchmark against the kernel's NFS server: small operations, throughput, latency under load and an untar, non-blocking | nightly | the dedicated host |

`dt list` prints the same registry with each suite's format, needs, and a HERE column that says
whether this machine can run it, or why not.

## Setting up a machine

### Go version

`go.mod` pins the toolchain to `go1.26.12`, and CI, the dtc image and the harness's own tests all
follow it. Go's toolchain switching only ever moves up, so a newer local Go (1.27 from a package
manager, say) keeps running as 1.27. Install a Go 1.26 release, or run with
`GOTOOLCHAIN=go1.26.12`. A different release formats some code differently, and `gofmt` then fails
lint-go.

`test/harness/bin/dt` builds `dt` from your checkout with that Go each time you call it (a few
seconds when cold, instant after), so even a run that goes to dtc needs Go on the host.

### Docker

dtc, the services and the container-based suites (`wpts`, `smbtorture`, the Kerberos KDC) need a
local Docker: Docker Desktop on a Mac, Docker Engine on Linux. A remote Docker daemon is refused,
and rootless Docker can't make the mounts the suites need. If `dt list` or `dt doctor` takes about
30 seconds, Docker Desktop is stuck (each probe gives up after 30 s): restart it.

### On a Mac

Lint, unit, integration, operator and `clients/macos` run natively. Everything that needs Linux
runs in dtc (below), which `dt run` uses by itself. `clients/macos` mounts with the Mac's own SMB
client and needs an IPv4 address on an interface that is up; with none (offline, or on some VPNs)
the cell doesn't run.

### On Linux

Everything but `e2e/system`, `perf-night` and `nfs-night` can run on the host. Suites that mount need root through
passwordless `sudo` (dt calls `sudo -n`), plus the client packages `dt doctor` names: the NFS
client, `cifs-utils`, `smbclient`, `nfs4-acl-tools`, and a running `rpcbind` for
`integration/portmap`, `cthon04` and `nfstest`. On the host, dt takes pjdfstest, pynfs, cthon04,
nfstest and xfstests from the repository's Nix flake (`nix build .#NAME`), so install Nix, or
run those suites in dtc, whose image carries them.

cthon04's and nfstest's sources come from git.linux-nfs.org, which speaks only git's dumb http,
so a fetch of them must be whole: their flake inputs ask for `shallow=0`, and their `flake.lock`
entries carry no `revCount` (Determinate Nix shallow-clones whenever `revCount` is present,
whatever `shallow` says). Both Nix flavours can also take them from the binary cache CI publishes,
which holds the sources as well as the built tools. Add these lines to `/etc/nix/nix.conf` and
restart the Nix daemon (a trusted user can put them in `~/.config/nix/nix.conf` instead):

```text
extra-substituters = https://s3.cubbit.eu/dittofs-nix-cache
extra-trusted-public-keys = dittofs-nix-cache-1:exJ0N2AQfobuiU2WsLi2KnIVurRIDV03bu1uACwIt0U=
```

The cache holds the sources at the revisions `flake.lock` pins once a push to `develop` has run
any cell that uses Nix. Determinate Nix does not substitute a git input, so CI copies each pinned
source in from the cache before a cell evaluates the flake; on a host running Determinate Nix,
`nix copy --from https://s3.cubbit.eu/dittofs-nix-cache <path>` does the same, with the path
`nix-store --print-fixed-path --recursive sha256 <narHash> source` gives for each git input's
`narHash` in `flake.lock`.

`cthon04` and `nfstest` run only on a Linux host: they mount from a client in its own network
namespace, as an ordinary user with passwordless `sudo`, and dtc runs everything as root, so it
refuses them. They also use `ip`, `iptables`, `tc`, `unshare`, `rpc.statd` and `sshd`.

### On Windows

`unit/windows` and `clients/windows` run on Windows. The repository pins LF line endings for the
files tests compare byte for byte (`.gitattributes`), so keep Git's defaults for this checkout.

### Services

The suites that need a backend find it on localhost. `dt run` never starts one, so start them
first:

```bash
test/harness/bin/dt services up localstack           # S3 for integration, the badger-s3 profile and e2e
test/harness/bin/dt services up kmip                 # for integration
test/harness/bin/dt services status                  # both
test/harness/bin/dt services down
```

| Service | Address | Used by |
|---|---|---|
| `localstack` | `127.0.0.1:4566`, S3 only, over HTTP and over HTTPS at `https://localhost.localstack.cloud:4566` | `integration`, `e2e`, and every `badger-s3` cell: pjdfstest, pynfs, wpts, smbtorture, cthon04, nfstest, clients, fio-verify |
| `kmip` | `127.0.0.1:5696`, with throwaway certificates under `test/harness/state/` | `integration` |

To use services of your own instead, set `LOCALSTACK_ENDPOINT` (and `LOCALSTACK_HTTPS_ENDPOINT` for `integration`, which reads only that one), or the
`DITTOFS_TEST_KMIP*` variables.

### dtc, the Linux container

dtc runs `dt` inside a Linux container on any machine with Docker. The container is privileged,
runs as root, and has the NFS and SMB clients, Kerberos, the kernel NFS server, fio and the
conformance tools built in.

```bash
test/harness/bin/dtc run pynfs/badger-s3/1        # any dt command, inside the container
test/harness/bin/dtc shell                        # a shell in it
test/harness/bin/dtc shell -c 'uname -sr; id -un' # one command: Linux, root
test/harness/bin/dtc build                        # rebuild the image now
test/harness/bin/dtc clean                        # remove the image and its cache volumes
```

- **Image:** `dittofs-dtc`, from `test/harness/docker/dev.Dockerfile`, built for the Docker host's
  own architecture on first use (about a minute), and rebuilt whenever the Dockerfile changes.
  The first build clones two test suites over `https`.
- **Mounts:** your checkout at the same path, so paths in output match; the Docker socket, so a
  suite can start containers beside it; and three volumes that keep the Go module, build and lint
  caches between runs.
- **Network:** on Docker Desktop the container reaches the services you started on the host
  through forwarders for ports 4566 and 5696. On a Linux engine it uses the host network.
- **Mounts it makes** stay inside the container: a program on the host can't see them.
- **Limits:** Docker Desktop's kernel has no `rpcsec_gss_krb5` and no `dm-flakey`, and dtc refuses
  `cthon04` and `nfstest`.

### Disk space

Each run writes its own `dfs` and `dfsctl` build and its outputs under `test/harness/results/`,
which is ignored by Git and never pruned. Delete old runs by hand. `dt cleanup` stops a stack or
services left running and lists leftover `dittofs-`, `dt-` and `dtc-` containers;
`dt cleanup --volumes` also removes the stack's volumes, and `dtc clean` drops the dtc image and
caches. Keep about 30 GB free: the Go build cache with `-race`, Docker's disk and fio's outputs
grow quickly.

## Running tests

### What to run

```bash
test/harness/bin/dt run SUITE|GROUP[/CELL] [--OPTION] [TEST...]
```

```bash
test/harness/bin/dt run unit                                   # one suite, every cell
test/harness/bin/dt run unit --journal-index                   # an option, as a flag
test/harness/bin/dt run pjdfstest/badger-s3/4.1                # one cell
test/harness/bin/dt run pynfs/badger-s3                        # every cell under a name: both NFSv4 minor versions
test/harness/bin/dt run smbtorture/badger-s3/shard-1           # one shard
test/harness/bin/dt run smbtorture smb2.lock                   # one test of a suite
test/harness/bin/dt run e2e TestNFSv4BasicOperations           # one Go test
test/harness/bin/dt run e2e 'TestStoreMatrixOperations/memory/memory'   # one Go subtest
test/harness/bin/dt run conformance                            # a group
test/harness/bin/dt run conformance --skip wpts,smbtorture     # a group, less two suites
test/harness/bin/dt unit                                       # unit, integration and e2e have short forms
```

- **Go tests** are named as `go test -run` patterns, anchored, and dt always adds `-count=1`, so a
  result never comes from Go's test cache. Name a subtest on its own, one per run.
- **Cell names** match by whole parts: `pynfs/badger-s3` picks both of its cells, `pynfs/badger`
  matches nothing.
- **Other suites** take a test's full name or its file name. A name that matches nothing is an
  error. pynfs and the lint suites have no tests to pick from.
- **Tiers:** `dt run` runs at the `pr` tier unless told otherwise, or at a suite's own tier when
  that is wider: `dt run e2e` runs at `merge`, `dt run nfstest` at `nightly`. The tier sets the
  suite's arguments, environment and test selection; `--tier` picks another.

### `dt run` flags

Every flag of `dt run`, each suite's options among them (`dt run smbtorture --kerberos`), is in
the [command reference](#command-reference), as `dt run --help` prints it. Where a run happens and
how many cells run at once have their own sections next.

### Where a run happens: `--in`

- **`host`** runs on this machine. A cell whose needs this machine doesn't meet is skipped, or,
  with `--ci`, not run.
- **`container`** runs the whole command in dtc.
- **`auto`**, the default outside CI, moves the run into dtc when a cell needs something the host
  lacks and dtc gives (Linux, root, the NFS and SMB clients, Kerberos, the kernel NFS server, fio),
  and Docker answers. dt prints `[dt] in dtc: dt run ... --in=host` and runs the same command
  there. Inside dtc a run always stays put.

A need that only the host can meet keeps the run on the host. A `service:` need counts as met in
dtc only when the service is up on the host, so with Localstack down, `--in auto` stays on the
host and the cell doesn't run. A fixed port works the same way: `wpts` and `smbtorture` need port
445, which is free on a Mac, so `--in auto` keeps them there, where they're skipped. Run those
with `--in container`.

Here is what that looks like on a Mac, as dt prints it (checkout path shortened):

```text
$ test/harness/bin/dt run pjdfstest/badger-s3/4.1 --in host --ci
[dt] pjdfstest/badger-s3/4.1: not run dt mounts NFS only on Linux yet
::error title=dt pjdfstest/badger-s3/4.1::not run: dt mounts NFS only on Linux yet
CELL                     RESULT   TIME  NOTE
pjdfstest/badger-s3/4.1  not run  0s    dt mounts NFS only on Linux yet
results: ~/dittofs/test/harness/results/20261119T092223Z-2d7db986
cells: 1 not run, 1 total in 0s
(exit 2)

$ test/harness/bin/dt run pjdfstest/badger-s3/4.1 chmod/00.t
[dt] in dtc: dt run pjdfstest/badger-s3/4.1 chmod/00.t --in=host
[dt] $ go build -o ~/dittofs/test/harness/results/20261119T092525Z-2d7db986/bin/ ./cmd/dfs ./cmd/dfsctl
[dt] fixture: blocks in the bucket dittofs-dt at http://127.0.0.1:4566, under dt-1bda5eab77bc3f40/
...
CELL                     RESULT  TIME  NOTE
pjdfstest/badger-s3/4.1  passed  19s
results: ~/dittofs/test/harness/results/20261119T092525Z-2d7db986
cells: 1 passed, 1 total in 20s
(exit 0, after 25 s)
```

### Several cells at once: `--parallel`

`--parallel N` starts up to N cells together. Only suites whose registry entry says
`parallel: true` share a run: today `lint-go`, `lint-repo`, `shellcheck`, `unit` and `pjdfstest`.
Two cells still run one after the other when either suite lacks `parallel: true`, either needs a
disk of its own, both need the host's rpcbind or kernel NFS server, or both need the same fixed
port. With N above 1, each output line starts with its cell's name, and each cell keeps its own
log, fixture, port and mount point.

```bash
test/harness/bin/dt run pjdfstest chmod/00.t --in container --parallel 3   # NFSv3, v4 and v4.1 side by side
```

On a Mac each of the three cells takes 13 s, and the run ends with `cells: 3 passed, 3 total in
16s`, about what one takes alone.
[`testing-parallel.md`](testing-parallel.md) says when a suite may say `parallel: true` and how to
check it.

### Testing only what changed

`dt run unit --changed` tests the packages with a change committed between the base and `HEAD`.
It tests every package when `go.mod`, `go.sum` or `go.work` changed, or when a changed file outside
`.planning/` is in no package. It doesn't test the packages that import a changed one. It sees only
committed changes, and it needs the base fetched (`git fetch origin develop`). On a branch based on
another branch, pass `--base origin/<that branch>`; the commit checks in `lint-repo` and the G115
check in `lint-go` use the same base. The G115 check is skipped when there is no `{base}` (the
nightly schedule and `workflow_dispatch`), with the whole-tree `lint-extra` run as the backstop.

The G115 baseline in `.golangci-nightly.yml` is shared by `lint-go` and `lint-extra`. A change
that edits or removes a baselined line updates or removes its rule in the same change, or the
unused-rule check fails it (the check runs only on Linux, whose build the baseline is). A new
benign conversion uses `//nolint:gosec // reason`; add a baseline rule only for a moved or renamed
line, and regenerate the baseline with `test/lint-extra/generate-baseline.sh` only for drift no
change could have caught. When a change touches `.golangci-nightly.yml`, the G115 check runs on
the whole tree so a rule edit cannot hide an unchanged line's finding.

### Exit codes

| Code | Means |
|---|---|
| 0 | Every cell passed or was skipped, and at least one passed |
| 1 | A cell failed: a new failure, or a known failure that now passes |
| 2 | A cell didn't run, or nothing ran: a need not met under `--ci`, a fixture that failed to start, a skip no known file explains |
| 3 | A usage or registry error, or (from `dt doctor`) an expired quarantine entry |

Skipped cells don't count. Without `--ci`, a cell whose needs aren't met is skipped quietly, so a
run can exit 0 having skipped most of what you asked for. Read the table it prints, or pass `--ci`.

### Environment variables

| Variable | Effect |
|---|---|
| `LOCALSTACK_ENDPOINT`, `DITTOFS_TEST_KMIP*` | Use these services instead of the local ones |
| `GITHUB_TOKEN` | Lets `dt history --ci`, `dt plan --estimate --ci`, `dt known prune --ci` and `dt score --ci` read CI's results |
| `DITTOFS_REPO` | Points `dtc` and the environment commands at another checkout |
| `DITTOFS_E2E_*`, `DT_*` | Passed through into dtc |
| `DT_METRICS_TARGETS` | A directory where each DittoFS fixture names its node's metrics listener, in `dt-<cell>.json`, while the node runs, for a Prometheus agent's file service discovery ([RFC 29 §4.2](rfcs/rfc-29-test-harness.md#42-fixtures-the-dittofs-a-suite-runs-against)) |
| `NO_COLOR` | Set to anything but empty, turns `dt run`'s colors off, as `--no-color` does; passed through into dtc |
| `DITTOFS_SKIP_PREPUSH`, `DITTOFS_SKIP_*`, `DITTOFS_PREPUSH_BASE` | Git hook switches (see [Git hooks](#git-hooks)) |

Suites that run as root (e2e, pjdfstest and the other mounting suites) go through `sudo`, which
resets the environment, so variables you set don't reach those tests. The `dfs` a fixture starts
gets no `DITTOFS_*` variable from your shell either.

## Results and reports

Each run writes to `test/harness/results/<UTC time>-<commit>/`:

| Path | Holds |
|---|---|
| `summary.json` | The whole run in [CTRF](https://ctrf.io) 0.1.0: every test's status, and dt's grade, reason and issue under `extra` |
| `report.md` | The report as Markdown, as CI shows it |
| `junit/<cell>.xml` | JUnit, one file per cell |
| `logs/<cell>.log` | Everything the cell printed |
| `<cell>/` | The cell's own outputs: `dfs.log`, the tool's result files, a failed scenario's logs under `failed/`, and, under `--coverage`, each command's `coverage-N.txt` (or `covdata/`, `covdata-retry-N/` for a covered root cell) and the merged `coverage.txt` |
| `bin/`, `tools/` | The `dfs` and `dfsctl` built for the run, and the test tools it used |

A run ends with its results directory and a line counting its cells by result, with the run's time:
`cells: 1 failed, 2 passed, 1 skipped, 4 total in 1m12s`. On a terminal the results are colored:
passed green, failed red, not run yellow. `--no-color`, or `NO_COLOR` set, turns that off.

```bash
test/harness/bin/dt run SUITE --json > run.json # the run as JSON on stdout, the rest on stderr
test/harness/bin/dt report                      # the last run: each cell's result and time, then its new failures
test/harness/bin/dt report --failures           # only the new failures
test/harness/bin/dt report RUN_DIR              # another run, such as one downloaded from CI
test/harness/bin/dt report --format md|json     # as Markdown or JSON
test/harness/bin/dt history SUITE[/TEST]        # pass, fail, skip and flaky counts over the last 10 local runs, with p50 and p90 times
test/harness/bin/dt history --ci SUITE/TEST     # the same over develop's CI runs (needs GITHUB_TOKEN)
test/harness/bin/dt history diff [A B]          # which cells and tests took longer or shorter between two CI runs; without run IDs, the last 10's halves
```

## Known failures, expected skips and quarantine

A suite with a `known:` file in the registry is graded against it. Each entry names a test that
fails, or skips, for a reason someone has written down:

```yaml
- test: smb2.lock.cancel-tdis      # a name, or a glob where * crosses /
  status: fail                     # fail or skip
  fix: planned                     # planned or wontfix
  category: bug                    # bug, feature, env, proto or permanent
  issue: "#1234"                   # required when fix is planned
  reason: why it fails, specific enough to act on
  where: {nfs: ["3"]}              # optional: only on these cells (axis, tier, option or os)
  message: substring of the failure # optional: only a failure with this text matches
  intermittent: true               # optional: a pass is not unexpected
```

When several entries match a test, an exact name wins over a pattern, and otherwise the first in
the file.

**A `message:` must hold on every run.** It is matched as a substring, so it names one failure,
and that failure has to be the one the test reaches each time. A test that can stop at more than
one point depending on scheduling, such as two unwritten calls reached in either order, is new
whenever the other point comes first. Make the order deterministic where you can. Where you
can't, as in a test about a race between two goroutines whose calls are both unwritten, the
order the calls run in is not the test's, but the order it reports them in is: a goroutine
can't stop the test, so its error reaches the test's goroutine after the join. Report every
unwritten call the goroutines reached, sorted, in one failure (`stub: Hold, MarkOffloaded`),
never the first to arrive. The message is then the same on every run, and a call nobody expected
changes it. A bare `stub:` matches any stub, so it names no failure, and the known-file checks
refuse it.

| What happened | Grade | Effect on the cell |
|---|---|---|
| A failure no entry covers (or whose message doesn't match) | `new` | fails it |
| A failure an entry covers | `known` | none |
| A pass where an entry expects a failure | `unexpected_pass` | fails it, unless the entry says `intermittent` |
| A skip an entry expects | `expected_skip` | none |
| A skip no entry expects, in a suite with a known file | `unexpected_skip` | not run (exit 2) |
| A skip in a suite without a known file | `ungraded` | none |
| A Go test that crashes, or any test that hangs past its limit | `new` | fails it; no entry can excuse one |
| Output that stops mid-test (tap, subunit, nfstest) | `incomplete` | not run (exit 2) |

So the change that fixes a known failure removes its entry in the same pull request, or the run
fails.

**Quarantine.** A flaky test that can't be fixed yet can go in
[`test/harness/quarantine.yaml`](../../test/harness/quarantine.yaml): its suite, its exact name
(no globs), an issue, and an expiry date at most 90 days away. While the entry lasts, the test's
failures and passes don't affect the cell. Once it expires it excuses nothing, and `dt doctor`,
which Repo Checks runs, fails until someone fixes the test or renews the entry.

**Retries.** `--retry N` runs a new failure again, on the same fixture, within the cell's time
limit. A test that passes on a retry is graded flaky: the cell passes with a note, and
`dt history` counts it. CI never retries on pull requests or in the merge queue, and retries once
after a merge and nightly, keeping the first attempt's record.

**Tools for known files:**

```bash
test/harness/bin/dt known prune SUITE            # drop entries that matched nothing in the last runs (edits the file)
test/harness/bin/dt known baseline smbtorture/badger-s3/shard-1   # rewrite smbtorture's baseline-results.md
test/harness/bin/dt known import LIST.md KNOWN.yaml    # convert an old Markdown list, once
test/harness/bin/dt known grade SUITE TEST MESSAGE    # one failure's grade, as dt run gives it (setup.sh's Slack posts)
```

## When a test fails

1. **Read the report.** Locally, `dt report`. In CI, the `gate` job's summary collects every
   blocking cell's report, and each cell's job has its own; the annotations point at the failing
   tests.
2. **Check develop.** If the same test fails on develop, it isn't yours: the
   [`develop is red`](https://github.com/cubbit/dittofs/issues?q=label%3Adevelop-red) issue lists
   what fails there, and `dt history --ci SUITE/TEST` shows the test's record.
3. **Check the cause.** A failure in a download, a package mirror, the runner's Docker or its disk
   is the infrastructure: re-run the job. The gate reads each cell's latest attempt.
4. **A new failure your change caused:** fix the code. A test written before the code it tests
   lands red with a known entry (`fix: planned`, its issue, a specific `message:`).
5. **"Passed unexpectedly":** your change fixed a known failure; remove its entry. If it only
   passes by chance, mark the entry `intermittent: true` and say how often it passes.
6. **"Unexpected skip" (exit 2):** a test skipped that the known file doesn't expect. Either
   something in the environment is missing, or the skip is real and needs an entry with its reason.
7. **A flaky test:** fix it (the shapes flakes take here and their fixes are in
   [testing-flaky.md](testing-flaky.md)). Don't add a retry, a sleep or a longer timeout. If the fix has to
   wait, quarantine it with an issue.

To run what CI ran, download the cell's artifact (`dt-run-<cell>-<attempt>`) and run
`test/harness/bin/dt report <dir>`, or run the cell yourself with `--ci`.

## CI

Every test workflow runs through `dt`, in [`.github/workflows/tests.yml`](../../.github/workflows/tests.yml).
Its `plan` job asks `dt plan` which cells the event's tier runs, then runs each cell on a runner
of its own with `dt run CELL --ci`. A new suite in the registry reaches CI with no workflow change.

| Event | Tier | Retries | Notes |
|---|---|---|---|
| Pull request | `pr` | none | Plans only what the diff touches (below) |
| Merge queue | `pr` | none | The whole `pr` tier, on the merged result |
| Push to `develop`, `main` | `merge` | 1 | Posts failures on develop (below) |
| Nightly (22:13 UTC, on `develop`, the default branch) | `nightly` | 1 | Posts failures on develop |
| Weekly (Saturday 02:13 UTC, on `develop`) | `nightly` | 1 | Plans `fuzz-weekly` alone, a `manual` suite; posts failures on develop ([Fuzzing](#fuzzing)) |
| Manual dispatch | chosen | none | Maintainers: `gh workflow run tests.yml -f tier=nightly -f suite=nfstest --ref BRANCH` |

**What a pull request runs.**

- **The `pr` tier**, minus what the diff can't affect. A change to documentation alone (`.md` and
  image files, anything under `docs/` but Go source, module and workspace files and
  `vendor/modules.txt`) plans no cells. The suites
  with `paths` (`e2e/kerberos` and `e2e/cross-protocol`) run only when the change touches their
  files. The `unit` cell tests only the packages the change touched, over two runners
  (`dt run unit --shard 1/2` and `2/2`).
- **Always:** Repo Checks, ShellCheck and the secret scan (gitleaks).
- **Unless the change is documentation alone:** Go Checks and CodeQL's `Analyze (go)`. On such a
  change Go Checks is skipped and `Analyze (go)` passes without analysing, in the merge queue too;
  both count as passed for the checks `develop` requires.
- **Blocking or not:** `e2e`'s options, `bench-smoke` and `unit/windows` don't block a pull
  request. Everything else does.
- **The data-path skip:** until the adapters serve the data path, `tests.yml` skips the suites
  that need it, on every run, a PR stacked on another branch included: the suites `wpts`,
  `smbtorture`, `clients` and `fio-verify`, the `badger-s3` cells of `pjdfstest`, `pynfs`,
  `cthon04` and `nfstest`, and the cells `e2e/cross-protocol` and `unit/windows`. It also skips
  `e2e/system`, which needs the dedicated host, whose own runs set its status. The
  other `e2e` cells and the `badger` cells run: the node serves what they mount. `bench-smoke`
  runs too: it mounts nothing.

**Required to merge** into `develop`:

- **Checks:** `gate` (green when every blocking cell passed), Go Checks, Repo Checks, ShellCheck,
  gitleaks and `Analyze (go)`.
- **Review and history:** one approving review, signed commits, and a branch up to date with its
  base. Merges are squash merges, through a merge queue.

The queue runs the whole `pr` tier again on the merged result. A check that fails there drops the
pull request from the queue and turns its auto-merge off.

**Commit messages.** The subject is a conventional commit, `type(scope): subject`, at most 100
characters. A `docs:` or `chore(release):` commit may change only documentation, since reviewers
skip its diff (Repo Checks' `commit-type-matches-diff.sh`).
Commits and pull request descriptions carry no AI attribution trailers (`no-ai-attribution.sh`).

**Comments and escape hatches say why.** Repo Checks fail a Go comment that names an issue, a pull
request or a plan's ID (`no-comment-references.sh`), and a `Skip()`, `SkipNow()` or empty skip
reason with no `// decision:` comment on its line or right above it (`skip-reasons.sh`). Go
Checks' golangci-lint fails a `//nolint` that does not name its linter and give its reason after
its own `//`: `//nolint:staticcheck // the reason` (nolintlint).

**Where the results are.**

- **The `gate` job's summary:** one page with every blocking cell's report.
- **Each cell's job:** its summary is its report, and its artifact `dt-run-<cell>-<attempt>`
  (`dt-non-blocking-...` for a non-blocking cell) holds its whole results directory except `bin/`
  and `tools/`. Artifacts last 90 days.
- **Annotations:** new failures, unexpected passes and cells that didn't run show on the pull
  request. Go Checks also annotates vet and golangci-lint findings.

**From a fork.**

- **Approval:** workflows on a pull request from a fork may wait for a maintainer's approval
  before they start.
- **Secrets:** no job on a pull request needs a secret, so a fork's pull request runs the whole
  `pr` tier.
- **Not on any pull request:** nightly cells, the `merge`-tier `e2e` cell, and the dedicated
  host's suites.

**Develop's health.**

- **The `develop is red` issue:** after each merge and nightly run on develop, dt keeps this one
  issue (label `develop-red`) up to date. It is open while anything fails and closed when nothing
  does. A cell that didn't run counts on its second run in a row.
- **Per-test issues:** a test that fails anew twice in a row gets an issue of its own, titled
  `CELL TEST fails on develop`.
- **Flaky issues:** a test that fails and then passes on the retry gets an issue of its own at once,
  titled `flaky: TEST: WHAT FAILS` and labelled `bug` and `flaky`, as the issue-opening rules ask.
  The test's open `flaky` issue gets each later run in its `Seen` and `Rate` instead, with no
  comment: the one that names the test or one of its subtests, in the record dt keeps in the body
  of an issue it opened, or else in its `Test:` field, or else, with no such field or one that
  names no test (below), in its title. A Go subtest with no issue of its own counts on its
  top-level test's, so on an issue that names any of the test's subtests, as
  `flaky: TestSoak/seed=2: ...` does. A run with more than 10 flaky tests posts to no issue and
  says so in its log. Develop stays green; the test's owner fixes it. A `Test:` field names no test
  when its first word, after one list mark if it has one (a word with no letter or digit and no `?`
  or `(`, such as `-`, `*`, `+`, `•`, `>` or `--`):
  - has no letter or digit, such as `?`, so a field of marks alone names none;
  - has a `(` before its first letter or digit, quoted or not, as `(see title)` has, unless the
    parenthesis holds a Go test's or subtest's name, as `(TestLstat)` does, which names that test;
  - is `unknown`, `n/a` or `none`, in any case and without the marks around it, such as quotes or a
    full stop;
  - is the form's `TestName`, left in place.
- **The CI Health comment:** pull requests from branches of this repository get a comment while
  develop is red.

**The dedicated host.** Some suites need more than a hosted runner gives: the system scenarios,
some of which need 110 GB of disk, and the nightly performance run. They run on a dedicated Linux
server outside GitHub Actions, which runs the `merge` tier on develop's new commits and the
`nightly` tier each night, sets the `system (dedicated)` commit status and files issues like the
hosted runs. No pull request code runs there. `dt plan --tier nightly` lists its cells under
place `dedicated`.

**How long it takes.** In November 2026 a merge-queue run took about 15 minutes (25 at the 90th
percentile), and a run after a merge about 23 minutes (30). The slowest `pr` cells are `unit`,
`pynfs` and the `wpts` and `smbtorture` shards, each 10 to 20 minutes.

**Coverage.** One scheduled run a week, `.github/workflows/coverage.yml`, instruments the go-json
base cells behind `dt run --coverage` — unit, integration, the base e2e cell (a covered `dfs`
built under `{bin}/cover`, with its counters in `GOCOVERDIR`) and the three tagged conformance
suites — and uploads the merged profile, under `codecov.yml`'s `full` flag, to the component
cards. It is a trend, not a gate, and no pull request or merge-group run measures coverage: with
`-race` a profile made some tests many times slower. `--coverage` drops `-race` to write a `set`
profile, so tests that skip under the race detector can run in that job; it is a coverage feed,
not the race gate. For one package's coverage, run `go test -cover ./pkg/<package>`.

**Weekly quality report.** The same weekly run posts a second message to the CI channel, right
after the coverage summary: `dt quality summary`, the 7 days before the run beside the 7 days
before those, each figure with its change. Nothing is stored between weeks: last week's figures
are read again each time.

| Figure | What it counts | Where it comes from |
| --- | --- | --- |
| Flaky tests | Of the test results of the week's nightly runs of `tests.yml` on develop, the share that failed (dt graded them new: they failed the retry too) or that failed and passed on the retry. A quarantined test that failed counts as flaky. A skip, a known failure and a cell skipped for needs are not results. An artifact that can't be read is counted as not read beside the rate, and a week with no result reads "not read", not 0%. | The nightly runs' `dt-run-*` artifacts, the blocking cells' first attempts, as `dt history --ci` reads them |
| Reverts | Of the pull requests merged into develop in the week, the share whose title's first word is `revert`: GitHub's `Revert "..."`, `Revert #N: ...` or the `revert` type. GitHub's revert of a revert lands the change again, so it is not one. | A search of the merged pull requests |
| Review rounds per merged pull request | The mean and the median, over the week's merged pull requests, of the commits someone other than the author, and not a bot, left a review on. The author's replies to threads are reviews too, and are left out; two reviewers of one commit are one round. | The merged pull requests' reviews |
| Bugs found after merge | The issues labelled `bug` closed in the week whose last close was a merged pull request's, with how many are also labelled `flaky` | A search of the closed `bug` issues, and each one's last close |
| `//nolint` directives | Comments that begin `//nolint` in the Go source | The checkout |
| Lint exclusion rules | The rules under `linters.exclusions.rules` (and an older configuration's `issues.exclude-rules`) of each `.golangci*.yml` or `.golangci*.yaml` at the root, the nightly G115 baseline included | The checkout |
| `time.Sleep` calls in tests | Calls to `time.Sleep` in `_test.go` files | The checkout |
| Skip calls in tests | Calls to `Skip`, `Skipf` and `SkipNow` in Go files that import `testing`, test helpers included | The checkout |
| Known failures, expected skips | The `fail` and the `skip` entries of every known file `test/suites.yaml` names | The checkout |
| Quarantined tests | The entries of `test/harness/quarantine.yaml` | The checkout |

The checkout's counts are taken at the last commit on develop's first-parent line before each
week's end, read from git rather than the working tree, so the job checks out develop's whole
history. Go files are read as the go tool reads packages: `testdata` and directories whose names
begin with `.` or `_` are left out, and a nested module's files count too. The nightly runs are read rather than every run after a merge
because each run read costs an API request per artifact, and a week of merge runs would pass the
workflow token's hourly limit. A part that can't be read, such as the API without a token, says so
in its place and the rest is still posted. To see the report for the current checkout:
`GITHUB_TOKEN=$(gh auth token) test/harness/bin/dt quality summary`; without a token, only the
baselines are counted.

## Fuzzing

`unit` runs every Go fuzz target's seeds, its `f.Add` inputs and its `testdata/fuzz/` files, as
plain tests. Past the seeds, two suites fuzz a fixed list of targets on develop:

- **Nightly, `fuzz`** (22:13 UTC): one serial cell, five minutes a target, two for the small
  ones, close to two hours in all: the storage stack's targets, the journal against its model,
  the NFS and SMB codecs' round trips, `FuzzCodec` in `internal/adapter/nfs/wire`,
  `nfs/ops/mount`, `nlm`, `nsm` and `cb`, and in `internal/adapter/smb/wire`, `smb/ops` and
  `smb/ops/ioctl`, the security descriptor's, `FuzzDescriptor` in `internal/adapter/translate`,
  the readers of an SMB1 `NEGOTIATE` and of an encrypted SMB message's header, and in
  `internal/adapter/gss` the messages of an NTLM sign-in, `FuzzNTLMMessage`, and SPNEGO's
  tokens, `FuzzSPNEGOToken`. `fuzz-engine` runs `FuzzEngine` for ten minutes beside it,
  non-blocking.
- **Weekly, `fuzz-weekly`** (Saturday 02:13 UTC): every target of `fuzz` for an hour, and the
  NFSv3 and NFSv4 codecs, DCE/RPC's `FuzzPDU`, `FuzzNDR`, `FuzzServices` and `FuzzLSARPC` in
  `internal/adapter/smb/dcerpc`, `FuzzCreateContexts`, `FuzzPath`, `FuzzACLFromDescriptor`,
  `FuzzGetReparsePoint` and `FuzzSetInfo` in `internal/adapter/smb/ops`, `FuzzCopyChunks` in
  `internal/adapter/smb/ops/ioctl` and `FuzzCreateMasks` in `internal/adapter/translate`, which run
  only here, all but the codecs because the nightly's cell is full. A target replays its seeds before
  it mutates, and
  the two codecs', each golden file once per codec, outlast the nightly's five minutes; the NFSv4 codec's
  148 thousand take most of an hour, so it fuzzes for two. One cell per owner and shard, the
  largest about four hours. The weekly schedule plans it alone and runs it at `nightly`, so its
  failures reach the develop-status issue as the nightly's do.

The list is [`test/fuzz-weekly/tests.txt`](../../test/fuzz-weekly/tests.txt): a line per target,
with `owner=`, who triages what the target finds, the package's main author in its git history,
and where a target runs longer, its own limit and `-fuzztime`. A weekly cell is named for its
owner (`fuzz-weekly/rif/shard-2`), and a failing weekly target prints its owner in the log. A
target joins with its line in `fuzz`, its line in the list, and, for a new owner, the owner in
`fuzz-weekly`'s `owner` axis. A line that fuzzes nothing fails: go test exits 0 when no fuzz test
matches its `-fuzz` pattern, when its package has no fuzz test or no test files left, or when the
target skips, so `dt` fails any command naming `-fuzz` that exits 0 without the fuzzer's
`fuzz: elapsed:` line in its output, and a renamed or deleted target turns the cell red rather
than passing. The weekly schedule's cron is written twice in `tests.yml`, in
`on.schedule` and in `WEEKLY_CRON`, and a test in dt's plan package fails when the two differ.

The journal target proves its reach in the nightly cell. Its line first runs the mutation canary
(`pkg/journal/fuzz_plant_test.go`, tag `journal_plant_fuzz`, also run by `unit/journal-plant`),
which wraps a real journal fixture with faults across the four oracle families — a skipped sync,
a lost, re-read, re-ordered or duplicated loss report, a leaked file or spare, and a burned
version spend on a refused or a successful call — and requires every mutant to fail on its own
oracle's message while the clean target passes. A mutant that stays green fails the cell, since it names a blind spot in the
harness rather than a pass. The line then fuzzes with `DITTOFS_FUZZ_STATS_DIR` set and checks the
run's report (`pkg/journal/fuzz_report_test.go`): per-op counts for every operation, restart-cap
hits, quiesce-bound hits, decode deaths (inputs whose decoded program carried no step), executed
inputs, duration, executions, baseline and corpus sizes. The cell fails when the run is cut short
before warmup or its duration floor, starts from an empty corpus, executes fewer inputs than the
floor, or lets any operation fall under its floor; the report and fuzz log stay under
`journal-fuzz/` in the cell's output. `unit` also replays every journal seed and committed
crasher twice and requires identical traces, bit-for-bit.

**Red nightly.** A target's owner is the `owner=` on its line in `tests.txt` (the journal's is
`didimelli`). A finding turns the nightly red until the owner fixes it or the change that caused
it is reverted; the owner opens a bug issue from the first failing run and follows **A finding**
below. Red may stand for at most two consecutive nightly runs (48 hours): by the third night the
fix is merged or the offending change is reverted. A run whose log contains an open refusal
(`open refused at recovery`) is counted in the journal report as `open_refusal_signature` and
fails the cell like any other failure: an open refusal is never accepted as expected, and the
generator does not filter it out.

**Oracle provenance.** Each journal-fuzz invariant is marked in `pkg/journal/fuzz_test.go` as
RFC-derived or model-agreement. `boundedStorage` is RFC-derived: RFC 1 §3.7 counts every
segment and spare at its cap, RFC 28 §2.2 fixes a segment at its cap, and checking the directory's
file count against `Segments` + `AllSpares` is the same ledger conservation. `lossesOnce` is
RFC-derived: RFC 1 §3.8 gives each loss event a sequence number so a poller sees every new event
or knows how many it missed, and RFC 1 §3.7 says a `Stats` read serves none. The step oracle
compares the journal with its model (model-agreement). The retry-spend rule in `journaltest` is
model-agreement: RFC 1 §4.3 fixes one version per write or draw and refuses at or above the
version limit, and §6 says a reserved write refused for want of a spare spends its version,
while a plain write's refused version is the journal's own behaviour; the model charges that
version from the target's reading of the counter, and any attempt — successful, refused or torn
— that spends more than one is failed as a multi-version burn by the rule's single independent
guard.

To fuzz one target as the campaign does, for an hour:
`test/harness/bin/dt run fuzz-weekly internal/adapter/nfs/ops/v3/FuzzCodec`.

**A finding.**

1. **Get the input.** The log prints `Failing input written to testdata/fuzz/<FuzzName>/<hash>`,
   and the cell's artifact (`dt-run-<cell>-<attempt>`) holds the file at its path in the
   repository, under the cell's output directory. The generated corpus is not kept between runs.
2. **Replay it.** Copy the file into the package's `testdata/fuzz/<FuzzName>/` and run
   `go test -run '^<FuzzName>/<hash>$' ./<package>/`. A model target such as `FuzzJournal`
   prints the failing program and shrinks it on this replay.
3. **Open one bug issue** per new failure, as
   [`issue-opening.instructions.md`](../../.github/instructions/issue-opening.instructions.md)
   asks, with the input and the replay command. dt gives a failure an issue of its own only at
   its second failing run in a row, a week later for `fuzz-weekly`, so the owner opens one from
   the first.
4. **Fix it and keep the input.** The fix commits the crasher under the package's
   `testdata/fuzz/<FuzzName>/`, where `unit` replays it on every change. An input that shows a
   false alarm in the target's own check is fixed in the target, and committed too.
5. **An input that doesn't replay** means the target depends on more than its input: a flaky
   target, fixed as [testing-flaky.md](testing-flaky.md) says.

## Git hooks

```bash
make setup-hooks                                 # or: test/harness/bin/dt hooks install
test/harness/bin/dt hooks install --container    # the same hooks, run in dtc: no Go needed on the host
test/harness/bin/dt hooks uninstall              # back to .githooks
test/harness/bin/dt hooks status
```

| Hook | Checks | Skip with |
|---|---|---|
| `pre-commit` | conflict markers, staged files over 1 MiB, `gofmt -s` on staged Go files, `go vet`, `go build`, golangci-lint (if installed), `go mod tidy -diff`, shellcheck on staged scripts | `DITTOFS_SKIP_CONFLICT`, `_BIGFILE`, `_GOFMT`, `_VET`, `_BUILD`, `_LINT`, `_TIDY`, `_SHELLCHECK` (each `=1`) |
| `commit-msg` | the commit will be signed (`-S`, `--gpg-sign` or `commit.gpgsign`, and no `--no-gpg-sign`); no AI attribution trailers, matched as `no-ai-attribution.sh` matches them; a conventional subject of at most 100 characters | `DITTOFS_SKIP_COMMITMSG=1` |
| `post-commit` | warns when the commit just made carries no signature; it never refuses | — |
| `pre-push` | builds the changed packages, and runs `dt run unit --packages` on those with tests, 2 packages at once with `GOMAXPROCS=4` unless set; one push per clone tests at a time, and a second waits for it (lock `.git/prepush.flock`, held by the hook shell alone and freed when it exits) | `DITTOFS_SKIP_PREPUSH=1` |

`git commit --no-verify` and `git push --no-verify` skip all but `post-commit`. In `--container` mode,
`commit-msg` and `post-commit` still run on the host, since they judge how the host's git signs. The pre-push hook compares
with `DITTOFS_PREPUSH_BASE` (default `origin/develop`); on a branch based on another branch, set
it to that branch.

## Writing tests

These rules apply to every new or changed test. They are the ones
[`CLAUDE.md`](../../CLAUDE.md#writing-tests) gives every contributor, agents included.

**A test must be able to fail.** Break the code it guards in a realistic way that still compiles,
and watch the test fail on its assertion. A test that has never failed is unverified. Tests that
can't fail are rejected: a type-shape assertion, a constant compared with its own literal, a check
the compiler already makes, a copy of the implementation's own table, a test that exercises only a
fake.

**No mocks, no stubs.** Needing one means the code is coupled to something it should take as an
argument. Put the logic in a function of its inputs and keep I/O in a thin layer at the edge, or
take the dependency as a small interface and test against a real implementation of it: the memory
metadata store, `t.TempDir()`, a listener on `127.0.0.1:0`, Badger in memory.
Three kinds of double are allowed ([RFC 29 §4.11](rfcs/rfc-29-test-harness.md#411-test-doubles) has
the reasoning):

1. An injected clock or seeded random source.
2. A verified in-memory implementation that lives with the interface's package and passes the same
   conformance suite as the production one.
3. Fault injection: a wrapper around a real implementation, or around kind 2, that fails, delays,
   tears or crashes on cue.

Banned: a canned stub written for one test, a recording or counting fake used to check which calls
were made, a double no conformance suite holds to the real implementation, and swapping a
package-level variable to replace behavior. A sink that only keeps what the code delivered is
fine, and so is a wrapper that records each call and passes it through, when that call is itself
the requirement.

**Synchronize on events, never on time.** Wait on a channel, a `sync.WaitGroup` or the condition
itself, with one generous timeout as a backstop. A duration the code waits on is advanced on an
injected clock, not slept.

**No fixed ports, paths or global state.** Bind to `127.0.0.1:0`, write under `t.TempDir()`, clean
up with `t.Cleanup`.

**Fix a flake, never retry it.** A flaky test is a race in the code or in the test. Quarantine
one you can't fix yet, with an issue. [`testing-flaky.md`](testing-flaky.md) lists the shapes
flakes take here, how to find each one and the fix the repo accepts.

**Assertions name what they check:** `got %v, want %v`, naming the field or operation.
Table-driven cases suit several inputs to one rule.

**By kind:**

- **Unit:** untagged and fast; `-short` on pull requests. Badger, under `t.TempDir()` or
  in memory, is a real implementation, so its tests run untagged.
- **Integration** (`-tags=integration`, `-p 1`): for a backend the host must provide, such as a
  KMIP server. External systems (a KDC, a domain controller, S3) are tested for real here; their
  parsing and logic are pure functions with unit tests. A missing backend is a skip that names the
  variable to set.
- **E2E** (`-tags=e2e`, root, kernel clients): only for what a real mount shows: client caching,
  the mount handshake, interoperation. A rule a unit or integration test can check belongs there.
- **Fuzz** every decoder of bytes from the wire or the disk. Assert an invariant (no panic, reads
  stay inside the buffer, a round trip decodes to the same value), and commit each crasher under
  `testdata/fuzz/<FuzzName>/`, where plain `go test` replays it.
- **Build tags:** a new tag goes into lint-go's `go vet -tags=` list in `test/suites.yaml`, or
  vet and the linter never see the file. Don't tag a file only to keep it out of `go test ./...`
  where `testing.Short()` would do.
- **New packages** come with a test file; Repo Checks' `new-package-tests.sh` fails a new package
  without one.

**Test the consumer.** When a fix carries a value from one layer to another, test where it's
used, not where it's produced: the value can be dropped again in between. Revert the fix and
watch the test fail on its assertion.

## Adding or changing a suite

A suite is an entry in [`test/suites.yaml`](../../test/suites.yaml). Every `dt` command checks the
whole registry when it loads, so a mistake fails fast with exit 3. The fields:

| Field | Meaning |
|---|---|
| `cmd` | The command: a string, `{sh: '...'}` for a shell line, or a list (every command runs even after one fails). Placeholders such as `{test}`, `{mount}`, `{bin}/dfs`, `{out}`, `{packages}` and `{base}` are filled in per cell |
| `format` | How results come back: `exit`, `go-json`, `junit`, `tap`, `subunit`, `trx` or `nfstest` |
| `tier` | `pr`, `merge`, `nightly` or `manual` (default `merge`) |
| `blocking` | Whether a failure blocks, overall or per tier (default true) |
| `needs` | What the machine must give: `linux`, `macos`, `windows`, `root`, `docker`, `podman`, `rpcbind`, `knfsd`, `nfs-client`, `smb-client`, `smbclient`, `nfs4-acl-tools`, `kerberos`, `dm-flakey`, `fio`, `gss-client`, `tcpdump`, `tshark`, `tlshd`, `host:dedicated`, `disk:N`, `port:N`, `service:NAME` |
| `needs_by_test` | Extra needs for the tests a glob matches, which then get a cell of their own |
| `fixture` | What dt starts: `server` (dfs or knfsd), `profile`, `nfs`, `smb`, `shares`, `users`, `kerberos`, `clients`, `reset: each` and more |
| `image`, `volumes`, `templates` | A container image to run the command in, its mounts, and config templates rendered into `{out}/config` |
| `tests`, `exclude`, `select` | The tests: a glob, a list or a `.txt` file of names with per-test limits and arguments; globs to leave out; per-tier selection |
| `matrix` | Axes and their values, each combination a cell |
| `options` | Named variants; each inherits the suite's fields and replaces the ones it sets |
| `shards` | Deal the tests over N cells |
| `timeout` | `test` and `cell` limits (defaults 30 and 60 minutes) |
| `known` | The known file |
| `packages` | For Go suites: a build `tag`, or package `patterns` |
| `env`, `args` | Environment and arguments, overall or per tier |
| `paths` | On pull requests, run only when the change touches these globs |
| `parallel` | May share a `--parallel` run (see [testing-parallel.md](testing-parallel.md)) |
| `job` | A fixed GitHub job name, for the three lint suites |

The checks that keep a suite honest:

- **Variants:** a variant is an option of its suite, not a new suite.
- **New needs:** a new need needs CI to install it. Under `--ci` an unmet need is "not run", and
  that turns the cell red.
- **Known files:** a suite with a `known` file appears in the table under
  [Conformance test suites](#conformance-test-suites). Run `test/harness/bin/dt docs` to rewrite
  that table, and commit the result. Repo Checks runs `dt docs --check`.
- **RFCs:** each RFC under `docs/internals/rfcs/` has one `**Suites.**` paragraph whose code spans
  name real suites, groups or options. The same check enforces it.
- **`parallel: true`:** set it only after the checks in [testing-parallel.md](testing-parallel.md).
- **Performance:** a performance suite tracks and doesn't block. Hosted runners are too noisy to
  gate on.

## The Go suites: unit, integration, e2e, operator

**Unit.**

```bash
test/harness/bin/dt run unit --tier merge         # every package, -race, no -short (as after a merge)
test/harness/bin/dt run unit --changed            # what a pull request runs
test/harness/bin/dt run unit --packages ./pkg/metadata/...,./internal/adapter/nfs/...
go test ./pkg/metadata/...                        # plain go test works for a quick loop
```

**Integration.**

```bash
test/harness/bin/dt services up kmip
test/harness/bin/dt services up localstack
test/harness/bin/dt run integration
test/harness/bin/dt run integration --kerberos    # against a real KDC, in Docker
test/harness/bin/dt run integration --mit-gss     # MIT's GSS initiator against the acceptor; needs gss-client
test/harness/bin/dt run integration --portmap     # Linux, with rpcbind running
test/harness/bin/dt run integration --ad-dc       # against a domain controller, in Docker (merge tier)
```

The stores are Badger, and FoundationDB for a cluster: add no new Postgres test. The suite runs
with `-p 1`, one package at a time.

**E2E.** It needs Linux, root, the kernel NFS and SMB clients, `nfs4-acl-tools`, `tcpdump`, `tshark`
and Localstack. On a Mac, `dt run e2e` goes to dtc once Localstack is up. Its `tls` option needs
`tlshd` too (below), which dtc lacks. The tests build on Linux and macOS only: each file's build
constraint is `e2e && unix`, so a Windows build leaves them out.

```bash
test/harness/bin/dt services up localstack
test/harness/bin/dt run e2e                                  # every test
test/harness/bin/dt run e2e TestNFSv4BasicOperations
test/harness/bin/dt run e2e --kerberos                       # Kerberos over NFS and SMB
test/harness/bin/dt run e2e --cross-protocol                 # NFS and SMB on the same files
test/harness/bin/dt run e2e --tls                            # xprtsec=tls, on a kernel with kernel TLS
test/harness/bin/dt run e2e --stress                         # nightly
test/harness/bin/dt run e2e --system                         # the system scenarios, on the dedicated host
test/harness/bin/dt run e2e --restart-drain                  # tar across a drained restart
test/harness/bin/dt run e2e --restart                        # nightly: NFSv4 recoveries
```

The tests whose names hold `Restart` restart the server under kernel clients, the NFSv4 ones waiting
out its grace, at least the 90 s lease, so the plain cell skips them and its `restart-drain` and
`restart` options run them.

The tests whose names hold `Kerberos` mount over `sec=krb5`, `krb5i` and `krb5p`, NFSv3 and NFSv4.1,
against a KDC in a container the framework starts, and copy each keytab out of it rather than
bind-mounting one in, so they run in dtc too. The framework starts `rpc.gssd` itself where systemd
does not run it, as in dtc.

The tests whose names start `TestTLS` mount over `xprtsec=tls` with certificates they make, and
start `tlshd` themselves, with a trust store of their own, so `tlshd` must be installed and not
running, and the kernel must have kernel TLS (`modprobe tls`). The plain cell skips them and the
`tls` option runs them. Docker Desktop's kernel, which dtc runs on a Mac, has no kernel TLS, so
`tlshd` could not finish a handshake there; dtc does not install it, and dt skips the option there.

The plain `e2e` cell runs after a merge and blocks there. Its `kerberos`, `cross-protocol` and
`tls` options run on pull requests that touch their files, without blocking. The suite sets
`DITTOFS_E2E_REQUIRE_KERBEROS=1`, so a missing prerequisite fails a test instead of skipping it.
The Go cells have no known file: a failing Go e2e test is fixed, not listed.

The system scenarios are the suite's `e2e/system` cells, which `dt run e2e/system` runs; a merge or
nightly run has both kinds. A Go test stays only for what no scenario can check:
[`testing-end-to-end.md`](testing-end-to-end.md) has the rows each covers, why each Go test stays,
and when one goes.

**Operator.** `dt run operator` runs the Kubernetes operator's `make test`, `make lint`,
`make manifests-verify` and a `kubectl kustomize` render, in `k8s/dittofs-operator/`. `make test`
downloads `setup-envtest` and the Kubernetes test binaries on first use.

## Conformance test suites

DittoFS is validated against established conformance suites for SMB and NFS. Each runs through
`dt` against a `dfs` built from your checkout, usually on the `badger-s3` profile, which needs
Localstack. The table comes from the registry:

<!-- conformance-suites:begin -->
<!-- Generated from test/suites.yaml by test/harness/bin/dt docs. Do not edit by hand. -->

| Suite | Protocol | Profiles | Variants | Tier | Known failures and skips |
|---|---|---|---|---|---|
| `journal-conformance` | none | none | none | `pr` | [`test/journal/known.yaml`](../../test/journal/known.yaml) |
| `engine-conformance` | none | none | none | `pr` | [`test/engine/known.yaml`](../../test/engine/known.yaml) |
| `engine-soak` | none | none | none | `pr` | [`test/engine/soak-known.yaml`](../../test/engine/soak-known.yaml) |
| `engine-soak/long` | none | none | none | `nightly` | [`test/engine/soak-known.yaml`](../../test/engine/soak-known.yaml) |
| `engine-offload` | none | none | none | `pr` | [`test/engine/offload-known.yaml`](../../test/engine/offload-known.yaml) |
| `engine-offload/long` | none | none | none | `nightly` | [`test/engine/offload-known.yaml`](../../test/engine/offload-known.yaml) |
| `syncer-fairness` | none | none | none | `pr` | [`test/syncer/fairness-known.yaml`](../../test/syncer/fairness-known.yaml) |
| `vfs-stress` | none | none | none | `pr` | [`test/vfs/stress-known.yaml`](../../test/vfs/stress-known.yaml) |
| `adapter-conformance` | none | none | none | `pr` | [`test/adapter/known.yaml`](../../test/adapter/known.yaml) |
| `pjdfstest` | NFS | `badger`, `badger-s3` | nfs: `3`, `4`, `4.1` | `pr` | [`test/posix/known.yaml`](../../test/posix/known.yaml) |
| `xfstests` | NFS | `badger` | none | `merge` | [`test/xfstests/known.yaml`](../../test/xfstests/known.yaml) |
| `pynfs` | NFS | `badger`, `badger-s3` | minor: `0`, `1` | `pr` | [`test/nfs-conformance/pynfs/known.yaml`](../../test/nfs-conformance/pynfs/known.yaml) |
| `pynfs/knfsd` | NFS | none | minor: `0`, `1` | `manual` | [`test/nfs-conformance/pynfs/known.yaml`](../../test/nfs-conformance/pynfs/known.yaml) |
| `pynfs/minor-2` | NFS | `badger` | minor: `2` | `pr` | [`test/nfs-conformance/pynfs/known.yaml`](../../test/nfs-conformance/pynfs/known.yaml) |
| `pynfs/kerberos` | NFS | `badger` | none | `pr` | [`test/nfs-conformance/pynfs/known.yaml`](../../test/nfs-conformance/pynfs/known.yaml) |
| `pynfs/reboot` | NFS | `badger` | minor: `0`, `1` | `nightly` | [`test/nfs-conformance/pynfs/known-reboot.yaml`](../../test/nfs-conformance/pynfs/known-reboot.yaml) |
| `wpts` | SMB | `badger-s3` | none | `pr` | [`test/smb-conformance/known.yaml`](../../test/smb-conformance/known.yaml) |
| `smbtorture` | SMB | `badger-s3` | none | `pr` | [`test/smb-conformance/smbtorture/known.yaml`](../../test/smb-conformance/smbtorture/known.yaml) |
| `smbtorture/kerberos` | SMB | `badger-s3` | none | `merge` | [`test/smb-conformance/smbtorture/known-kerberos.yaml`](../../test/smb-conformance/smbtorture/known-kerberos.yaml) |
| `cthon04` | NFS | `badger`, `badger-s3` | mount-options: `default`, `v3`, `v3-rdirplus`, `v3-nordirplus`, `v4.0`, `v4.1`, `v4.1-noac`, `v4.1-smallio` | `pr` | [`test/nfs-mount/cthon04/known.yaml`](../../test/nfs-mount/cthon04/known.yaml) |
| `nfstest` | NFS | `badger`, `badger-s3` | mount-options: `default`, `v3`, `v3-rdirplus`, `v3-nordirplus`, `v4.0`, `v4.1`, `v4.1-noac`, `v4.1-smallio` | `nightly` | [`test/nfs-mount/nfstest/known.yaml`](../../test/nfs-mount/nfstest/known.yaml) |
| `fs-fuzz` | none | none | none | `nightly` | [`test/fsfuzz/known-skip.yaml`](../../test/fsfuzz/known-skip.yaml) |
| `fs-fuzz/samba` | none | none | none | `nightly` | [`test/fsfuzz/known-skip.yaml`](../../test/fsfuzz/known-skip.yaml) |
| `fs-fuzz/knfsd` | none | none | nfs: `3` | `nightly` | [`test/fsfuzz/known-skip.yaml`](../../test/fsfuzz/known-skip.yaml) |
| `fs-fuzz/nfs` | NFS | `badger` | nfs: `3` | `nightly` | [`test/fsfuzz/known-skip.yaml`](../../test/fsfuzz/known-skip.yaml) |
| `perf-night` | none | none | none | `nightly` | [`bench/ditto/known.yaml`](../../bench/ditto/known.yaml) |
| `e2e/system` | none | none | none | `merge` | [`test/scenarios/known.yaml`](../../test/scenarios/known.yaml) |

From [`test/suites.yaml`](../../test/suites.yaml): its suites graded against a known file, and their options.
Each runs in its tier and the wider ones, `pr` then `merge` then `nightly`; a `manual` one only when asked.
<!-- conformance-suites:end -->

Each suite starts its own `dfs`, Localstack bucket prefix and mounts, and the container suites use
fixed container names and port 445. Run one at a time unless `--parallel` allows more: two `dt`
processes started by hand collide.

### pjdfstest (POSIX over NFS)

pjdfstest's `.t` files, run with `prove` over an NFS mount with client caching off
(`noac,sync,lookupcache=none`, and `nolock` on NFSv3), on NFSv3, v4 and v4.1.

```bash
test/harness/bin/dt run pjdfstest/badger-s3/3
test/harness/bin/dt run pjdfstest/badger-s3/4 chmod/00.t       # one test file
test/harness/bin/dt run pjdfstest chmod/00.t --parallel 3       # all three versions at once
```

Known failures: [`test/posix/known.yaml`](../../test/posix/known.yaml). Manual setup and the test
categories: [`test/posix/README.md`](../../test/posix/README.md).

### pynfs (NFSv4 protocol)

The NFSv4 suite that exercises the protocol itself rather than filesystem semantics: state,
sessions, owners, locking and wire error codes. It is its own NFSv4 client, so it needs no kernel
mount and no root, and it sends what a kernel client never would.

```bash
test/harness/bin/dt run pynfs/badger-s3/0      # NFSv4.0
test/harness/bin/dt run pynfs/badger-s3/1      # NFSv4.1
test/harness/bin/dt run pynfs --knfsd          # the same tests against the Linux kernel's NFS server (manual)
```

The `--knfsd` option tells an assertion no server satisfies from one DittoFS fails alone; a known
entry with `category: proto` and `fix: wontfix` needs that evidence. pynfs can't run single tests
through dt. Known failures: [`test/nfs-conformance/pynfs/known.yaml`](../../test/nfs-conformance/pynfs/known.yaml);
test codes and grading: [`test/nfs-conformance/pynfs/README.md`](../../test/nfs-conformance/pynfs/README.md).

### xfstests (filesystem operations over NFSv4.2)

xfstests's filesystem checks for operations the protocol suites do not reach: `SEEK_HOLE` and
`SEEK_DATA`, `copy_file_range`, `FICLONE`, hole punching, extended attributes and an NFSv4 ACL,
plus `fsstress` and `fsx`. It runs at the `merge` tier over NFSv4.2, mounting its test and scratch
exports as two subdirectories of the fixture's share.

```bash
test/harness/bin/dt run xfstests              # every selected test
test/harness/bin/dt run xfstests generic/285  # one test
```

Known failures: [`test/xfstests/known.yaml`](../../test/xfstests/known.yaml); selection, groups
and setup: [`test/xfstests/README.md`](../../test/xfstests/README.md).

### WPTS (Windows Protocol Test Suites)

The MS-SMB2 build verification tests from Microsoft's Windows Protocol Test Suites, run in their
container image against `dfs`.

```bash
test/harness/bin/dt run wpts/badger-s3
test/harness/bin/dt run wpts --in container    # from a Mac: port 445 keeps --in auto on the host
```

Known failures and expected skips: [`test/smb-conformance/known.yaml`](../../test/smb-conformance/known.yaml);
more in [`test/smb-conformance/README.md`](../../test/smb-conformance/README.md).

### smbtorture

The SMB2 tests listed in [`tests.txt`](../../test/smb-conformance/smbtorture/tests.txt), run in a
container, split over two shards, five minutes per test, with the share reset before each test.
Its `kerberos` option runs a few tests with Kerberos sign-in against a KDC dt starts.

```bash
test/harness/bin/dt run smbtorture/badger-s3                # both shards
test/harness/bin/dt run smbtorture/badger-s3/shard-1        # one
test/harness/bin/dt run smbtorture smb2.lock                # one test
test/harness/bin/dt run smbtorture --kerberos               # merge tier
```

Known failures: [`known.yaml`](../../test/smb-conformance/smbtorture/known.yaml) and
[`known-kerberos.yaml`](../../test/smb-conformance/smbtorture/known-kerberos.yaml).
`dt known baseline` keeps [`baseline-results.md`](../../test/smb-conformance/smbtorture/baseline-results.md)
current.

### cthon04 and nfstest (NFS mount options)

The other NFS suites mount with client caching and locking off, or don't mount at all. These two
mount the way a user would, through the kernel client, once per named option set: `default` (no
options, so NFSv4.2), `v3`, `v3-rdirplus` (every listing over READDIRPLUS), `v3-nordirplus` (every
listing over plain READDIR), `v4.0`, `v4.1`, `v4.1-noac` and `v4.1-smallio`. A failure points at
the options that caused it.

- **cthon04** (Connectathon): `basic`, `general`, `special` and `lock`, on every set, one minute
  per test. Every pull request; the two READDIR sets after a merge and nightly only.
- **nfstest:** `posix` and `dio` on every set, `cache` on `v3`, `lock` on `v3`, `v4.0` and `v4.1`,
  and `delegation` on the v4 sets, with a second client; 20 minutes per test. Nightly.

```bash
test/harness/bin/dt run cthon04/badger/v4.1         # a Linux host, as an ordinary user with passwordless sudo
test/harness/bin/dt run nfstest/badger/v3
```

Known failures: [`cthon04/known.yaml`](../../test/nfs-mount/cthon04/known.yaml) and
[`nfstest/known.yaml`](../../test/nfs-mount/nfstest/known.yaml); an entry's `where` names the sets
it holds on. The client setup, and how to compare with the Linux kernel's server
(`test/nfs-mount/nfstest/baseline-knfsd.sh`), are in [`test/nfs-mount/README.md`](../../test/nfs-mount/README.md).

### SMB clients

`clients` mounts a share with a real SMB client and runs `files.sh`, `rename.sh` and `s3.sh` from
[`test/clients/`](../../test/clients) on it: the Linux kernel client after a merge, and nightly SMB
2.1 (`--smb21`), macOS's client (`--macos`) and Windows' (`--windows`).

```bash
test/harness/bin/dt run clients/macos          # on a Mac, against the memory profile
```

### Spec citations

Code comments that cite a protocol specification section are checked against the specifications'
section lists by `go run ./test/spec-citations`, part of lint-go. The rules are in
[`test/spec-citations/README.md`](../../test/spec-citations/README.md).

### System scenarios

Each scenario in [`test/scenarios/`](../../test/scenarios/README.md) runs a DittoFS server in a
throwaway podman container, with SMB and NFS clients and faults such as an S3 outage or a crash.
Names follow `NN-what-size.sh`, the size bounding its run time (`xs` under 10 s up to `xxl`).
They are the `e2e` suite's `e2e/system` cells, beside its Go tests
([`testing-end-to-end.md`](testing-end-to-end.md)).

- **Where it runs:** `e2e/system` needs the dedicated host. Until RFC 22 serves SMB it runs
  only the NFS scenarios, `[0-8][0-9]-nfs-*.sh` after every merge to develop and
  `[0-9][0-9]-nfs-*.sh` each night (`select` in `test/suites.yaml`). It sets the
  `system (dedicated)` commit status.
- **A failed scenario's logs:** under the run's `e2e-system/failed/<scenario>/`, the last 4 MiB of each
  file.
- **Known failures:** [`test/scenarios/known.yaml`](../../test/scenarios/known.yaml). A failed
  scenario's message ends with where `setup.sh`'s `FAIL` line says it stopped, as `exited 1: line
  41: smbclient //127.0.0.1/used -c 'lcd /tmp; put u.bin'`, and each entry's `message:` names that
  line and the start of its command from the `: ` before them, as `: line 41: smbclient
  //127.0.0.1/used`.
- **To run one yourself,** on Linux with rootless podman 5.6 or later and bash 5:
  ```bash
  test/scenarios/setup.sh 01-*.sh
  ```
  The scenarios README shows how to do the same from Docker Desktop, in podman's container image.

## Performance and benchmarks

Performance is tracked, not gated: hosted runners are too noisy for a threshold.

- **`bench-smoke`:** a short run of the benchmark tool on every pull request, non-blocking.
- **`fio-verify`:** fio jobs over an NFS 4.1 mount (`fio-verify/smb` over SMB) with data
  verification, so a verify error fails the test. Nightly.
- **`perf-night`:** the full nightly performance run on the dedicated host.
- **`nfs-night`:** RFC 20 §6.10's end-to-end benchmark over NFS on the dedicated host, DittoFS
  against the kernel's NFS server: GETATTR and LOOKUP a second through the scripted client
  (`bench/ditto/nfsops`), fio's 1 MiB sequential throughput on NFSv3 and NFSv4.1 with `nconnect`
  1 and 4, a 4 KiB write's p99 under load and the load's writes a second, in order and at random
  offsets, and an untar of 10,000 files, scored apart from `perf-night`'s figure against its own
  7-day medians. Nightly, non-blocking; a flag fails nothing.
  Its `calibration` option runs the nights of the calibration week its noise band is built from,
  nightly in the cell's place for that week and manual after it; `bench/ditto/README.md` says how.
- **Go benchmarks:** `go test -bench=. -benchmem -run=^$ ./pkg/engine/`, the `manual`
  suites `engine-bench`, `vfs-bench`, `nfs-hotpath-bench`, `reconcile-bench`,
  `version-limit-probe-bench` and `nfs-adapter-bench`, and the `manual` option `carver-bench/corpus`.
- **The NFS adapter alone:** `nfs-adapter-bench` sends real requests over loopback, each NFSv3
  procedure and NFSv4.1 COMPOUND a client sends most, READ and WRITE at 4 KiB, 64 KiB and 1 MiB,
  through RPC framing, XDR, dispatch, the handler and the reply, against a null filesystem
  service whose READ answers in full. So its figures are the adapter's own cost, with no store
  or engine under it. Run it as `test/harness/bin/dt run nfs-adapter-bench`, or one case as
  `go test -run '^$' -bench '^BenchmarkAdapter$/nfs3-read-64KiB' -cpu 1,8 ./internal/adapter/nfs/`.
  Each case has two modes. `serial` is one connection with one request outstanding: its ns/op
  is the response time, timed on the client from send to the reply's arrival, and `p50-ns` and
  `p99-ns` are that time's percentiles. `parallel` puts each goroutine on a connection of its own
  (its own session for NFSv4.1): its ns/op is wall time over requests, the inverse of the
  throughput, so it falls as `-cpu` rises while the adapter scales. Parallel ns/op at `-cpu 1`
  near serial ns/op is expected; at `-cpu 8` it should fall well below it, and a case where it
  does not is one whose requests serialize somewhere in the adapter. Every reply is checked,
  so a case that stops answering OK fails the run instead of timing an error, and the unit test
  `TestEachAdapterCaseAnswersOK` checks every case once per change.
- **`nfs-hotpath-bench`:** `BenchmarkHotPath` (`internal/node`, tag `nfs_hotpath`) times NFS
  requests on one whole node with every layer real: the scripted client on loopback, the NFS
  adapter, `vfs.Service`, the engine, the journal and the metadata store over Badger, both syncing
  to `DITTOFS_BENCH_DIR` on the host's clock. It runs NFSv3's WRITE, WRITE+COMMIT, READ, CREATE,
  REMOVE, RENAME, SETATTR, GETATTR and LOOKUP, and NFSv4.1's WRITE, WRITE+COMMIT and READ. Each
  case runs serial (one connection, one request outstanding, reporting `p50-ns` and `p99-ns`) and
  parallel over 8 connections. `DITTOFS_BENCH_DIR=<dir> test/harness/bin/dt run nfs-hotpath-bench`
  runs ten counts at the full scale (`NFS_HOTPATH_BENCH_COUNT` changes the count) and writes
  `bench.txt` and `cpu.pprof` into the cell's results directory. Beside ns/op, each row carries the
  node's own series, read before and after the timed loop and divided by the runs: `nfs-ns/op` is
  the adapter's own time around the service call (every stage of `adapter_wire_seconds`),
  `engine-read-ns/op` the engine's reads, `lock-wait-ns/op` its contended file-state lock takes,
  `journal-sync-ns/op` and `syncs/op` the journal's syncs, and `retries/op` the requests answered
  retry-later while the journal made spares. A WRITE+COMMIT row adds the COMMIT's own
  `commit-p50-ns` and `commit-p99-ns`. The filesystem service, the engine's write and commit path,
  the journal's append and the metadata store have no timing series yet, so in a serial row ns/op
  less those figures is theirs and loopback's, along the request's own path. A parallel row's
  series sum each request's own time while its ns/op is wall time over the requests, so there
  the series can exceed ns/op and the subtraction does not hold. A journal sync in the background
  can fall in any row's window and count in it. The CPU profile splits the rest:
  `go tool pprof -http=localhost:0 cpu.pprof` opens it in a browser, and View > Flame Graph shows
  where the time goes. The profile is the whole binary's, the node's setup and the client's
  included; `-focus=internal/adapter/core` keeps the stacks of the requests the adapter served,
  and leaves out work the journal and the engine hand to goroutines of their own. The figures
  compare only against the same host's.

Writing a benchmark: measure only the operation. Do setup before `b.ResetTimer()`, call
`b.ReportAllocs()` on hot paths, and compare with `benchstat` over `-count=10` runs, or the count
the suite's plan sets, on the same machine, never against a number from another machine or from
inside Docker Desktop. The benchmark tool itself, `dfsbench`, is documented in
[`bench/README.md`](../../bench/README.md).

## Running DittoFS by hand

`dt stack` runs DittoFS and Localstack from the repository's `docker-compose.yml`, for poking at a
server by hand:

```bash
test/harness/bin/dt stack up            # dfs on badger-s3 with Localstack; --memory for the memory profile
test/harness/bin/dt stack mount         # NFSv3 at ~/mnt/dittofs-nfs and SMB at ~/mnt/dittofs-smb
test/harness/bin/dt stack status
test/harness/bin/dt stack logs
test/harness/bin/dt stack umount
test/harness/bin/dt stack down          # -v also removes its volumes
```

The stack publishes the API on `127.0.0.1:8080`, NFS on `12049` and SMB on `12445`, and creates a
development user for SMB. To mount a `dfs` you started yourself:

```bash
sudo mount -t nfs -o nfsvers=3,tcp,port=12049,mountport=12049 localhost:/export /mnt/test            # Linux
sudo mount -t nfs -o nfsvers=3,tcp,port=12049,mountport=12049,resvport localhost:/export /mnt/test   # macOS
```

## Real NFSv3 NLM lock testing (network-namespace isolation)

DittoFS coordinates byte-range locks across NFSv3 NLM, NFSv4 and SMB through a single
cross-protocol lock table (`pkg/openstate`). Proving this end to end with a
**real kernel NFSv3 client** (not the `nolock` mount option, which makes the kernel resolve locks
locally and never contact the server) takes a specific harness. This section explains why, and where
the tests that need it run.

### Why a single host is not enough

A kernel NFSv3 client discovers the server's NLM (lockd) port by asking rpcbind on port 111, a
location fixed by RFC 1833 with no client-side override. But the kernel's own lockd also registers
program 100021 with the local rpcbind. The moment an NFSv3 mount with locking activates on the same
host as DittoFS, the kernel lockd takes the 100021 mapping back, so the client sends its NLM
requests to the local kernel lockd instead of to DittoFS. A userspace NLM server and a kernel NFSv3
client's lockd can't share one rpcbind. Any userspace NFS server meets this; the usual answer, and
the one DittoFS uses, is to **isolate the client in a separate Linux network namespace**.

### Where it runs

`dt`'s fixture builds this isolation for the mount suites. The server stays on the host and
registers MOUNT and NLM with the host's rpcbind (`rpcbind: host`), and each client runs in a
network namespace of its own, with a private `/run`, its own rpcbind and its own `rpc.statd`
(`client: namespace`). `test/nfs-mount/netns.sh` builds the namespaces, and
[`test/nfs-mount/README.md`](../../test/nfs-mount/README.md) describes the layout. cthon04's lock
tests (`lock/tlocklfs`, `lock/tlock64`) and nfstest's `lock` module run there over NFSv3 mounts
that leave locking on, so their locks reach DittoFS's lock manager.

Each of these is a real failure mode for such a client:

- **`rpc.statd` must run in the client namespace.** Without a reachable NSM, the first lock fails
  with `SM_MON status 1`, then `NLM4_DENIED_NOLOCKS`. Take a warm-up lock first, so an NSM that
  isn't ready is never mistaken for a conflict.
- **Give each side its own rpcbind.** "failed to contact remote rpcbind" usually means a shared or
  misbound rpcbind.
- **Use IP addresses, not hostnames,** for the mount target and NSM: the two namespaces don't share
  name resolution.
- **DittoFS must register with the system rpcbind, with UDP on**; UDP carries NSM and
  `SM_NOTIFY`.

A lock conflict across protocols (an NLM lock against an NFSv4 `LOCK` or an SMB byte-range lock)
is the server's decision, so it is tested in process on the composed node, where the test reads
the status on the wire: RFC 21's NFS adapter plan, epic 16, runs the NLM-against-SMB rows once the
node serves SMB.

## Command reference

Every `dt` command with its usage line and flags, from dt's own command definitions. A command
shown with `[ARGS]` passes its arguments on, and its own `--help` lists them. `dt docs` writes this
section from dt's commands, and `dt docs --check`, in `lint-repo`, fails when it is out of date.

<!-- dt-commands:begin -->
<!-- Generated from dt's commands by test/harness/bin/dt docs. Do not edit by hand. -->

### `dt cleanup`

Stop everything the harness can leave running

```text
dt cleanup [ARGS]
```

### `dt completion`

Generate the autocompletion script for the specified shell

```text
dt completion
```

### `dt completion bash`

Generate the autocompletion script for bash

```text
dt completion bash
```

Flags:

```text
      --no-descriptions[=true|false]   disable completion descriptions
```

### `dt completion fish`

Generate the autocompletion script for fish

```text
dt completion fish [flags]
```

Flags:

```text
      --no-descriptions[=true|false]   disable completion descriptions
```

### `dt completion powershell`

Generate the autocompletion script for powershell

```text
dt completion powershell [flags]
```

Flags:

```text
      --no-descriptions[=true|false]   disable completion descriptions
```

### `dt completion zsh`

Generate the autocompletion script for zsh

```text
dt completion zsh [flags]
```

Flags:

```text
      --no-descriptions[=true|false]   disable completion descriptions
```

### `dt coverage`

Merge Go coverage profiles and summarise them by their component cards

```text
dt coverage
```

### `dt coverage merge`

Union coverage profiles, which must share a mode, into one profile

```text
dt coverage merge FILES... [flags]
```

Flags:

```text
  -o, --output string   where to write the merged profile
```

### `dt coverage summary`

Print the total and each component card's statement coverage, as Markdown or Slack text

```text
dt coverage summary FILE [flags]
```

Flags:

```text
      --config string   the codecov.yml whose component cards name the summary's rows (default "codecov.yml")
      --format string   md for the job summary, slack for the channel's text (default "md")
```

### `dt deadcode`

Check functions and methods no entry point or test can reach against test/deadcode/baseline.txt

```text
dt deadcode [flags]
```

Flags:

```text
      --update[=true|false]   rewrite test/deadcode/baseline.txt from the current findings
```

### `dt docs`

Write the testing guide's suite table from the registry and its command reference from dt's commands, or check them; check the RFCs' suites paragraphs; exit 1 on a difference

```text
dt docs [--check] [flags]
```

Flags:

```text
      --check[=true|false]   only check the suite table, the command reference and the RFCs' suites paragraphs, and exit 1 on a difference
```

### `dt doctor`

Which needs this machine meets, and how to meet the rest

```text
dt doctor
```

### `dt e2e`

dt run e2e

```text
dt e2e [ARGS...]
```

### `dt flaky`

Find the shapes that make a test flaky

```text
dt flaky
```

### `dt flaky scan`

List the lines of Go tests that look like a flaky shape, as FILE:LINE: SCENARIO: why, the scenarios of docs/internals/testing-flaky.md; with no PATH, the test files the branch adds or changes since --base. Suspects to read, not verdicts: exit 0 when every file was scanned, whether or not there are hits

```text
dt flaky scan [PATH...] [--base REF] [flags]
```

Flags:

```text
      --base string   with no PATH, scan the test files changed since the merge base with REF (default "origin/develop")
```

### `dt history`

Pass, fail, skip and flaky counts over past runs, with p50 and p90 durations: per suite, per test of SUITE, and each result of TEST

```text
dt history [SUITE[/TEST]] [flags]
```

Flags:

```text
      --branch string     with --ci, the branch whose runs of tests.yml are read (default "develop")
      --ci[=true|false]   read the last N runs of tests.yml on --branch, from their artifacts through the GitHub API, with the token in GITHUB_TOKEN, instead of this checkout's runs
      --last int          read the last N runs (default 10)
```

### `dt history diff`

Which cells and tests took longer or shorter between two runs of tests.yml, by workflow run ID, or between the older and the newer half of the last N on --branch, each test's median

```text
dt history diff [A B] [flags]
```

Flags:

```text
      --branch string    without run IDs, the branch whose runs of tests.yml are compared (default "develop")
      --floor duration   leave out tests whose time changed by less than this (default 100ms)
      --last int         without run IDs, compare the median of the older half of the last N runs with the newer half's (default 10)
      --top int          show at most N tests, the ones that took longer first; 0 shows all (default 30)
```

### `dt hooks`

Run git's hooks through the harness, on this machine or in the dtc container

```text
dt hooks [ARGS]
```

### `dt integration`

dt run integration

```text
dt integration [ARGS...]
```

### `dt known`

Work on the suites' known files

```text
dt known
```

### `dt known baseline`

Write a cell's results, the latest run's by default, as its baseline file (smbtorture's)

```text
dt known baseline SUITE/CELL [RUN]
```

### `dt known grade`

Grade a failure of TEST whose message is MESSAGE as dt run SUITE would: print its grade and issue, as "known #1234", and exit 0, or print "new" and exit 1

```text
dt known grade SUITE TEST MESSAGE [flags]
```

Flags:

```text
      --tier string   grade at tier T, or at the suite's own tier when wider, as dt run does (default "pr")
```

### `dt known import`

Convert a Markdown known-failure list into a known file, once

```text
dt known import FILE.md KNOWN.yaml [flags]
```

Flags:

```text
      --where string   AXIS=V,...: where the list's entries apply
```

### `dt known prune`

Remove the known entries that matched no failing or skipping test in the runs dt history reads

```text
dt known prune SUITE [flags]
```

Flags:

```text
      --branch string     with --ci, the branch whose runs of tests.yml are read (default "develop")
      --ci[=true|false]   read the last N runs of tests.yml on --branch, from their artifacts through the GitHub API, with the token in GITHUB_TOKEN, instead of this checkout's runs
      --last int          read the last N runs (default 10)
```

### `dt list`

Suites, options and groups, with their tier, format and needs, and whether they can run here

```text
dt list [flags]
```

Flags:

```text
      --json[=true|false]   print JSON
      --tier string         only the suites tier T runs
```

### `dt plan`

The cells a tier runs, each with its place; with --estimate, the tier's runner-minutes from dt history

```text
dt plan [flags]
```

Flags:

```text
      --base string             compare the branch with REF: a docs-only change plans nothing, and suites with paths run only when touched
      --branch string           with --ci, the branch whose runs of tests.yml are read (default "develop")
      --ci[=true|false]         read the last N runs of tests.yml on --branch, from their artifacts through the GitHub API, with the token in GITHUB_TOKEN, instead of this checkout's runs
      --docs-only-base string   compare a merge queue group with REF, its parent: on the pr tier a docs-only pull request plans nothing, and any other plans every cell
      --estimate[=true|false]   give each cell its p50 over the runs dt history reads, and the tier's runner-minutes, their sum
      --json[=true|false]       print JSON
      --last int                read the last N runs (default 10)
      --shard string            only shard I of N of the cells, as I/N
      --tier string             the tier to plan: pr, merge, nightly or manual (required)
```

### `dt quality`

The weekly quality report: flaky tests, reverts, review rounds, bugs found after merge and the baselines, each beside the week before

```text
dt quality
```

### `dt quality summary`

Print the past 7 days' quality figures beside the 7 days before's, as Markdown or Slack text: the nightly runs' flaky-test rate, the merged pull requests' revert rate and review rounds, the bug issues a merged pull request closed, and the checkout's baseline counts

```text
dt quality summary [flags]
```

Flags:

```text
      --branch string   the branch whose nightly runs and merged pull requests are read (default "develop")
      --format string   md for the job summary, slack for the channel's text (default "md")
      --md string       also write the report as Markdown to this file, as the job summary needs it
      --ref string      the commit whose first-parent history the baselines are counted along (default "HEAD")
      --until string    the end of the week reported, an RFC 3339 time (default now)
```

### `dt report`

Show a run, the latest by default: how each cell went, and its new failures; with --post, post them, and with --commit-status, set its commit's status

```text
dt report [RUN...] [flags]
```

Flags:

```text
      --commit-status string    set the commit status NAME on a run of develop's merge or nightly tier: success, failure or error from its exit status, with its test counts, with the token in GITHUB_TOKEN
      --failures[=true|false]   only the new failures
      --format string           text, md or json (default "text")
      --post strings            post the new failures of a tier run of develop, whose planned cells are CELL,..., to the develop-status issue, and give a test failing 2 runs in a row an issue of its own, and a flaky test one labelled flaky, with the token in GITHUB_TOKEN; a planned cell with no run didn't run
      --results string          where the runs are, relative to the checkout's root (default test/harness/results)
```

### `dt restart`

Ask the dt listening on SOCKET, while a cell's command runs, to restart the cell's server for the verb reboot or change its share's squash for the verb squash, and wait for its answer; any other verb is answered at once. The programs a cell's {restart} and {squash} name run it

```text
dt restart SOCKET VERB [ARG...]
```

### `dt run`

Run suites and write their results and logs; exit 0 when all passed, 1 when one failed, 2 when one didn't run

```text
dt run SUITE|GROUP[/CELL] [--OPTION] [TEST...] | --place P [flags]
```

Flags:

```text
      --ad-dc[=true|false]                        run the suite's ad-dc option
      --adapter-allocs[=true|false]               run the suite's adapter-allocs option
      --arm64[=true|false]                        run the suite's arm64 option
      --base string                               compare the branch with REF wherever a command uses {base}, instead of the base dt finds: origin/develop, or in CI the event's
      --calibration[=true|false]                  run the suite's calibration option
      --carver-allocs[=true|false]                run the suite's carver-allocs option
      --carver-rows[=true|false]                  run the suite's carver-rows option
      --changed[=true|false]                      where a suite's packages gives patterns, test only the packages with a change committed since the base: every one without a base, when go.mod, go.sum or go.work changed, or when a changed file outside .planning is in no package
      --ci[=true|false]                           an unmet need fails the run instead of skipping the cell, and new failures are annotated
      --corpus[=true|false]                       run the suite's corpus option
      --coverage[=true|false]                     write one set-mode profile over ./pkg/... and ./internal/... for a go-json cell's first pass (a base root cell profiles its covered dfs), merging to <out>/coverage.txt; drops -race and runs on the host
      --cross-protocol[=true|false]               run the suite's cross-protocol option
      --engine-allocs[=true|false]                run the suite's engine-allocs option
      --in string                                 where the run happens: host, container (dtc) or auto, which moves it to dtc when a cell needs what only the container gives (default auto, host with --ci)
      --journal-conformance-norace[=true|false]   run the suite's journal-conformance-norace option
      --journal-index[=true|false]                run the suite's journal-index option
      --journal-plant[=true|false]                run the suite's journal-plant option
      --json[=true|false]                         print the run's results on stdout as dt report --format json does, once the run ends, and the rest on stderr
      --kdc[=true|false]                          run the suite's kdc option
      --kerberos[=true|false]                     run the suite's kerberos option
      --knfsd[=true|false]                        run the suite's knfsd option
      --long[=true|false]                         run the suite's long option
      --macos[=true|false]                        run the suite's macos option
      --minor-2[=true|false]                      run the suite's minor-2 option
      --mit-gss[=true|false]                      run the suite's mit-gss option
      --nfs[=true|false]                          run the suite's nfs option
      --nfs-pipeline-bench[=true|false]           run the suite's nfs-pipeline-bench option
      --nightly[=true|false]                      run the suite's nightly option
      --no-color[=true|false]                     don't color the results, as NO_COLOR set does; without either, they're colored on a terminal
      --node-clone[=true|false]                   run the suite's node-clone option
      --only strings                              run only these suites of the group
      --packages strings                          test only these packages, where a suite's commands take {packages}: they replace the patterns and --changed's selection
      --parallel int                              run up to N cells at once; cells that conflict, as two on one fixed port, still run one at a time (default 1)
      --place string                              run the cells of the tier that dt plan gives place P, as the dedicated host does; that place's host need is met
      --portmap[=true|false]                      run the suite's portmap option
      --reboot[=true|false]                       run the suite's reboot option
      --remote-allocs[=true|false]                run the suite's remote-allocs option
      --restart[=true|false]                      run the suite's restart option
      --restart-drain[=true|false]                run the suite's restart-drain option
      --results string                            where results go, relative to the checkout's root (default test/harness/results)
      --retry int                                 run each test that failed new again, up to N times: a pass on a retry is flaky
      --s3-allocs[=true|false]                    run the suite's s3-allocs option
      --samba[=true|false]                        run the suite's samba option
      --second-user[=true|false]                  run the suite's second-user option
      --shard string                              test only shard I of N of the packages, as I/N, where a suite's packages gives patterns: dealt by a hash of the import path, after --changed or --packages narrowed them; the cell is named CELL/shard-I
      --skip strings                              skip these suites of the group
      --smb[=true|false]                          run the suite's smb option
      --smb21[=true|false]                        run the suite's smb21 option
      --smoke[=true|false]                        run the suite's smoke option
      --stress[=true|false]                       run the suite's stress option
      --stress-scenarios[=true|false]             run the suite's stress-scenarios option
      --system[=true|false]                       run the suite's system option
      --tier string                               run at tier T, or at a suite's own tier when wider: it sets args, env and select (default "pr")
      --tls[=true|false]                          run the suite's tls option
      --transform-allocs[=true|false]             run the suite's transform-allocs option
      --vfs-allocs[=true|false]                   run the suite's vfs-allocs option
      --whole-tree[=true|false]                   run the suite's whole-tree option
      --windows[=true|false]                      run the suite's windows option
```

### `dt score`

Score a run's conformance cells: the share of tests that passed, by protocol and cell, and the change since a previous run

```text
dt score [RUN...] [flags]
```

Flags:

```text
      --ci[=true|false]    compare with the newest recent scheduled run of tests.yml on develop that has a readable conformance result, through the GitHub API with the token in GITHUB_TOKEN
      --format string      one of text, md, slack, slack-thread, json (default "text")
      --link string        a URL the slack formats end with, to the full report (CI passes the run summary's URL)
      --md string          also write the report as Markdown to this file, as the job summary needs it
      --planned strings    the conformance and nightly-check cells the run planned; one no run wrote is listed as not run
      --previous strings   compare with these runs, as RUN names or paths
      --results string     where the runs are, relative to the checkout's root (default test/harness/results)
```

### `dt services`

Start, stop or show the services the suites use: localstack, kmip

```text
dt services [ARGS]
```

### `dt stack`

Start, stop, show or mount the compose stack: a server with its S3 on Localstack

```text
dt stack [ARGS]
```

### `dt unit`

dt run unit

```text
dt unit [ARGS...]
```

<!-- dt-commands:end -->

## Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `dt list` or `dt doctor` takes about 30 s | Docker Desktop is stuck. Restart it |
| A cell is skipped, or "not run", on your machine | A need isn't met. `dt doctor` and `dt list` say which and how to meet it; for a Linux need on a Mac, start Docker so `--in auto` can use dtc |
| `--in auto` stays on the host and the cell doesn't run | A service it needs is down on the host (`dt services up localstack`), or it needs a fixed port (`wpts`, `smbtorture`): use `--in container` |
| `clients/macos` doesn't run | No IPv4 address on an interface that is up: connect to a network |
| "nix isn't installed" | On a Linux host the conformance tools come from Nix. Install it, or run in dtc |
| `cthon04` or `nfstest` refused in dtc | They run only on a Linux host, as an ordinary user with passwordless sudo |
| A cell "didn't start" or isn't run after about 5 minutes | Fixture setup (building dfs, starting it, pulling an image, building the KDC) has 5 minutes. Pull the suite's images and warm the Go cache first, then run again |
| A mount is left behind | dt prints the `sudo umount -f -l /tmp/dt...` to run |
| `--changed` tests nothing | It sees committed changes only, against `origin/develop`: commit, and `git fetch origin develop` |
| "passed unexpectedly" | A known failure passes: remove its entry (see [When a test fails](#when-a-test-fails)) |
| "unexpected skip", exit 2 | A test skipped that the known file doesn't expect: fix the environment, or add an expected skip with its reason |
| Repo Checks fails on `dt doctor` | A quarantine entry has expired: fix the test, or renew the entry with its issue |
| Repo Checks fails on `dt docs --check` | The suite table or the command reference is out of date: run `test/harness/bin/dt docs` and commit |
| gofmt differences you didn't make | A Go release other than 1.26: set `GOTOOLCHAIN=go1.26.12` |
| The disk fills up | `test/harness/results/` is never pruned: delete old runs; `dt cleanup --volumes`; `dtc clean` |
| CI fails in a download, the package mirror, the runner's Docker or its disk | Infrastructure, not your change: re-run the job |
| Your pull request left the merge queue | A check failed on the merged result, and auto-merge is off. Find out why, then queue it again |

## Further reading

- [RFC 29: the test harness](rfcs/rfc-29-test-harness.md), the design and its reasons.
- [`testing-windows.md`](testing-windows.md): the manual checklists for real Windows applications, over SMB and NFS.
- [`testing-parallel.md`](testing-parallel.md): when a suite may run beside others.
- [`testing-flaky.md`](testing-flaky.md): the flaky test catalogue, from the repo's closed flaky issues.
- [`testing-end-to-end.md`](testing-end-to-end.md): the system scenarios against the Go e2e tests,
  row by row, and why each Go test stays.
- [`test/suites.yaml`](../../test/suites.yaml): the registry itself.
- [`test/harness/demo/`](../../test/harness/demo/README.md): a ten-step terminal demo of `dt`,
  and the player it runs on.
- Per-suite details: [`test/posix/`](../../test/posix/README.md),
  [`test/nfs-conformance/pynfs/`](../../test/nfs-conformance/pynfs/README.md),
  [`test/nfs-mount/`](../../test/nfs-mount/README.md),
  [`test/smb-conformance/`](../../test/smb-conformance/README.md),
  [`test/scenarios/`](../../test/scenarios/README.md),
  [`test/pcap-corpus/`](../../test/pcap-corpus/README.md), [`bench/`](../../bench/README.md).
