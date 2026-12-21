#!/bin/sh
# Lab only: B5 overwrite x3 with the sync recorder, on a bench dir that is removed at the end.
set -u
d=${DITTOFS_BENCH_DIR:-$(mktemp -d "$PWD/.benchdir.XXXXXX")}
export DITTOFS_BENCH_DIR=$d
go test -p=1 -tags=engine_bench -run '^$' -bench 'BenchmarkB5/overwrite' \
	-benchtime=1x -count=3 -timeout=50m -v ./internal/vfs/integration/
rc=$?
rm -rf "$d"
exit $rc
