#!/usr/bin/env bash
# Runs the test suites on each target framework, with io_uring and on the worker-thread engine, and fails unless every
# run accounted for every test. vstest prints "Passed!" even when the test host died and took a whole class with it
# ("Test Run Aborted"): the tests are counted first (--list-tests), and each run must report that total, no failure and
# no abort. With FILTER set, the total is not checked.
#
# tools/linux/test.sh [frameworks...]   (default: net10.0 net11.0)
#   ENGINES="uring threads" (default both; threads on macOS, which has nothing else), FILTER="FullyQualifiedName~EdgeTests"
#   PROJECTS="tests/Evariops.IO.Rings.Kestrel.Tests" (default: that one, tests/Evariops.IO.Rings.Tests and
#   tests/Evariops.IO.Rings.Transport.Tests)
#   A machine without io_uring runs ENGINES=threads: the run for io_uring fails there (it would pass on the threads)
#   RUNTIME_ASYNC=1: the build compiled with runtime async (-p:RuntimeAsync=true, net11.0 only, in bin/rtasync)
#   HANG_DUMP=mini (or full): keep the memory of a test host that hangs, in TestResults (default none: CI's files are public)
#   NO_BUILD=1: run what is built. By default each framework is built first (incremental): the runtime-async build
#   has its own folders, which a plain build does not touch, and a run once tested a build from before the last commit.
set -uo pipefail
cd "$(dirname "$0")/../.."
export DOTNET_CLI_UI_LANGUAGE=en VSLANG=1033 # the summary and the list of tests are read in English
PROJECTS=${PROJECTS:-tests/Evariops.IO.Rings.Tests tests/Evariops.IO.Rings.Transport.Tests tests/Evariops.IO.Rings.Kestrel.Tests}
FRAMEWORKS=${*:-net10.0 net11.0}
if [ "$(uname -s)" = Darwin ]; then ENGINES=${ENGINES:-threads}; else ENGINES=${ENGINES:-uring threads}; fi
FILTER=${FILTER:-}
HANG_DUMP=${HANG_DUMP:-none}
PROPS=()
[ "${RUNTIME_ASYNC:-0}" = 1 ] && PROPS=(-p:RuntimeAsync=true)
# Not every macOS has timeout(1): --blame-hang-timeout and the caller's own limit are left without it
TIMEOUT=()
command -v timeout > /dev/null && TIMEOUT=(timeout 1200)
failed=0

# ${array[@]+"${array[@]}"}: with set -u, the bash of macOS (3.2) takes an empty array for an unset variable
for PROJECT in $PROJECTS; do
for framework in $FRAMEWORKS; do
  run="${PROJECT##*/} $framework"
  if [ "${NO_BUILD:-0}" != 1 ] && ! dotnet build "$PROJECT" -c Release -f "$framework" ${PROPS[@]+"${PROPS[@]}"} -nologo -v q > /dev/null; then
    echo "$run: FAILED (build)"
    failed=1
    continue
  fi
  for engine in $ENGINES; do
    # Each run names its engine: a run for io_uring that got the worker threads fails (EngineTests), not passes
    if [ "$engine" = threads ]; then
      export EVARIOPS_IO_RINGS_DISABLEIOURING=1 EVARIOPS_IO_RINGS_TEST_ENGINE=threads
    else
      unset EVARIOPS_IO_RINGS_DISABLEIOURING
      export EVARIOPS_IO_RINGS_TEST_ENGINE=io_uring
    fi
    expected=-1
    if [ -z "$FILTER" ]; then # counted for each engine: a theory that is skipped counts for one test, whatever its data
      expected=$(dotnet test "$PROJECT" -c Release --no-build -f "$framework" ${PROPS[@]+"${PROPS[@]}"} --list-tests 2>&1 \
        | sed -n '/The following Tests are available:/,$p' | tail -n +2 | grep -c '^    [^ ]')
    fi
    args=(test "$PROJECT" -c Release --no-build -f "$framework" ${PROPS[@]+"${PROPS[@]}"} --blame-hang-timeout 2m --blame-hang-dump-type "$HANG_DUMP")
    [ -n "$FILTER" ] && args+=(--filter "$FILTER")
    output=$(${TIMEOUT[@]+"${TIMEOUT[@]}"} dotnet "${args[@]}" 2>&1)
    if [ -n "$FILTER" ] && printf '%s\n' "$output" | grep -a -q 'No test matches the given testcase filter'; then
      echo "$run $engine: no test matches"
      continue
    fi
    summary=$(printf '%s\n' "$output" | grep -a -E '(Passed|Failed)! +- +Failed: +[0-9]+, +Passed: +[0-9]+, +Skipped: +[0-9]+, +Total: +[0-9]+' | tail -1)
    problems=""
    if [ -z "$summary" ]; then
      problems="no summary line"
    else
      fails=$(printf '%s' "$summary" | sed -E 's/.*Failed: +([0-9]+),.*/\1/')
      total=$(printf '%s' "$summary" | sed -E 's/.*Total: +([0-9]+),.*/\1/')
      [ "$fails" != 0 ] && problems="$problems $fails failed;"
      [ "$expected" -ge 0 ] && [ "$total" != "$expected" ] && problems="$problems total $total, expected $expected;"
    fi
    printf '%s\n' "$output" | grep -a -q -E 'Test Run Aborted|active test run was aborted|Test host process crashed' && problems="$problems test run aborted;"
    if [ -z "$problems" ]; then
      echo "$run $engine: OK ($(echo "$summary" | sed -E 's/ +- +Evariops.*//' | tr -s ' '))"
    else
      failed=1
      echo "$run $engine: FAILED ($problems )"
      # The whole of each failure: cut after three lines, a comparison of strings lost what the test had got
      printf '%s\n' "$output" | grep -a -E '^\s+Failed |Test Run Aborted|crashed' -A25 | head -200
    fi
  done
done
done

exit $failed
