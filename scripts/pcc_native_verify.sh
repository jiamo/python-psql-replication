#!/usr/bin/env bash
# Compile a verification program with pcc (strict no-libpython, self backend)
# and run the native executable against Docker PostgreSQL next to the
# CPython reference run of the same unchanged file.
#
# Usage:
#   scripts/pcc_native_verify.sh [--auth trust|scram] [--sslmode disable|require|verify-full]
#   scripts/pcc_native_verify.sh --soak [SECONDS]
#   scripts/pcc_native_verify.sh --compile-only
#
# Default: --auth trust --sslmode disable with scripts/live_verify_async.py.
# --soak runs scripts/soak_async.py for SECONDS (default 300) on each runtime
# and samples the process RSS. --compile-only stops after the native build.
#
# Host guard (macOS): a full vnode table (`vnode: table is full`, ENFILE)
# stops launchd from paging in mapped files and panics the host. The script
# refuses to start below PPSQL_VNODE_MIN_FREE_PCT (default 25) percent of
# kern.maxvnodes free, interrupts the compile below half that share, and never
# retries after ENFILE.
#
# Environment:
#   PCC_CHECKOUT      pcc checkout or linked worktree to compile with (default ~/my/pcc);
#                     it must contain pcc 014409802
#   PCC_GATEWAY_CHECKOUT  trusted pcc-gateway source for the verify-full test
#                        provider (default: sibling of PCC_CHECKOUT)
#   PCC_OPENSSL_PREFIX   optional system provider prefix on other hosts
#   PCC_TLS_PROVIDER_LIBRARY / PCC_TLS_PROVIDER_SHA256  use a pinned prebuilt pair
#   PPSQL_NATIVE_DIR  build/output directory (default build/pcc-native)
#   PPSQL_VNODE_MIN_FREE_PCT  minimum free vnode share to start (default 25)
#   PPSQL_VNODE_STOP_FREE_PCT free share that interrupts the compile (default half the minimum)
set -euo pipefail

auth=trust
sslmode=disable
soak=""
compile_only=""
while [ $# -gt 0 ]; do
    case "$1" in
        --auth) auth="$2"; shift 2 ;;
        --sslmode) sslmode="$2"; shift 2 ;;
        --soak)
            soak=300
            if [ $# -gt 1 ] && [[ "$2" =~ ^[0-9]+$ ]]; then soak="$2"; shift; fi
            shift ;;
        --compile-only) compile_only=1; shift ;;
        *) echo "unknown option: $1" >&2; exit 2 ;;
    esac
done
case "$auth" in trust|scram) ;; *) echo "--auth must be trust or scram" >&2; exit 2 ;; esac
case "$sslmode" in disable|require|verify-full) ;; *) echo "--sslmode must be disable, require or verify-full" >&2; exit 2 ;; esac

cd "$(dirname "$0")/.."
repo=$(pwd)
pcc=${PCC_CHECKOUT:-$HOME/my/pcc}
out_root=${PPSQL_NATIVE_DIR:-$repo/build/pcc-native}
program=scripts/live_verify_async.py
if [ -n "$soak" ]; then program=scripts/soak_async.py; fi
name=$(basename "$program" .py)

# --------------------------------------------------------- host vnode guard
# Headroom is what the kernel can still hand out: never-allocated slots
# (maxvnodes - num_vnodes) plus allocated vnodes on the free list.
vnode_free_pct() {
    if [ "$(uname)" != Darwin ]; then echo 100; return; fi
    local num free max
    num=$(sysctl -n kern.num_vnodes)
    free=$(sysctl -n kern.free_vnodes)
    max=$(sysctl -n kern.maxvnodes)
    echo $(( (max - num + free) * 100 / max ))
}
min_free_pct=${PPSQL_VNODE_MIN_FREE_PCT:-25}
stop_free_pct=${PPSQL_VNODE_STOP_FREE_PCT:-$(( min_free_pct / 2 ))}
require_vnode_headroom() {  # stage
    local pct
    pct=$(vnode_free_pct)
    if [ "$pct" -lt "$min_free_pct" ]; then
        echo "STOP: only ${pct}% of kern.maxvnodes is free before $1; refusing heavy work." >&2
        echo "      Report the largest holder to the maintainer; do not retry." >&2
        exit 3
    fi
    echo ">> vnode headroom before $1: ${pct}% free"
}
require_vnode_headroom start

# ---------------------------------------------------------------- identity
# The native client needs hmac digestmod, hashlib.pbkdf2_hmac and
# json.loads(bytes), which landed in pcc 014409802.
pcc_min_rev=${PPSQL_PCC_MIN_REV:-014409802}
if ! git -C "$pcc" merge-base --is-ancestor "$pcc_min_rev" HEAD 2>/dev/null; then
    echo "ERROR: $pcc does not contain pcc $pcc_min_rev (stdlib hmac/pbkdf2/json-bytes fixes)." >&2
    echo "       Update that checkout or set PCC_CHECKOUT to one at or after it." >&2
    exit 2
fi
pcc_rev=$(git -C "$pcc" rev-parse HEAD)
pcc_changes=$(git -C "$pcc" status --porcelain | wc -l | tr -d ' ')
key=$(
    {
        echo "$pcc_rev"
        git -C "$pcc" diff HEAD
        git -C "$pcc" ls-files -z --others --exclude-standard \
            | (cd "$pcc" && xargs -0 cat 2>/dev/null) || true
        cat ppsqlreplication/*.py "$program"
    } | shasum -a 256 | cut -c1-16
)
out="$out_root/$key"
binary="$out/$name"
mkdir -p "$out"
echo ">> pcc checkout: $pcc"
echo ">> pcc revision: $pcc_rev (changed paths: $pcc_changes)"
echo ">> input key: $key"

# ----------------------------------------------------------------- compile
if [ -x "$binary" ]; then
    echo ">> reusing $binary"
else
    echo ">> compiling $program with pcc (self backend, --python-libpython off)"
    require_vnode_headroom compile
    # The watchdog refuses to overwrite earlier records; keep only this attempt's.
    rm -f "$binary.tmp" "$out"/compile.*
    (
        cd "$pcc"
        exec uv run python scripts/run_process_tree_sample.py --performance-lock \
            --timeout 1800 --interval 1 --auto-tree-rss-ceiling-bytes 8589934592 \
            --cwd "$pcc" --result "$out/compile.result.json" --samples "$out/compile.samples.tsv" \
            --stdout "$out/compile.stdout" --stderr "$out/compile.stderr" \
            -- env PCC_PACKAGE_SITE="$repo" uv run pcc "$repo/$program" -o "$binary.tmp"
    ) > "$out/compile.driver.log" 2>&1 &
    compile_pid=$!
    low_vnodes=""
    while kill -0 "$compile_pid" 2>/dev/null; do
        pct=$(vnode_free_pct)
        if [ "$pct" -lt "$stop_free_pct" ]; then
            low_vnodes=$pct
            echo "STOP: kern.free_vnodes fell to ${pct}% during the compile; interrupting the watchdog." >&2
            # SIGINT makes the watchdog terminate its own process tree; repeat it
            # in case the watchdog had not installed its handler yet. Never
            # SIGTERM the watchdog: that would orphan the compile's process group.
            for _ in $(seq 60); do
                kill -0 "$compile_pid" 2>/dev/null || break
                pkill -INT -f "run_process_tree_sample.py.*$out/compile.result.json" || true
                sleep 1
            done
            if kill -0 "$compile_pid" 2>/dev/null; then
                echo "ERROR: the compile watchdog (pid $compile_pid) is still running; stop it by hand." >&2
            fi
            break
        fi
        sleep 2
    done
    wait "$compile_pid" || true
    if [ -n "$low_vnodes" ]; then exit 3; fi
    if grep -q -E 'ENFILE|Too many open files in system' "$out/compile.stderr" 2>/dev/null; then
        echo "STOP: the compile hit ENFILE (host vnode table full). Do not retry;" >&2
        echo "      report the largest vnode holder to the maintainer." >&2
        exit 3
    fi
    if [ ! -x "$binary.tmp" ]; then
        echo "ERROR: pcc did not produce $binary.tmp" >&2
        if [ -f "$out/compile.stderr" ]; then
            grep -v -E 'changed=(True|False) seconds=' "$out/compile.stderr" | tail -40 >&2 || true
        else
            # The watchdog stopped before launching pcc (for example, another
            # session holds the performance lock); its reason is in the driver log.
            tail -5 "$out/compile.driver.log" >&2 || true
        fi
        exit 1
    fi
    mv "$binary.tmp" "$binary"
    python3 -c 'import json,sys; d=json.load(open(sys.argv[1])); print(">> compiled in %.0fs, peak tree RSS %.2f GiB" % (d["elapsed_s"], d["peak_tree_rss_bytes"] / 2**30))' \
        "$out/compile.result.json"
fi

# ------------------------------------------------------ dynamic dependencies
if [ "$(uname)" = Darwin ]; then
    deps=$(otool -L "$binary" | tail -n +2 | awk '{print $1}')
    extra=$(echo "$deps" | grep -v -x '/usr/lib/libSystem.B.dylib' || true)
else
    deps=$(ldd "$binary" | awk '{print $1}')
    extra=$(echo "$deps" | grep -v -E '^(linux-vdso|linux-gate)|^/?.*(ld-linux[^/]*|libc|libm|libpthread|libdl|librt)\.so' || true)
fi
echo ">> dynamic dependencies: $(echo $deps)"
if [ -n "$extra" ]; then
    echo "ERROR: unexpected dynamic dependencies: $extra" >&2
    exit 1
fi
if [ -n "$compile_only" ]; then
    echo ">> compile-only: $binary"
    exit 0
fi

# ------------------------------------------------------------------ database
require_vnode_headroom database
# shellcheck source=scripts/verify_db.sh
. scripts/verify_db.sh
trap verify_db_cleanup EXIT

# The executable only links the system runtime. For TLS it authenticates and
# dynamically opens an explicit provider. Never derive a pin for a user-supplied
# binary. Only the isolated build from trusted sources gets a test-local pin.
if [ "$sslmode" = verify-full ]; then
    if [ -n "${PCC_TLS_PROVIDER_LIBRARY:-}${PCC_TLS_PROVIDER_SHA256:-}" ]; then
        : "${PCC_TLS_PROVIDER_LIBRARY:?set the absolute provider path}"
        : "${PCC_TLS_PROVIDER_SHA256:?set the expected provider SHA-256}"
    else
        gateway=${PCC_GATEWAY_CHECKOUT:-$(dirname "$pcc")/pcc-gateway}
        echo ">> TLS provider source: $gateway ($(git -C "$gateway" rev-parse HEAD))"
        if [ "$(uname -s)-$(uname -m)" = Darwin-arm64 ]; then
            require_vnode_headroom provider
            provider_dir=$(mktemp -d "$out/owned-provider.XXXXXX")
            echo ">> building the verification provider with PCC in $provider_dir"
            (
                cd "$pcc"
                uv run python scripts/run_process_tree_sample.py --performance-lock \
                    --timeout 1200 --interval 1 --auto-tree-rss-ceiling-bytes 8589934592 \
                    --cwd "$pcc" --result "$provider_dir/build.json" \
                    --samples "$provider_dir/samples.tsv" --stdout "$provider_dir/build.out" \
                    --stderr "$provider_dir/build.err" -- uv run python \
                    "$gateway/scripts/build_owned_openssl.py" --pcc "$pcc" --out "$provider_dir/build"
            )
            PCC_TLS_PROVIDER_LIBRARY="$provider_dir/build/libpcc_tls_openssl.dylib"
            # otool -L also lists LC_ID_DYLIB, the image's own install name.
            install_name=$(otool -D "$PCC_TLS_PROVIDER_LIBRARY" | tail -n +2)
            deps=$(otool -L "$PCC_TLS_PROVIDER_LIBRARY" | tail -n +2 | \
                awk -v own="$install_name" '$1 != own {print $1}')
            if [ "$deps" != "/usr/lib/libSystem.B.dylib" ]; then
                echo "ERROR: unexpected provider dependencies: $deps" >&2
                exit 1
            fi
        else
            provider_dir=$(mktemp -d)
            trap 'verify_db_cleanup; rm -rf "$provider_dir"' EXIT
            suffix=so
            if [ "$(uname)" = Darwin ]; then suffix=dylib; fi
            make -C "$gateway/pcc_gateway/native" OUT_DIR="$provider_dir" \
                OPENSSL_PREFIX="${PCC_OPENSSL_PREFIX:-}"
            PCC_TLS_PROVIDER_LIBRARY="$provider_dir/libpcc_tls_openssl.$suffix"
        fi
        PCC_TLS_PROVIDER_SHA256=$(shasum -a 256 "$PCC_TLS_PROVIDER_LIBRARY" | cut -d' ' -f1)
        export PCC_TLS_PROVIDER_LIBRARY PCC_TLS_PROVIDER_SHA256
    fi
    echo ">> TLS provider SHA-256: $PCC_TLS_PROVIDER_SHA256"
fi
verify_db_ensure_image
echo ">> starting verification container (auth=$auth)"
verify_db_start "$auth"
if [ "$sslmode" != disable ]; then
    echo ">> enabling TLS on the server"
    verify_db_enable_ssl
fi

expect_auth=trust
if [ "$auth" = scram ]; then expect_auth=scram-sha-256; fi
expect_tls=0
if [ "$sslmode" != disable ]; then expect_tls=1; fi
verify_db_client_env "$sslmode"
run_env=(PPSQL_VERIFY_EXPECT_AUTH="$expect_auth"
         PPSQL_VERIFY_EXPECT_TLS="$expect_tls")

# ----------------------------------------------------------------------- soak
if [ -n "$soak" ]; then
    run_soak() {  # label command...
        local label="$1"; shift
        local log="$out/soak.$label.out" rss="$out/soak.$label.rss.tsv"
        echo ">> soak ($label, ${soak}s)"
        env "${run_env[@]}" PPSQL_SOAK_SECONDS="$soak" "$@" > "$log" 2>&1 &
        local pid=$!
        : > "$rss"
        while kill -0 "$pid" 2>/dev/null; do
            ps -o rss= -p "$pid" 2>/dev/null | awk -v t="$SECONDS" '{print t "\t" $1}' >> "$rss" || true
            sleep 5
        done
        local rc=0
        wait "$pid" || rc=$?
        cat "$log"
        python3 scripts/rss_bound.py "$rss" "$label" || rc=1
        return $rc
    }
    soak_rc=0
    run_soak cpython .venv/bin/python scripts/soak_async.py || soak_rc=1
    run_soak native env PATH=/nonexistent "$binary" || soak_rc=1
    if [ $soak_rc -ne 0 ]; then
        echo ">> FAIL: soak (see the FAIL lines above)"
        exit 1
    fi
    echo ">> PASS: soak streamed and stayed within the RSS bound on CPython and native"
    exit 0
fi

# --------------------------------------------------------------- verification
normalize() {
    sed -E 's/(flush_lsn|confirmed_flush_lsn)=[0-9A-F]+/\1=<lsn>/g' "$1"
}
echo ">> CPython reference run"
env "${run_env[@]}" .venv/bin/python "$program" | tee "$out/cpython.out"
echo ">> native run: $binary"
env "${run_env[@]}" PATH=/nonexistent "$binary" | tee "$out/native.out"
if diff <(normalize "$out/cpython.out") <(normalize "$out/native.out"); then
    echo ">> PASS: native output matches CPython (LSN values normalized)"
else
    echo "ERROR: native output differs from CPython" >&2
    exit 1
fi
