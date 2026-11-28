#!/usr/bin/env bash
set -u

cd "$(dirname "$0")/.." || exit 1

quick=0
if [ "$#" -gt 1 ]; then
    echo "usage: $0 [--quick]" >&2
    exit 2
fi
if [ "$#" -eq 1 ]; then
    if [ "$1" != "--quick" ]; then
        echo "usage: $0 [--quick]" >&2
        exit 2
    fi
    quick=1
fi

if [ ! -x ./log_pipeline ]; then
    echo "log_pipeline is not built; run make first" >&2
    exit 1
fi

mkdir -p results/logs
rm -rf results/logs
mkdir -p results/logs
rm -f results/E1.csv results/E2.csv results/E3.csv results/E4.csv results/E5.csv
rm -f results/machine_info.txt results/E5_sync_loc.txt

repeats=5
items_default=50000
items_e4=50000
items_rate=50000
items_4k=10000
items_64k=3000
if [ "$quick" -eq 1 ]; then
    repeats=1
    items_default=1000
    items_e4=1000
    items_rate=500
    items_4k=300
    items_64k=80
fi

hard_fail=0

csv_lines()
{
    if [ -f "$1" ]; then
        wc -l < "$1"
    else
        echo 0
    fi
}

run_one()
{
    local exp=$1
    local mode=$2
    local param_name=$3
    local param_value=$4
    local run=$5
    local items=$6
    local sensors=$7
    local parsers=$8
    local msg_bytes=$9
    local slots=${10}
    local batch=${11}
    local rate=${12}
    local csv log before limit rc after

    csv="results/${exp}.csv"
    log="results/logs/${exp}_${mode}_${param_name}_${param_value}_r${run}.log"
    before=$(csv_lines "$csv")
    limit=70
    if [ "$mode" = "nosync" ]; then
        limit=22
    fi

    rm -f out.log
    timeout "$limit" ./log_pipeline \
        --mode="$mode" \
        --items="$items" \
        --sensors="$sensors" \
        --parsers="$parsers" \
        --msg-bytes="$msg_bytes" \
        --slots="$slots" \
        --batch="$batch" \
        --rate="$rate" \
        --experiment="$exp" \
        --param-name="$param_name" \
        --param-value="$param_value" \
        --run="$run" \
        --csv="$csv" >"$log" 2>&1
    rc=$?
    after=$(csv_lines "$csv")

    if [ "$after" -le "$before" ]; then
        echo "ERROR: $exp $mode $param_name=$param_value run=$run wrote no CSV row (rc=$rc)" >&2
        hard_fail=1
    elif [ "$mode" != "nosync" ] && [ "$rc" -ne 0 ]; then
        echo "ERROR: $exp $mode $param_name=$param_value run=$run failed (rc=$rc)" >&2
        hard_fail=1
    fi
}

{
    echo "nproc: $(nproc)"
    echo "kernel: $(uname -r)"
    echo "gcc: $(gcc --version | head -n 1)"
    echo "memory: $(awk '/MemTotal/ {print $2 " " $3}' /proc/meminfo)"
    if grep -qi microsoft /proc/version; then
        echo "WSL2: yes"
    else
        echo "WSL2: no"
    fi
    echo
    lscpu
} > results/machine_info.txt

for p in 1 2 4; do
    if [ "$p" -eq 1 ]; then
        q=1
    else
        q=2
    fi
    for mode in nosync shm_sem; do
        for run in $(seq 1 "$repeats"); do
            run_one E1 "$mode" sensors "$p" "$run" "$items_default" "$p" "$q" 256 64 1 100
        done
    done
done

for b in 16 256 4096 65536; do
    items=$items_default
    if [ "$b" -eq 4096 ]; then
        items=$items_4k
    elif [ "$b" -eq 65536 ]; then
        items=$items_64k
    fi
    for mode in pipe mq shm_sem shm_monitor; do
        for run in $(seq 1 "$repeats"); do
            run_one E2 "$mode" msg_bytes "$b" "$run" "$items" 4 2 "$b" 64 1 100
        done
    done
done

for rate in 10 50 100; do
    for mode in pipe mq shm_sem shm_monitor; do
        for run in $(seq 1 "$repeats"); do
            run_one E3 "$mode" rate "$rate" "$run" "$items_rate" 4 2 256 64 1 "$rate"
        done
    done
done

for slots in 1 4 16 64 256; do
    for batch in 1 16; do
        for mode in shm_sem shm_monitor; do
            for run in $(seq 1 "$repeats"); do
                run_one E4 "$mode" slots_batch "${slots}_${batch}" "$run" "$items_e4" 4 2 256 "$slots" "$batch" 100
            done
        done
    done
done

if [ -f results/E2.csv ]; then
    awk -F, -v OFS=, '
        NR == 1 { print; next }
        ($3 == "shm_sem" || $3 == "shm_monitor") && ($5 == "256" || $5 == "65536") {
            $2 = "E5"
            $4 = "load"
            $5 = ($5 == "65536" ? "heavy" : "default")
            print
        }
    ' results/E2.csv > results/E5.csv
fi

count_func_loc()
{
    awk -v pat="$2" '
        $0 ~ pat && !infn { infn = 1 }
        infn {
            if ($0 !~ /^[[:space:]]*$/)
                n++
            if ($0 == "}") {
                print n
                exit
            }
        }
    ' "$1"
}

ring_sem_loc=$(( $(count_func_loc src/chan_shm.c '^static int ring_put_sem') + $(count_func_loc src/chan_shm.c '^static int ring_get_sem') ))
ring_monitor_loc=$(( $(count_func_loc src/chan_shm.c '^static int ring_put_monitor') + $(count_func_loc src/chan_shm.c '^static int ring_get_monitor') ))
stats_sem_loc=$(( $(count_func_loc src/stats.c '^static void sem_begin_read') + $(count_func_loc src/stats.c '^static void sem_end_read') ))
stats_sem_write_loc=$(( $(grep -c 'sync_wait(&sh->rw.wrt)' src/stats.c) + $(grep -c 'sync_post(&sh->rw.wrt)' src/stats.c) ))
stats_monitor_loc=$(( $(count_func_loc src/stats.c '^static void mon_begin_read') + $(count_func_loc src/stats.c '^static void mon_end_read') + $(count_func_loc src/stats.c '^static void mon_begin_write') + $(count_func_loc src/stats.c '^static void mon_end_write') ))
monitor_lib_loc=$(awk '$0 !~ /^[[:space:]]*$/ { n++ } END { print n }' src/monitor.c)

{
    echo "ring_sem_loc: $ring_sem_loc"
    echo "ring_monitor_loc: $ring_monitor_loc"
    echo "stats_sem_read_lock_loc: $stats_sem_loc"
    echo "stats_sem_write_lock_loc: $stats_sem_write_loc"
    echo "stats_monitor_rw_loc: $stats_monitor_loc"
    echo "monitor_library_loc: $monitor_lib_loc"
    echo "shm_sem_sync_total_loc: $((ring_sem_loc + stats_sem_loc + stats_sem_write_loc))"
    echo "shm_monitor_sync_total_loc: $((ring_monitor_loc + stats_monitor_loc + monitor_lib_loc))"
} > results/E5_sync_loc.txt

rm -f out.log

for f in results/E1.csv results/E2.csv results/E3.csv results/E4.csv results/E5.csv; do
    if [ -f "$f" ]; then
        rows=$(($(csv_lines "$f") - 1))
        echo "$f: $rows rows"
    else
        echo "$f: missing" >&2
        hard_fail=1
    fi
done
echo "results/machine_info.txt"
echo "results/E5_sync_loc.txt"

exit "$hard_fail"
