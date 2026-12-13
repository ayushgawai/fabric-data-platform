#!/usr/bin/env python3
"""
Benchmark and simulation runner for fabric-data-platform.
Generates synthetic telemetry data, runs a mini pipeline,
and reports row counts, latency, and data quality metrics.
No Spark/Java required -- pure Python simulation.

Usage:
    python scripts/benchmark.py              # default 10 000 rows
    FABRIC_BENCH_SCALE=100000 python scripts/benchmark.py
    FABRIC_BENCH_SCALE=100000 FABRIC_INJECT_FAULTY=1 python scripts/benchmark.py
"""
import os, sys, time, random, json

SCALE = int(os.environ.get("FABRIC_BENCH_SCALE", "10000"))
INJECT_FAULTY = os.environ.get("FABRIC_INJECT_FAULTY", "0") == "1"
OUTPUT_DIR = os.environ.get("FABRIC_BENCH_OUTPUT", "benchmark_output")

REGIONS = ["us-east-1", "us-west-2", "eu-west-1", "ap-south-1"]
TEMP_LO, TEMP_HI = -50.0, 80.0
HUM_LO, HUM_HI = 0.0, 100.0
PRESS_LO, PRESS_HI = 800.0, 1100.0
BASE_TS = 1704067200000000000  # 2024-01-01 (100ns ticks)


def generate(rows):
    """Generate synthetic telemetry rows; optionally inject faulty data."""
    rng = random.Random(42)
    data = []
    num_devices = max(rows // 20, 50)  # ~20 readings per device
    for i in range(rows):
        ts = BASE_TS + i * 1_000_000_000
        dev = f"dev-{i % num_devices:04d}"
        temp = 15.0 + rng.uniform(-5, 20)
        hum = 30.0 + rng.uniform(-10, 30)
        press = 980.0 + rng.uniform(-10, 30)

        # Inject faulty rows
        if INJECT_FAULTY:
            if i % 100 == 0:
                temp = None
                hum = None
            elif i % 100 == 1:
                temp = rng.uniform(-60, -55)
            elif i % 100 == 2:
                hum = rng.uniform(105, 110)
            elif i % 100 == 3:
                press = rng.uniform(700, 750)

        data.append({
            "device_id": dev,
            "event_ts": ts,
            "temperature_c": temp,
            "humidity_pct": hum,
            "pressure_hpa": press,
            "region": rng.choice(REGIONS),
        })
    return data


def dq_flag(row):
    t, h, p = row["temperature_c"], row["humidity_pct"], row["pressure_hpa"]
    if t is None:
        return "null_temp"
    if h is None:
        return "null_humidity"
    if p is None:
        return "null_pressure"
    if t < TEMP_LO or t > TEMP_HI:
        return "out_of_range_temp"
    if h < HUM_LO or h > HUM_HI:
        return "out_of_range_humidity"
    if p < PRESS_LO or p > PRESS_HI:
        return "out_of_range_pressure"
    return "valid"


def run_pipeline(data):
    t_start = time.time()

    # Bronze: assign dq flags (simulated ingestion)
    t0 = time.time()
    for r in data:
        r["dq_flag"] = dq_flag(r)
    bronze_time = time.time() - t0

    # Silver: dedup on (device_id, event_ts) keeping latest, then filter valid
    t0 = time.time()
    seen = {}
    for r in data:
        key = (r["device_id"], r["event_ts"])
        if key not in seen or r["temperature_c"] is not None:
            seen[key] = r
    valid_rows = [v for v in seen.values() if v["dq_flag"] == "valid"]
    flagged_rows = len(seen) - len(valid_rows)
    silver_time = time.time() - t0

    # Gold: aggregate by region
    t0 = time.time()
    region_agg = {}
    for r in valid_rows:
        reg = r["region"]
        if reg not in region_agg:
            region_agg[reg] = {"count": 0, "temp_sum": 0.0, "hum_sum": 0.0, "press_sum": 0.0}
        region_agg[reg]["count"] += 1
        region_agg[reg]["temp_sum"] += r["temperature_c"]
        region_agg[reg]["hum_sum"] += r["humidity_pct"]
        region_agg[reg]["press_sum"] += r["pressure_hpa"]
    agg_groups = len(region_agg)
    gold_time = time.time() - t0

    # DQ stats
    t0 = time.time()
    flag_counts = {}
    for r in data:
        f = r["dq_flag"]
        flag_counts[f] = flag_counts.get(f, 0) + 1
    dq_time = time.time() - t0

    total_time = time.time() - t_start
    return {
        "scale_rows": SCALE,
        "inject_faulty": INJECT_FAULTY,
        "generation_time_s": round(bronze_time, 6),
        "bronze": {"rows": len(data), "time_s": round(bronze_time, 6)},
        "silver": {
            "valid_rows": len(valid_rows),
            "flagged_rows": flagged_rows,
            "time_s": round(silver_time, 6),
        },
        "gold": {"aggregate_groups": agg_groups, "time_s": round(gold_time, 6)},
        "dq_checks": {
            "total_rows": len(data),
            "flag_counts": flag_counts,
            "dq_duration_seconds": round(dq_time, 6),
        },
        "total_pipeline_time_s": round(total_time, 6),
        "throughput_rows_per_second": round(SCALE / total_time, 1) if total_time > 0 else 0,
    }


def main():
    print(f"=== Fabric Data Platform Benchmark ===")
    print(f"Scale: {SCALE:,} rows  |  Faulty injection: {INJECT_FAULTY}")
    print(f"Mode: pure Python simulation (no Spark/Java required)")
    print()

    t0 = time.time()
    data = generate(SCALE)
    gen_time = time.time() - t0
    print(f"Data generation:       {gen_time:.6f}s  ({SCALE:,} rows)")

    results = run_pipeline(data)

    b = results["bronze"]
    s = results["silver"]
    g = results["gold"]
    dq = results["dq_checks"]
    print(f"Bronze ingestion:      {b['rows']:,} rows in {b['time_s']:.6f}s")
    print(f"Silver cleaning:       {s['valid_rows']:,} valid, {s['flagged_rows']:,} flagged in {s['time_s']:.6f}s")
    print(f"Gold aggregation:      {g['aggregate_groups']} groups in {g['time_s']:.6f}s")
    print(f"DQ flag counts:        {dq['flag_counts']}")
    print(f"DQ duration:           {dq['dq_duration_seconds']}s")
    print()
    print(f"Total pipeline time:   {results['total_pipeline_time_s']:.6f}s")
    print(f"Throughput:            {results['throughput_rows_per_second']:,.1f} rows/sec")
    print()

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    out_path = os.path.join(OUTPUT_DIR, "benchmark_results.json")
    with open(out_path, "w") as f:
        json.dump(results, f, indent=2)
    print(f"Results written to: {out_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
