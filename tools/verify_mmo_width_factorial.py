import json
from decimal import Decimal, localcontext
from pathlib import Path
from statistics import median
import sys

import verify_mmo_wide_observed as verified


def reduced(root, label, read_ops, write_rows, control):
    result = verified.arm(root/f"linux-wide-{label}", (read_ops, write_rows), "18892d0156b5921e6fe2f2b981cccd41f048b83e")
    contrast = verified.verify_pair(control, result) if control is not None else None
    active = [worker for worker in result["workers"].values() if worker["motion"]["rows_acknowledged"] > 0]
    stages = {}
    for stage in ("sample", "motion_batch", "tick_motion_wait"):
        values = [Decimal(worker["stages"][stage]["mean_ms"])
                  for worker in active if worker["stages"][stage]["mean_ms"] is not None]
        stages[stage] = median(values)
    summary = {
        "read_ops": read_ops, "write_rows": write_rows, "build": result["build"],
        "command": result["command"], "min_success_hz": result["slowest_hz"], "actual": result["actual"],
        "gates": result["worker_cadence_threshold"], "process_outcome": result["process_outcome"],
        "motion_and_read_counts": verified.totals(result), "active_worker_medians_ms": stages,
    }
    if contrast is not None:
        summary["relative_to_control"] = contrast
    return result, summary


def main(root, output):
    with localcontext() as ctx:
        ctx.prec = 48
        a, base = reduced(root,"off",96,94,None)
        table = {"control":base}
        previous_end=base["actual"]["window_unix_ns"][1]
        for name,read_ops,write_rows in [("on",192,190),("read-only",192,94),("write-only",96,190)]:
            _,summary=reduced(root,name,read_ops,write_rows,a)
            window=summary["actual"]["window_unix_ns"]
            assert previous_end <= window[0]
            previous_end=window[1]
            table[name]=summary
        with output.open("x") as stream:
            json.dump(table,stream,indent=2,default=str,sort_keys=True)
            stream.write("\n")
        for arm,v in table.items():
            schedule=v["actual"]["schedule"]
            print(arm,v["min_success_hz"], schedule["rounds_completed"], schedule["input_attempts"],
                  v["actual"]["workload_errors"],v["actual"]["operations"]["input"]["latency_ns"]["p99"],
                  v["process_outcome"]["category"], v["active_worker_medians_ms"])


if __name__ == "__main__":
    main(Path(sys.argv[1]),Path(sys.argv[2]))
