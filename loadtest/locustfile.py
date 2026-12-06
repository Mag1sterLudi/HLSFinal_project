import json
import os
import random
import time
from datetime import datetime, timezone
from pathlib import Path

from locust import HttpUser, LoadTestShape, constant_pacing, events, task

PROFILE = os.getenv("LOAD_PROFILE", "smoke")
PROFILES = {
    "smoke": {"rps": 500, "duration": 60},
    "required": {"rps": 1000, "duration": 300},
}
if PROFILE not in PROFILES:
    raise ValueError(f"LOAD_PROFILE must be one of: {', '.join(PROFILES)}")

RESULT_DIR = Path("artifacts") / PROFILE
RESULT_DIR.mkdir(parents=True, exist_ok=True)
started_at = None


class MetricUser(HttpUser):
    wait_time = constant_pacing(1)

    @task
    def ingest(self):
        rps = 100 + random.gauss(0, 3)
        if random.random() < 0.02:
            rps *= 3
        payload = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "CPU": min(100, max(0, 15 + rps * 0.3 + random.gauss(0, 2))),
            "RPS": rps,
        }
        self.client.post("/ingest", json=payload, name="/ingest")


class LoadProfile(LoadTestShape):
    def tick(self):
        settings = PROFILES[PROFILE]
        if self.get_run_time() >= settings["duration"]:
            return None
        return settings["rps"], 100


@events.test_start.add_listener
def on_test_start(environment, **kwargs):
    global started_at
    started_at = time.monotonic()


@events.quitting.add_listener
def on_quitting(environment, **kwargs):
    total = environment.stats.total
    elapsed = max(time.monotonic() - started_at, 0.001)
    summary = {
        "profile": PROFILE,
        "target_rps": PROFILES[PROFILE]["rps"],
        "duration_seconds": round(elapsed, 3),
        "requests": total.num_requests,
        "failures": total.num_failures,
        "error_rate": total.num_failures / max(total.num_requests, 1),
        "observed_average_rps": total.num_requests / elapsed,
        "average_latency_ms": total.avg_response_time,
        "p95_latency_ms": total.get_response_time_percentile(0.95),
    }
    with (RESULT_DIR / "summary.json").open("w", encoding="utf-8") as output:
        json.dump(summary, output, indent=2)
        output.write("\n")
