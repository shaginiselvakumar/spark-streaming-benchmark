"""CPU and memory of a container during a step, sampled with `docker stats`.

Docker reports CPU as a percentage of ONE core (a container using 2 full cores shows about 200 %).
Memory is the container's current usage without cache. Sampling every ~2 s costs little but is
coarse; short spikes are not seen.
"""
import json
import statistics
import subprocess
import threading
import time

_UNITS = {"b": 1, "kb": 1000, "mb": 1000 ** 2, "gb": 1000 ** 3, "tb": 1000 ** 4,
          "kib": 1024, "mib": 1024 ** 2, "gib": 1024 ** 3, "tib": 1024 ** 4}


def parse_size_mb(text: str) -> float:
    """'512.3MiB' -> 512.3 * 1024**2 / 1e6 megabytes (decimal MB)."""
    t = text.strip()
    i = len(t)
    while i > 0 and not (t[i - 1].isdigit() or t[i - 1] == "."):
        i -= 1
    number, unit = float(t[:i]), t[i:].strip().lower()
    if unit not in _UNITS:
        raise ValueError(f"unknown size unit in {text!r}")
    return number * _UNITS[unit] / 1e6


def parse_stats_line(line: str) -> dict:
    """One line of `docker stats --no-stream --format '{{json .}}'`."""
    d = json.loads(line)
    return {"name": d["Name"], "cpu_pct": float(d["CPUPerc"].strip().rstrip("%")),
            "mem_mb": parse_size_mb(d["MemUsage"].split("/")[0])}


def docker_stats(container: str) -> str:
    return subprocess.run(["docker", "stats", "--no-stream", "--format", "{{json .}}", container],
                          capture_output=True, text=True, timeout=30, check=True).stdout


def summarize(samples: list[dict], skip_first: int = 1) -> dict:
    """Mean and max of CPU and memory. The first sample is skipped: docker's first CPU reading is unreliable."""
    use = samples[skip_first:] if len(samples) > skip_first else samples
    if not use:
        return {"cpu_mean_pct": "", "cpu_max_pct": "", "mem_mean_mb": "", "mem_max_mb": ""}
    cpu = [s["cpu_pct"] for s in use]
    mem = [s["mem_mb"] for s in use]
    return {"cpu_mean_pct": round(statistics.fmean(cpu), 1), "cpu_max_pct": round(max(cpu), 1),
            "mem_mean_mb": round(statistics.fmean(mem), 1), "mem_max_mb": round(max(mem), 1)}


class Sampler:
    """Background thread that samples one container until stop() is called."""

    def __init__(self, container: str, interval_s: float = 2.0, read=docker_stats):
        self.container, self.interval_s, self._read = container, interval_s, read
        self.samples: list[dict] = []
        self.errors = 0
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, daemon=True)

    def _loop(self):
        while not self._stop.is_set():
            try:
                self.samples.append(parse_stats_line(self._read(self.container).strip().splitlines()[0]))
            except Exception:             # a failed reading must not break the experiment
                self.errors += 1
            self._stop.wait(self.interval_s)

    def start(self):
        self._thread.start()
        return self

    def stop(self) -> dict:
        self._stop.set()
        self._thread.join(timeout=35)
        return summarize(self.samples)
