"""Local host pressure monitor. Total host usage is a conservative production estimate."""
import argparse
import ctypes
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import time
import urllib.request


def windows():
    from ctypes import wintypes
    class Memory(ctypes.Structure):
        _fields_ = [("length", wintypes.DWORD), ("load", wintypes.DWORD)] + [
            (n, ctypes.c_ulonglong) for n in ("total", "available", "page_total", "page_available",
                                               "virtual_total", "virtual_available", "extended")]
    kernel = ctypes.windll.kernel32
    def times():
        idle, system, user = wintypes.FILETIME(), wintypes.FILETIME(), wintypes.FILETIME()
        if not kernel.GetSystemTimes(ctypes.byref(idle), ctypes.byref(system), ctypes.byref(user)):
            raise OSError("GetSystemTimes failed")
        def number(t):
            return (t.dwHighDateTime << 32) + t.dwLowDateTime
        return number(idle), number(system) + number(user)
    a = times()
    time.sleep(0.5)
    b = times()
    mem = Memory()
    mem.length = ctypes.sizeof(mem)
    if not kernel.GlobalMemoryStatusEx(ctypes.byref(mem)):
        raise OSError("GlobalMemoryStatusEx failed")
    total = max(1, b[1] - a[1])
    return 1 - (b[0] - a[0]) / total, mem.total, mem.available


def linux():
    def times():
        fields = Path("/proc/stat").read_text().splitlines()[0].split()[1:9]
        nums = list(map(int, fields))
        return nums[3] + nums[4], sum(nums)
    a = times()
    time.sleep(.5)
    b = times()
    mem = {}
    for line in Path("/proc/meminfo").read_text().splitlines():
        parts = line.split()
        if len(parts) >= 2:
            mem[parts[0].rstrip(":")] = int(parts[1]) * 1024
    return 1 - (b[0] - a[0]) / max(1, b[1] - a[1]), mem["MemTotal"], mem["MemAvailable"]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--token-file", required=True)
    parser.add_argument("--api", default="http://127.0.0.1:5080")
    parser.add_argument("--interval", type=int, default=15)
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    token = Path(args.token_file).read_text().strip()
    while True:
        fraction, total, available = windows() if os.name == "nt" else linux()
        cores = os.cpu_count() or 1
        gb = total / 1024 ** 3
        used = (total - available) / 1024 ** 3
        body = {"time": datetime.now(timezone.utc).isoformat(),
                "allocatable": {"cpu": cores, "memoryGb": gb, "gpu": 0},
                "production": {"cpu": fraction * cores, "memoryGb": used, "gpu": 0},
                "headroom": {"cpu": .5, "memoryGb": .5, "gpu": 0},
                "pressure": fraction >= .85 or used >= gb * .85}
        request = urllib.request.Request(args.api + "/resources/observe", data=json.dumps(body).encode(),
            headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"})
        with urllib.request.urlopen(request, timeout=15) as response:
            print(response.read().decode(), flush=True)
        if args.once:
            break
        time.sleep(max(5, args.interval))


if __name__ == "__main__":
    main()
