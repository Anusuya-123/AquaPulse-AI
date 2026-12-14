"""Terminal control for the simulator running inside the API.

  python -m app.simulator.cli start --interval 2 --sensors 120
  python -m app.simulator.cli status | stop
  python -m app.simulator.cli inject --sensor S002 --type leak
"""
import argparse
import json
import sys
import urllib.error
import urllib.request


def call(base: str, method: str, path: str, body=None):
    req = urllib.request.Request(base + path, method=method, data=json.dumps(body).encode() if body is not None else None,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            return json.loads(resp.read())
    except urllib.error.HTTPError as exc:
        return {"error": exc.code, "detail": json.loads(exc.read() or b"{}")}
    except urllib.error.URLError as exc:
        sys.exit(f"Cannot reach the API at {base}: {exc.reason}. Is uvicorn running (Terminal 2)?")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--api", default="http://localhost:8000")
    sub = ap.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("start"); s.add_argument("--interval", type=float, default=2.0); s.add_argument("--sensors", type=int, default=120)
    sub.add_parser("stop"); sub.add_parser("status")
    i = sub.add_parser("inject"); i.add_argument("--sensor"); i.add_argument("--type", default="leak"); i.add_argument("--duration", type=int, default=4)
    a = ap.parse_args()
    if a.cmd == "start":
        out = call(a.api, "POST", "/api/simulation/start", {"interval_seconds": a.interval, "sensor_count": a.sensors})
    elif a.cmd == "stop":
        out = call(a.api, "POST", "/api/simulation/stop")
    elif a.cmd == "status":
        out = call(a.api, "GET", "/api/simulation/status")
    else:
        out = call(a.api, "POST", "/api/simulation/inject-anomaly",
                   {"sensor_id": a.sensor, "anomaly_type": a.type, "duration_readings": a.duration})
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
