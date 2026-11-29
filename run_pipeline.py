"""B's application launcher. D may provide --dashboard module:function.
"""

import argparse
import importlib
import json
import logging
import math
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "src"))
from ev_stream.storage import EventStore
from ev_stream.subscriber import SubscriberRuntime, load_config, json_value


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--config", type=Path, default=ROOT / "config/mqtt.example.json"
    )
    parser.add_argument("--db", type=Path, default=ROOT / "database/live_demo.duckdb")
    parser.add_argument("--client-id", default="comp5339-member-b-local")
    parser.add_argument(
        "--dashboard", help="D entry point module:function, called with runtime"
    )
    parser.add_argument("--seconds", type=float, help="Optional headless run duration")
    parser.add_argument(
        "--output", type=Path, help="Save final committed snapshot JSON"
    )
    args = parser.parse_args()
    if args.seconds is not None and (
        not math.isfinite(args.seconds) or args.seconds <= 0
    ):
        parser.error("--seconds must be finite and positive")
    if args.dashboard and args.seconds is not None:
        parser.error("--seconds applies only to headless mode")
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    config = load_config(args.config)
    dashboard = None
    if args.dashboard:
        module, function = args.dashboard.split(":", 1)
        dashboard = getattr(importlib.import_module(module), function)
    with EventStore(args.db) as store:
        runtime = SubscriberRuntime(store, config, client_id=args.client_id)
        try:
            runtime.start()
            print("Subscriber ready; start A publisher now.", flush=True)
            if dashboard:
                dashboard(runtime)  # UI on main thread, MQTT on its network thread.
            else:
                deadline = time.monotonic() + args.seconds if args.seconds else None
                while not runtime.failed.wait(0.25):
                    if deadline is not None and time.monotonic() >= deadline:
                        break
        except KeyboardInterrupt:
            pass
        finally:
            runtime.stop()  # Join network callback before reading/closing DB.
            result = runtime.snapshot(include_unseen=False)
            result["database"] = str(args.db.resolve())
            if args.output:
                args.output.parent.mkdir(parents=True, exist_ok=True)
                args.output.write_text(
                    json.dumps(result, indent=2) + "\n", encoding="utf-8"
                )
            print(json.dumps(json_value(result["health"]), indent=2))
        if runtime.failed.is_set():
            raise RuntimeError(runtime.error)


if __name__ == "__main__":
    main()
