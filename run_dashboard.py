"""D dashboard: offline inspection or a fresh MQTT diagnostic live run."""

import argparse
import json
import logging
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "src"))
from ev_stream.storage import EventStore
from ev_stream.dashboard.app import create_app
from ev_stream.dashboard.demo_transport import DemoMqttAdapter


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=["offline", "live"], default="offline")
    parser.add_argument("--db", type=Path)
    parser.add_argument(
        "--mqtt-config", type=Path, default=ROOT / "config/mqtt.example.json"
    )
    parser.add_argument(
        "--resume",
        action="store_true",
        help="Explicitly allow a populated live DB; replay IDs still deduplicate",
    )
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8050)
    parser.add_argument("--refresh-ms", type=int, default=1000)
    args = parser.parse_args()
    path = args.db or ROOT / "database" / (
        "live_demo.duckdb" if args.mode == "live" else "assignment2.duckdb"
    )
    if args.mode == "offline" and not path.is_file():
        parser.error(
            "Offline DB does not exist. Use the supplied database/assignment2.duckdb or build it with C first."
        )
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    store = EventStore(path)
    bridge = None
    try:
        if args.mode == "live":
            if store.metrics()["stored_events"] and not args.resume:
                parser.error(
                    "Live DB already contains events. Choose a new --db path or explicitly use --resume; no files were reset."
                )
            config = json.loads(args.mqtt_config.read_text(encoding="utf-8"))
            bridge = DemoMqttAdapter(store, config)
            bridge.start()
        app = create_app(
            store,
            mode=args.mode,
            refresh_ms=args.refresh_ms,
            status_provider=bridge.status.snapshot if bridge else None,
        )
        # Single process, no debug reloader and no extra MQTT connections.
        app.run(host=args.host, port=args.port, debug=False, use_reloader=False)
    finally:
        if bridge:
            bridge.stop()
        store.close()


if __name__ == "__main__":
    main()
