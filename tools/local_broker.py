"""Optional local broker for demos. Binds ONLY to 127.0.0.1; Ctrl-C stops it."""

import argparse
import asyncio
import logging
from amqtt.broker import Broker


def configuration(port):
    return {
        "listeners": {"default": {"type": "tcp", "bind": f"127.0.0.1:{port}"}},
        "sys_interval": 0,
        "plugins": {
            "amqtt.plugins.authentication.AnonymousAuthPlugin": {
                "allow_anonymous": True
            }
        },
    }


async def serve(port):
    broker = Broker(configuration(port))
    await broker.start()
    print(f"Local MQTT broker ready on 127.0.0.1:{port}", flush=True)
    try:
        await asyncio.Event().wait()
    finally:
        await broker.shutdown()


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--port", type=int, default=1883)
    logging.basicConfig(level=logging.ERROR)
    try:
        asyncio.run(serve(p.parse_args().port))
    except KeyboardInterrupt:
        pass
