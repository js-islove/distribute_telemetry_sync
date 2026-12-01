import argparse
import logging
import time

from simulator.device import SimulatedDevice

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--devices", type=int, default=3)
    parser.add_argument("--interval", type=float, default=2.0)
    parser.add_argument("--sync-interval", type=float, default=3.0)
    parser.add_argument("--server-url", type=str, default="http://localhost:8000")
    args = parser.parse_args()

    devices = [
        SimulatedDevice(
            device_id=f"D{i:03d}",
            interval_sec=args.interval,
            server_url=args.server_url,
            sync_interval_sec=args.sync_interval,
        )
        for i in range(1, args.devices + 1)
    ]

    for device in devices:
        device.start()

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nStopping devices...")
    finally:
        for device in devices:
            device.stop()


if __name__ == "__main__":
    main()