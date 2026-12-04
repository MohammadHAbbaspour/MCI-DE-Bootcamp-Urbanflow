#!/usr/bin/env python3
"""
TCP client for the UrbanFlow Traffic Simulator.

Connects to the simulator's TCP server and reads newline-delimited JSON events.
"""

import argparse
import json
import socket
import sys


def receive_events(host, port):
    """Connect to the TCP server and print each received JSON event."""
    print(f"Connecting to {host}:{port} ...", flush=True)

    try:
        with socket.create_connection((host, port), timeout=10) as connection:
            # Use a blocking socket after the connection has been established.
            connection.settimeout(None)
            print("Connected. Waiting for traffic events... (Press Ctrl+C to stop)", flush=True)

            # The simulator sends one JSON object per line.
            with connection.makefile(
                mode="r",
                encoding="utf-8",
                newline="\n",
            ) as stream:
                for line in stream:
                    line = line.strip()

                    if not line:
                        continue

                    try:
                        event = json.loads(line)
                        print(
                            json.dumps(event, ensure_ascii=False, indent=2),
                            flush=True,
                        )
                    except json.JSONDecodeError:
                        print(f"Received invalid JSON: {line}", file=sys.stderr, flush=True)

    except ConnectionRefusedError:
        print(
            f"Connection refused by {host}:{port}. "
            "Make sure the simulator container is running and the port is published.",
            file=sys.stderr,
        )
        return 1
    except socket.timeout:
        print(
            f"Connection to {host}:{port} timed out.",
            file=sys.stderr,
        )
        return 1
    except OSError as error:
        print(f"Network error: {error}", file=sys.stderr)
        return 1

    print("The server closed the connection.", flush=True)
    return 0


def main():
    parser = argparse.ArgumentParser(
        description="Receive JSON events from the UrbanFlow TCP simulator."
    )
    parser.add_argument(
        "--host",
        default="127.0.0.1",
        help="Simulator host address (default: 127.0.0.1).",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=9000,
        help="Simulator host port (default: 9000).",
    )

    args = parser.parse_args()

    if not 1 <= args.port <= 65535:
        parser.error("--port must be between 1 and 65535.")

    try:
        return receive_events(args.host, args.port)
    except KeyboardInterrupt:
        print("\nClient stopped by user.", flush=True)
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
