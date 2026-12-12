#!/usr/bin/env python3
"""
UrbanFlow Traffic Simulator

This program generates traffic events and streams them to connected TCP clients.
Each event is sent as one JSON line. No Kafka connection is used.
"""

import argparse
import csv
import json
import math
import logging
import os
import random
import socket
import threading
import time
from collections import deque
from datetime import datetime, timedelta, timezone
from pathlib import Path


TEHRAN_TZ = timezone(timedelta(hours=3, minutes=30))

REQUIRED_FIELDS = [
    "event_id", "event_time", "city",
    "region_id", "region_name",
    "street_id", "street_name",
    "vehicle_count", "average_speed",
    "traffic_density", "occupancy",
    "weather", "temperature", "precipitation",
]


def to_int(value):
    number = float(value)
    if not number.is_integer():
        raise ValueError
    return int(number)


def load_streets(file_name):
    """Load streets from a CSV, JSON, or GeoJSON file."""
    path = Path(file_name)

    if not path.exists():
        raise FileNotFoundError(f"Street data file not found: {path}")

    if path.suffix.lower() == ".csv":
        with path.open("r", encoding="utf-8-sig", newline="") as file:
            rows = list(csv.DictReader(file))

    elif path.suffix.lower() in (".json", ".geojson"):
        with path.open("r", encoding="utf-8") as file:
            data = json.load(file)

        if isinstance(data, dict) and data.get("type") == "FeatureCollection":
            rows = [feature.get("properties", {}) for feature in data["features"]]
        elif isinstance(data, list):
            rows = data
        else:
            raise ValueError("Unsupported JSON/GeoJSON file structure.")

    else:
        raise ValueError("Street data file must be in CSV, JSON, or GeoJSON format.")

    streets = []
    seen = set()

    # نام‌های جایگزین برای ستون‌هایی که ممکن است در فایل وجود داشته باشند.
    aliases = {
        "street_id": ("street_id", "id", "شناسه_خیابان"),
        "street_name": ("street_name", "name", "نام_خیابان"),
        "region_id": ("region_id", "district_id", "شماره_منطقه"),
        "region_name": ("region_name", "district_name", "نام_منطقه"),
        "free_flow_speed": ("free_flow_speed",),
        "road_capacity": ("road_capacity",),
    }

    for row_number, row in enumerate(rows, start=2):
        row = {
            str(key).strip().lower().replace(" ", "_"): value
            for key, value in row.items()
            if key is not None
        }

        values = {}
        for field, names in aliases.items():
            values[field] = next(
                (row[name] for name in names if name in row),
                None,
            )

        if any(value is None or str(value).strip() == "" for value in values.values()):
            raise ValueError(
                f"At row {row_number}, one of the required columns "
                "(street_id, street_name, region_id, region_name, "
                "free_flow_speed, road_capacity) is missing or empty."
            )

        try:
            free_flow_speed = float(values["free_flow_speed"])
            road_capacity = float(values["road_capacity"])
            if (
                not math.isfinite(free_flow_speed)
                or not math.isfinite(road_capacity)
                or free_flow_speed <= 0
                or road_capacity <= 0
            ):
                raise ValueError

            street = {
                "street_id": to_int(values["street_id"]),
                "street_name": str(values["street_name"]).strip(),
                "region_id": to_int(values["region_id"]),
                "region_name": str(values["region_name"]).strip(),
                "free_flow_speed": free_flow_speed,
                "road_capacity": road_capacity,
            }
        except (ValueError, TypeError):
            raise ValueError(
                f"Invalid numeric value for street_id, region_id, free_flow_speed, "
                f"or road_capacity at row {row_number}. Values must be positive "
                "for free_flow_speed and road_capacity."
            )

        key = (
            street["street_id"], street["street_name"],
            street["region_id"], street["region_name"],
        )
        if key not in seen:
            streets.append(street)
            seen.add(key)

    if not streets:
        raise ValueError("No streets were found in the input file.")

    # مطمئن می‌شویم هر شناسه در فایل فقط به یک نام اشاره می‌کند.
    region_map = {}
    street_map = {}
    for street in streets:
        region_id = street["region_id"]
        street_id = street["street_id"]

        if region_id in region_map and region_map[region_id] != street["region_name"]:
            raise ValueError(f"Inconsistent region_name values for region_id={region_id}.")
        if street_id in street_map and street_map[street_id] != street["street_name"]:
            raise ValueError(f"Inconsistent street_name values for street_id={street_id}.")

        region_map[region_id] = street["region_name"]
        street_map[street_id] = street["street_name"]

    return streets


class TrafficSimulator:
    def __init__(
        self,
        streets,
        bad_rate=0.10,
        duplicate_rate=0.03,
        late_rate=0.02,
        late_min_delay=60,
        late_max_delay=600,
        seed=None,
    ):
        self.streets = streets
        self.bad_rate = bad_rate
        self.duplicate_rate = duplicate_rate
        self.late_rate = late_rate
        self.late_min_delay = late_min_delay
        self.late_max_delay = late_max_delay
        self.rng = random.Random(seed)

        self.used_ids = set()
        # Keep recent original on-time events as sources for exact duplicates.
        self.recent_valid_events = deque(maxlen=1000)
        self.generated_count = 0
        self.event_counts = {
            "normal": 0,
            "corrupted": 0,
            "duplicate": 0,
            "late": 0,
        }
        self.last_event_type = "normal"

    def new_event_id(self):
        """Generate a unique ID using evt_ followed by 16 hexadecimal characters."""
        while True:
            event_id = f"evt_{self.rng.getrandbits(64):016x}"
            if event_id not in self.used_ids:
                self.used_ids.add(event_id)
                return event_id

    def make_weather(self, local_time):
        """Generate consistent weather, temperature, and precipitation values."""
        month = local_time.month

        if month in (12, 1, 2):       # زمستان
            options = ["Sunny", "Cloudy", "Rainy", "Snowy"]
            weights = [0.38, 0.32, 0.23, 0.07]
            min_temp, max_temp = -2, 13
        elif month in (3, 4, 5):      # بهار
            options = ["Sunny", "Cloudy", "Rainy"]
            weights = [0.48, 0.28, 0.24]
            min_temp, max_temp = 8, 28
        elif month in (6, 7, 8):      # تابستان
            options = ["Sunny", "Cloudy", "Rainy"]
            weights = [0.75, 0.20, 0.05]
            min_temp, max_temp = 22, 40
        else:                         # پاییز
            options = ["Sunny", "Cloudy", "Rainy"]
            weights = [0.48, 0.30, 0.22]
            min_temp, max_temp = 8, 27

        weather = self.rng.choices(options, weights=weights, k=1)[0]

        if weather == "Snowy":
            temperature = self.rng.uniform(-8, -0.5)
            precipitation = self.rng.uniform(0.1, 8)
        elif weather == "Rainy":
            temperature = self.rng.uniform(3, min(22, max_temp))
            precipitation = self.rng.uniform(0.2, 15)
        else:
            temperature = self.rng.uniform(min_temp, max_temp)

            if 11 <= local_time.hour <= 16:
                temperature += 2
            elif local_time.hour <= 6 or local_time.hour >= 21:
                temperature -= 2

            temperature = max(-50, min(60, temperature))
            precipitation = 0.0

        return weather, round(temperature, 1), round(precipitation, 1)

    def make_traffic_values(self, local_time, weather, street):
        """
        Generate traffic metrics using the selected street's free-flow speed
        and road capacity.

        road_capacity is treated as the capacity for the simulator's
        60-second observation window. Vehicle count is generated as a
        percentage of that capacity, then the same utilization controls speed.
        """
        hour = local_time.hour

        # Demand level by time of day.
        if 6 <= hour < 10:
            base_utilization = 0.72
        elif 16 <= hour < 20:
            base_utilization = 0.80
        elif 10 <= hour < 16:
            base_utilization = 0.48
        elif 20 <= hour < 23:
            base_utilization = 0.38
        else:
            base_utilization = 0.22

        # Friday usually has lower traffic in Tehran.
        if local_time.weekday() == 4:
            base_utilization -= 0.12

        # Bad weather increases traffic pressure.
        if weather == "Rainy":
            base_utilization += 0.08
        elif weather == "Snowy":
            base_utilization += 0.12

        utilization = base_utilization + self.rng.uniform(-0.18, 0.18)
        utilization = max(0.05, min(1.15, utilization))

        road_capacity = street["road_capacity"]
        free_flow_speed = street["free_flow_speed"]

        # Vehicle count is related to the capacity of this specific street.
        vehicle_count = round(
            road_capacity * utilization + self.rng.gauss(0, road_capacity * 0.025)
        )
        vehicle_count = max(0, vehicle_count)

        # Recalculate utilization from the generated count so speed and
        # vehicle_count remain consistent with each other.
        actual_utilization = vehicle_count / road_capacity
        actual_utilization = max(0.0, min(1.15, actual_utilization))

        # Congestion reduces speed below free-flow speed.
        # The nonlinear term makes speed fall faster as the road approaches
        # or exceeds its capacity.
        congestion_effect = 0.48 * (actual_utilization ** 1.6)
        speed_factor = 1.0 - congestion_effect

        # Small random variation, but never allow a valid speed above free flow.
        speed_factor += self.rng.gauss(0, 0.025)
        speed_factor = max(0.20, min(1.0, speed_factor))

        average_speed = round(free_flow_speed * speed_factor, 2)

        # Density and occupancy remain normalized between 0 and 1.
        density = max(0.02, min(0.98, actual_utilization / 1.15))
        density = round(density, 3)

        occupancy = density * 0.88 + self.rng.uniform(-0.05, 0.05)
        occupancy = round(max(0.0, min(1.0, occupancy)), 3)

        return vehicle_count, average_speed, density, occupancy

    def make_valid_event(self):
        """Create a valid event according to the schema contract."""
        now = datetime.now(timezone.utc)
        local_time = now.astimezone(TEHRAN_TZ)
        street = self.rng.choice(self.streets)

        weather, temperature, precipitation = self.make_weather(local_time)
        vehicle_count, average_speed, density, occupancy = (
            self.make_traffic_values(local_time, weather, street)
        )

        return {
            "event_id": self.new_event_id(),
            "event_time": now.isoformat(timespec="seconds").replace("+00:00", "Z"),
            "city": "Tehran",
            "region_id": street["region_id"],
            "region_name": street["region_name"],
            "street_id": street["street_id"],
            "street_name": street["street_name"],
            "vehicle_count": vehicle_count,
            "average_speed": average_speed,
            "traffic_density": density,
            "occupancy": occupancy,
            "weather": weather,
            "temperature": temperature,
            "precipitation": precipitation,
        }

    def corrupt_event(self, event):
        """Intentionally introduce an error for downstream pipeline testing."""
        error_type = self.rng.choice([
            "event_id", "event_time", "city", "region", "street",
            "vehicle_count", "average_speed", "traffic_density",
            "occupancy", "weather", "temperature", "precipitation",
            "missing_field", "wrong_type",
        ])

        if error_type == "event_id":
            # Keep malformed IDs unique so corrupted records are not also
            # accidentally classified as duplicate events.
            event["event_id"] = f"invalid_{self.rng.getrandbits(64):016x}"
        elif error_type == "event_time":
            event["event_time"] = "not-a-timestamp"
        elif error_type == "city":
            event["city"] = ""
        elif error_type == "region":
            event["region_name"] = "__INVALID_REGION_NAME__"
        elif error_type == "street":
            event["street_name"] = "__INVALID_STREET_NAME__"
        elif error_type == "vehicle_count":
            event["vehicle_count"] = -1
        elif error_type == "average_speed":
            event["average_speed"] = 250.0
        elif error_type == "traffic_density":
            event["traffic_density"] = 1.5
        elif error_type == "occupancy":
            event["occupancy"] = -0.2
        elif error_type == "weather":
            # هوای آفتابی همراه با بارش، ناسازگار است.
            event["weather"] = "Sunny"
            event["precipitation"] = 5.0
        elif error_type == "temperature":
            event["temperature"] = 70.0
        elif error_type == "precipitation":
            event["precipitation"] = 201.0
        elif error_type == "missing_field":
            event.pop(self.rng.choice(REQUIRED_FIELDS), None)
        elif error_type == "wrong_type":
            event["vehicle_count"] = "not-a-number"

    def make_late_event(self):
        """Create a valid event with an older event_time to simulate lateness."""
        event = self.make_valid_event()
        delay_seconds = self.rng.uniform(
            self.late_min_delay,
            self.late_max_delay,
        )

        event_time = datetime.fromisoformat(
            event["event_time"].replace("Z", "+00:00")
        )
        event_time -= timedelta(seconds=delay_seconds)
        event["event_time"] = (
            event_time.isoformat(timespec="seconds").replace("+00:00", "Z")
        )
        return event

    def generate_event(self):
        """Generate one event: normal, corrupted, duplicate, or late."""
        self.generated_count += 1

        # The first event must be an original event so later duplicate events
        # can repeat a record that was actually sent before.
        if self.generated_count == 1:
            event = self.make_valid_event()
            self.recent_valid_events.append(dict(event))
            self.last_event_type = "normal"
            self.event_counts["normal"] += 1
            return event

        choice = self.rng.random()
        duplicate_limit = self.bad_rate + self.duplicate_rate
        late_limit = duplicate_limit + self.late_rate

        if choice < self.bad_rate:
            event = self.make_valid_event()
            self.corrupt_event(event)
            event_type = "corrupted"

        elif choice < duplicate_limit:
            # Re-send a previous original event without changing its event_id
            # or payload. This makes the duplicate detectable by event_id.
            event = dict(self.rng.choice(self.recent_valid_events))
            event_type = "duplicate"

        elif choice < late_limit:
            # Keep all fields valid, but move event_time into the past.
            event = self.make_late_event()
            event_type = "late"

        else:
            event = self.make_valid_event()
            self.recent_valid_events.append(dict(event))
            event_type = "normal"

        self.last_event_type = event_type
        self.event_counts[event_type] += 1
        return event



class TCPEventServer:
    """Broadcast JSON Lines events to all connected TCP clients."""

    def __init__(self, host, port):
        self.host = host
        self.port = port
        self.clients = {}
        self.clients_lock = threading.Lock()
        self.client_available = threading.Event()
        self.running = True

        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server_socket.bind((self.host, self.port))
        self.server_socket.listen()
        self.server_socket.settimeout(1.0)

        self.accept_thread = threading.Thread(
            target=self.accept_clients,
            daemon=True,
        )

    def start(self):
        self.accept_thread.start()
        logging.info("TCP server is listening on %s:%d", self.host, self.port)

    def accept_clients(self):
        while self.running:
            try:
                client_socket, address = self.server_socket.accept()
            except socket.timeout:
                continue
            except OSError:
                break

            client_socket.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

            with self.clients_lock:
                self.clients[client_socket] = address
                self.client_available.set()

            logging.info("Client connected: %s:%s", address[0], address[1])

    def remove_client(self, client_socket):
        with self.clients_lock:
            address = self.clients.pop(client_socket, None)
            if not self.clients:
                self.client_available.clear()

        try:
            client_socket.close()
        except OSError:
            pass

        if address:
            logging.info("Client disconnected: %s:%s", address[0], address[1])

    def wait_for_client(self):
        """Wait until at least one client is connected or the server stops."""
        while self.running and not self.client_available.wait(timeout=1.0):
            pass
        return self.running

    def broadcast(self, event):
        """Send one JSON event followed by a newline to every connected client."""
        message = json.dumps(
            event,
            ensure_ascii=False,
            separators=(",", ":"),
        ) + "\n"
        payload = message.encode("utf-8")

        with self.clients_lock:
            connected_clients = list(self.clients.keys())

        delivered_count = 0

        for client_socket in connected_clients:
            try:
                client_socket.sendall(payload)
                delivered_count += 1
            except OSError:
                self.remove_client(client_socket)

        return delivered_count

    def close(self):
        self.running = False

        try:
            self.server_socket.close()
        except OSError:
            pass

        with self.clients_lock:
            connected_clients = list(self.clients.keys())
            self.clients.clear()
            self.client_available.clear()

        for client_socket in connected_clients:
            try:
                client_socket.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                client_socket.close()
            except OSError:
                pass

        self.accept_thread.join(timeout=2)
        logging.info("TCP server stopped.")


def main():
    parser = argparse.ArgumentParser(
        description="UrbanFlow TCP Traffic Data Simulator"
    )
    parser.add_argument(
        "--streets-file",
        default=os.path.join("data", "Tehran_Streets_By_District.csv"),
        help="Path to the Tehran streets dataset.",
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=1.0,
        help="Delay between generated events in seconds (default: 1).",
    )
    parser.add_argument(
        "--count",
        type=int,
        default=0,
        help="Number of events to generate; 0 means unlimited.",
    )
    parser.add_argument(
        "--bad-rate",
        type=float,
        default=0.10,
        help="Probability of generating a corrupted record (default: 0.10).",
    )
    parser.add_argument(
        "--duplicate-rate",
        type=float,
        default=0.03,
        help="Probability of re-sending a previous event (default: 0.03).",
    )
    parser.add_argument(
        "--late-rate",
        type=float,
        default=0.02,
        help="Probability of generating a late event (default: 0.02).",
    )
    parser.add_argument(
        "--late-min-delay",
        type=float,
        default=60.0,
        help="Minimum event-time delay for late events, in seconds (default: 60).",
    )
    parser.add_argument(
        "--late-max-delay",
        type=float,
        default=600.0,
        help="Maximum event-time delay for late events, in seconds (default: 600).",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=None,
        help="Random seed for reproducible runs.",
    )
    parser.add_argument(
        "--host",
        default="0.0.0.0",
        help="Network interface to listen on (default: 0.0.0.0).",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=9000,
        help="TCP port to listen on (default: 9000).",
    )

    args = parser.parse_args()

    rates = (args.bad_rate, args.duplicate_rate, args.late_rate)
    if (
        args.interval < 0
        or args.count < 0
        or any(rate < 0 or rate > 1 for rate in rates)
        or sum(rates) > 1
    ):
        parser.error(
            "Rates must be between 0 and 1, and their sum "
            "(--bad-rate + --duplicate-rate + --late-rate) must not exceed 1."
        )

    if (
        args.late_min_delay <= 0
        or args.late_max_delay < args.late_min_delay
    ):
        parser.error(
            "Late-event delays must be positive and --late-max-delay "
            "must be greater than or equal to --late-min-delay."
        )

    if not 1 <= args.port <= 65535:
        parser.error("--port must be between 1 and 65535.")

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    try:
        streets = load_streets(args.streets_file)
    except (FileNotFoundError, ValueError) as error:
        logging.error("%s", error)
        return 1

    simulator = TrafficSimulator(
        streets=streets,
        bad_rate=args.bad_rate,
        duplicate_rate=args.duplicate_rate,
        late_rate=args.late_rate,
        late_min_delay=args.late_min_delay,
        late_max_delay=args.late_max_delay,
        seed=args.seed,
    )

    try:
        stream_server = TCPEventServer(args.host, args.port)
    except OSError as error:
        logging.error("Could not start TCP server: %s", error)
        return 1

    logging.info("Loaded %d street-region rows.", len(streets))
    logging.info(
        "Event rates: normal=%.1f%%, corrupted=%.1f%%, duplicate=%.1f%%, late=%.1f%%.",
        (1 - sum(rates)) * 100,
        args.bad_rate * 100,
        args.duplicate_rate * 100,
        args.late_rate * 100,
    )
    stream_server.start()

    count = 0
    logging.info("Waiting for at least one TCP client to connect.")

    try:
        while args.count == 0 or count < args.count:
            if not stream_server.wait_for_client():
                break

            event = simulator.generate_event()
            delivered_count = stream_server.broadcast(event)
            count += 1

            if delivered_count > 0:
                logging.info(
                    "Streamed %s event %s to %d client(s).",
                    simulator.last_event_type,
                    event.get("event_id", "unknown"),
                    delivered_count,
                )

            if args.count == 0 or count < args.count:
                time.sleep(args.interval)

    except KeyboardInterrupt:
        logging.info("Data generation stopped by user.")

    finally:
        stream_server.close()

    logging.info("Generated %d events.", count)
    total_events = sum(simulator.event_counts.values())
    logging.info(
        "Event summary: normal=%d, corrupted=%d, duplicate=%d, late=%d.",
        simulator.event_counts["normal"],
        simulator.event_counts["corrupted"],
        simulator.event_counts["duplicate"],
        simulator.event_counts["late"],
    )
    if total_events:
        logging.info(
            "Observed percentages: normal=%.2f%%, corrupted=%.2f%%, "
            "duplicate=%.2f%%, late=%.2f%%.",
            simulator.event_counts["normal"] * 100 / total_events,
            simulator.event_counts["corrupted"] * 100 / total_events,
            simulator.event_counts["duplicate"] * 100 / total_events,
            simulator.event_counts["late"] * 100 / total_events,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
