import os
import socket
from collections import defaultdict
from contextlib import closing
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import psycopg2


SUPPORTED_QUERIES = {
    "what is the average moisture inside our kitchen fridges in the past hours, week and month?": "moisture",
    "what is the average water consumption per cycle across our smart dishwashers in the past hour, week and month?": "water",
    "which house consumed more electricity in the past 24 hours, and by how much?": "electricity",
}

PERIODS = (
    ("past hour", timedelta(hours=1)),
    ("past week", timedelta(days=7)),
    ("past month", timedelta(days=30)),
)
PACIFIC = ZoneInfo("America/Los_Angeles")

# Estimate assumptions for virtual current readings.
NOMINAL_VOLTAGE_V = 120.0
ASSUMED_POWER_FACTOR = 1.0

# DataNiz parent_asset_uid values for House A (Darris), confirmed in
# House B's shared-record query.
HOUSE_A_DEVICE_UIDS_DEFAULT = {
    "7hr-dh8-038-3hm",  # Dishwasher
    "eug-8vs-203-k69",  # Fridge 1 (appears on two board rows)
}

# DataNiz parent_asset_uid values for House B (Joelle), from her own DB.
HOUSE_B_DEVICE_UIDS_DEFAULT = {
    "10d-y7l-mm4-1w9",  # Smart Dishwasher
    "fb723160-d360-4c17-82fc-65ae6d554870",  # Smart Fridge 2
    "k07-msl-1f6-3gb",  # Smart Fridge 1
}


def normalize(text):
    """Ignore capitalization and extra spaces when matching a question."""
    return " ".join(text.casefold().split())


def parse_sharing_start(value):
    """Parse an ISO 8601 sharing timestamp and require an explicit timezone."""
    if not value:
        return None
    normalized = value.replace("Z", "+00:00")
    parsed = datetime.fromisoformat(normalized)
    if parsed.tzinfo is None:
        raise ValueError("SHARING_START_UTC must include a timezone, such as +00:00 or Z.")
    return parsed


def parse_uid_set(environment_name, default_values):
    value = os.getenv(environment_name)
    if not value:
        return set(default_values)
    return {uid.strip() for uid in value.split(",") if uid.strip()}


def configured_sources():
    """Use House B locally and House A's database as the source for House A data."""
    local_house = os.getenv("LOCAL_HOUSE", "B").strip().upper()
    if local_house not in {"A", "B"}:
        raise ValueError("LOCAL_HOUSE must be A or B. This copy is set up for House B.")

    peer_house = "A" if local_house == "B" else "B"
    local_url = (
        os.getenv("LOCAL_DATABASE_URL")
        or os.getenv(f"HOUSE_{local_house}_DATABASE_URL")
        or os.getenv("NEON_DATABASE_URL")
    )
    if not local_url:
        raise ValueError(
            "Set LOCAL_DATABASE_URL to your House B NeonDB URL, "
            "or set HOUSE_B_DATABASE_URL."
        )

    peer_url = (
        os.getenv("PEER_DATABASE_URL")
        or os.getenv(f"HOUSE_{peer_house}_DATABASE_URL")
    )
    house_uids = {
        "A": parse_uid_set("HOUSE_A_DEVICE_UIDS", HOUSE_A_DEVICE_UIDS_DEFAULT),
        "B": parse_uid_set("HOUSE_B_DEVICE_UIDS", HOUSE_B_DEVICE_UIDS_DEFAULT),
    }
    share_start = parse_sharing_start(os.getenv("SHARING_START_UTC"))
    if peer_url:
        if not house_uids[peer_house]:
            raise ValueError(
                f"Set HOUSE_{peer_house}_DEVICE_UIDS to Darris's "
                "DataNiz parent_asset_uid values."
            )
    return local_house, local_url, peer_url, house_uids, share_start


def sensor_sum_and_count(
    database_url, key_pattern, device_uids, start_time, end_time
):
    """Return sum/count for numeric readings from selected DataNiz devices."""
    sql = """
        SELECT COALESCE(SUM(reading.value::numeric), 0), COUNT(*)
        FROM public.sensor_data_virtual AS record
        CROSS JOIN LATERAL jsonb_each_text(record.payload::jsonb) AS reading(key, value)
        WHERE record.time >= %s
          AND record.time < %s
          AND record.payload::jsonb ->> 'parent_asset_uid' = ANY(%s)
          AND reading.key ILIKE %s
          AND reading.value ~ '^-?[0-9]+([.][0-9]+)?$'
    """
    parameters = [start_time, end_time, device_uids, key_pattern]

    with closing(psycopg2.connect(database_url)) as connection:
        with connection.cursor() as cursor:
            cursor.execute(sql, parameters)
            return cursor.fetchone()


def current_samples_from_source(database_url, device_uids, start_time, end_time):
    """Read current-like numeric sensor samples with their DataNiz ownership metadata."""
    sql = """
        SELECT record.time,
               record.payload::jsonb ->> 'parent_asset_uid' AS device_uid,
               reading.key,
               reading.value
        FROM public.sensor_data_virtual AS record
        CROSS JOIN LATERAL jsonb_each_text(record.payload::jsonb) AS reading(key, value)
        WHERE record.time >= %s
          AND record.time < %s
          AND record.payload::jsonb ->> 'parent_asset_uid' = ANY(%s)
          AND reading.key ILIKE '%%current%%'
          AND reading.value ~ '^-?[0-9]+([.][0-9]+)?$'
        ORDER BY record.time
    """
    with closing(psycopg2.connect(database_url)) as connection:
        with connection.cursor() as cursor:
            cursor.execute(sql, [start_time, end_time, device_uids])
            return cursor.fetchall()


def flow_samples_from_source(database_url, device_uids, start_time, end_time):
    """Read numeric dishwasher flow-rate samples and their timestamps."""
    sql = """
        SELECT record.time,
               record.payload::jsonb ->> 'parent_asset_uid' AS device_uid,
               reading.key,
               reading.value
        FROM public.sensor_data_virtual AS record
        CROSS JOIN LATERAL jsonb_each_text(record.payload::jsonb) AS reading(key, value)
        WHERE record.time >= %s
          AND record.time < %s
          AND record.payload::jsonb ->> 'parent_asset_uid' = ANY(%s)
          AND reading.key ILIKE '%%water%%flow%%'
          AND reading.value ~ '^-?[0-9]+([.][0-9]+)?$'
        ORDER BY record.time
    """
    with closing(psycopg2.connect(database_url)) as connection:
        with connection.cursor() as cursor:
            cursor.execute(sql, [start_time, end_time, device_uids])
            return cursor.fetchall()


def house_records(house, local_house, local_url, peer_url, house_uids,
                  share_start, key_pattern, start_time, end_time):
    """Read each household from its own database to avoid partial replica counts."""
    database_url = local_url if house == local_house else peer_url
    if not database_url:
        if house != local_house and share_start and start_time >= share_start:
            database_url = local_url
        else:
            raise ValueError(
                f"House {house}'s records are needed for this time window. "
                f"Set HOUSE_{house}_DATABASE_URL to that house's NeonDB URL."
            )

    return sensor_sum_and_count(
        database_url, key_pattern, sorted(house_uids[house]), start_time, end_time
    )

def average_sensor_value(key_pattern, start_time, end_time):
    """Combine both houses from their original databases without counting replicas twice."""
    local_house, local_url, peer_url, house_uids, share_start = configured_sources()
    total = 0.0
    count = 0

    for house in ("A", "B"):
        subtotal, source_count = house_records(
            house,
            local_house,
            local_url,
            peer_url,
            house_uids,
            share_start,
            key_pattern,
            start_time,
            end_time,
        )
        total += float(subtotal)
        count += source_count

    return (total / count, count) if count else (None, 0)


def local_time(value):
    return value.astimezone(PACIFIC).strftime("%b %d, %Y %I:%M %p %Z")


def format_average(key_pattern, unit, conversion=1.0):
    lines = []
    end_time = datetime.now(timezone.utc)
    for label, duration in PERIODS:
        start_time = end_time - duration
        value, count = average_sensor_value(key_pattern, start_time, end_time)
        window = f"{local_time(start_time)} to {local_time(end_time)}"
        if value is None:
            lines.append(f"{label} ({window}): no matching readings")
        else:
            lines.append(
                f"{label} ({window}): {value * conversion:.2f} {unit} "
                f"({count} readings)"
            )
    return "\n".join(lines)


def current_samples_for_house(house, local_house, local_url, peer_url,
                              house_uids, share_start, start_time, end_time):
    """Read a household's current samples from its own database, once."""
    database_url = local_url if house == local_house else peer_url
    if not database_url:
        if house != local_house and share_start and start_time >= share_start:
            database_url = local_url
        else:
            raise ValueError(
                f"House {house}'s current history is unavailable. Set its NeonDB URL."
            )
    return current_samples_from_source(
        database_url, sorted(house_uids[house]), start_time, end_time
    )

def flow_samples_for_house(house, local_house, local_url, peer_url,
                           house_uids, share_start, start_time, end_time):
    """Read a household's flow samples from its own database, once."""
    database_url = local_url if house == local_house else peer_url
    if not database_url:
        if house != local_house and share_start and start_time >= share_start:
            database_url = local_url
        else:
            raise ValueError(
                f"House {house}'s flow history is unavailable. Set its NeonDB URL."
            )
    return flow_samples_from_source(
        database_url, sorted(house_uids[house]), start_time, end_time
    )

def integrate_flow_volume(samples, maximum_gap=timedelta(minutes=5)):
    """Estimate liters by integrating L/min samples over observed time intervals."""
    series = defaultdict(list)
    for timestamp, device_uid, sensor_key, raw_value in samples:
        value = float(raw_value)
        if value >= 0:
            series[(device_uid, sensor_key)].append((timestamp, value))

    liters = 0.0
    covered_minutes = 0.0
    for readings in series.values():
        readings.sort(key=lambda item: item[0])
        for (time_a, flow_a), (time_b, flow_b) in zip(readings, readings[1:]):
            gap = time_b - time_a
            if timedelta(0) < gap <= maximum_gap:
                minutes = gap.total_seconds() / 60.0
                liters += ((flow_a + flow_b) / 2.0) * minutes
                covered_minutes += minutes

    return liters, covered_minutes, len(samples)


def water_volume_estimates():
    """Estimate total observed water volume for both houses in each time window."""
    local_house, local_url, peer_url, house_uids, share_start = configured_sources()
    end_time = datetime.now(timezone.utc)
    lines = []

    for label, duration in PERIODS:
        start_time = end_time - duration
        samples = []
        for house in ("A", "B"):
            samples.extend(flow_samples_for_house(
                house,
                local_house,
                local_url,
                peer_url,
                house_uids,
                share_start,
                start_time,
                end_time,
            ))

        liters, covered_minutes, sample_count = integrate_flow_volume(samples)
        window = f"{local_time(start_time)} to {local_time(end_time)}"
        if covered_minutes == 0:
            lines.append(f"{label} ({window}): not enough readings to estimate volume")
            continue

        gallons = liters * 0.264172
        lines.append(
            f"{label} ({window}): about {gallons:.2f} US gallons total "
            f"({sample_count} readings; {covered_minutes / 60.0:.2f} sensor-hours covered)"
        )

    return "\n".join(lines)


def integrate_current_amp_hours(samples, maximum_gap=timedelta(minutes=5)):
    """Integrate nonnegative simulated amp readings over time to estimate amp-hours."""
    series = defaultdict(list)
    negative_count = 0
    for timestamp, device_uid, sensor_key, raw_value in samples:
        value = float(raw_value)
        if value < 0:
            negative_count += 1
            continue
        series[(device_uid, sensor_key)].append((timestamp, value))

    amp_hours = 0.0
    covered_hours = 0.0
    for readings in series.values():
        readings.sort(key=lambda item: item[0])
        for (time_a, value_a), (time_b, value_b) in zip(readings, readings[1:]):
            gap = time_b - time_a
            if timedelta(0) < gap <= maximum_gap:
                hours = gap.total_seconds() / 3600.0
                amp_hours += ((value_a + value_b) / 2.0) * hours
                covered_hours += hours

    return amp_hours, covered_hours, negative_count, len(samples)


def electricity_comparison():
    """Estimate kWh from each house's own simulated amp readings and stated assumptions."""
    local_house, local_url, peer_url, house_uids, share_start = configured_sources()
    end_time = datetime.now(timezone.utc)
    start_time = end_time - timedelta(hours=24)
    results = {}

    for house in ("A", "B"):
        samples = current_samples_for_house(
            house,
            local_house,
            local_url,
            peer_url,
            house_uids,
            share_start,
            start_time,
            end_time,
        )
        results[house] = integrate_current_amp_hours(samples)

    a_amp_hours, a_hours, a_negative, a_count = results["A"]
    b_amp_hours, b_hours, b_negative, b_count = results["B"]
    # kWh = amp-hours * assumed volts * assumed power factor / 1000.
    a_value = a_amp_hours * NOMINAL_VOLTAGE_V * ASSUMED_POWER_FACTOR / 1000.0
    b_value = b_amp_hours * NOMINAL_VOLTAGE_V * ASSUMED_POWER_FACTOR / 1000.0
    if a_hours == 0 or b_hours == 0:
        return (
            "Not enough valid current sensor samples from both houses in the past 24 hours "
            "to compare usage. Check the device IDs, current sensor keys, and share history."
        )

    if a_value > b_value:
        higher_house, difference = "House A", a_value - b_value
    elif b_value > a_value:
        higher_house, difference = "House B", b_value - a_value
    else:
        higher_house, difference = "Neither house", 0.0

    return (
        f"Past 24 hours ({local_time(start_time)} to {local_time(end_time)}):\n"
        f"House A estimated monitored-device energy: {a_value:.3f} kWh "
        f"({a_count} samples; {a_hours:.2f} sensor-hours covered)\n"
        f"House B estimated monitored-device energy: {b_value:.3f} kWh "
        f"({b_count} samples; {b_hours:.2f} sensor-hours covered)\n"
        f"Higher estimate: {higher_house}; difference: {difference:.3f} kWh.\n"
        f"Estimate assumes the configured readings represent amperes, {NOMINAL_VOLTAGE_V:.0f} V, "
        f"and power factor {ASSUMED_POWER_FACTOR:.1f}; it is not calibrated real-world energy. "
        "Negative readings were excluded "
        f"({a_negative} House A, {b_negative} House B)."
    )


def run_query(question):
    query_type = SUPPORTED_QUERIES.get(normalize(question))
    if query_type is None:
        return "Sorry, this query cannot be processed. Please try one of the supported queries."

    try:
        if query_type == "moisture":
            averages = format_average("%moisture%", "sensor units")
            return (
                "Average simulated fridge moisture sensor readings (raw sensor units):\n"
                + averages
            )

        if query_type == "water":
            estimates = water_volume_estimates()
            return (
                "Estimated total dishwasher water volume, calculated by integrating "
                "the L/min readings over time and converting liters to US gallons. "
                "This is not a per-cycle average because the data has no reliable "
                "cycle start/end markers. Gaps over five minutes are excluded.\n"
                + estimates
            )

        return electricity_comparison()
    except ValueError as error:
        return f"Server setup error: {error}"
    except psycopg2.Error as error:
        # Keep database details in the server console, not in the client response.
        print(f"Database error: {error}")
        return "I could not read the NeonDB data. Check the database URL and table connection."
    except Exception as error:
        # Keep the server alive if an unexpected query-processing error occurs.
        print(f"Unexpected query error ({type(error).__name__}): {error}")
        return "The server could not complete that query. Check the server window for details."


def main():
    host = "0.0.0.0"
    port_text = input("Enter the port to listen on: ").strip()

    try:
        port = int(port_text)
        if not 1 <= port <= 65535:
            raise ValueError
    except ValueError:
        print("Invalid port. Enter a number from 1 to 65535.")
        return

    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

    try:
        server.bind((host, port))
    except OSError as error:
        print(f"Could not bind to port {port}: {error}")
        server.close()
        return

    server.listen(5)
    server.settimeout(1)
    print(f"Server listening on port {port}. Press Ctrl+C to stop.")

    try:
        while True:
            try:
                connection, address = server.accept()
            except socket.timeout:
                continue

            print(f"Connected by {address}")
            with connection:
                while True:
                    try:
                        data = connection.recv(4096)
                    except OSError as error:
                        print(f"Client connection error: {error}")
                        break

                    if not data:
                        break

                    question = data.decode("utf-8", errors="replace").strip()
                    print(f"Received question: {question}")
                    reply = run_query(question)
                    connection.sendall(reply.encode("utf-8"))

            print(f"Client {address} disconnected")
    except KeyboardInterrupt:
        print("\nServer shutting down.")
    finally:
        server.close()


if __name__ == "__main__":
    main()
