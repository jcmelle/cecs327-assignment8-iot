# CECS 327 Assignment 8: Distributed IoT System

## Overview

This project connects a TCP client to a Python server that answers questions using sensor records from House A and House B. Each house has a NeonDB database. DataNiz stores the readings and can forward new readings to the other house after sharing is enabled.

## Architecture and data sources

The client sends a supported question to the server over TCP. The server reads records from the relevant NeonDB sources, processes the sensor data, and sends a result back to the client.

The server reads `public.sensor_data_virtual`. Each row has a timestamp and a JSON payload containing information such as the DataNiz topic, device IDs, and sensor readings. The server uses `parent_asset_uid` to identify which house a device belongs to and uses sensor-key names to find moisture, current, and water-flow readings.

## Requirements

- Python 3.9 or later
- PostgreSQL driver: `psycopg2-binary`
- Access to the required House A and House B NeonDB databases

Install the driver with:

```powershell
py -m pip install -r requirements.txt
```

## Database configuration

Set the database URLs as environment variables. The example below runs the server from House B and connects to House A as the peer database:

```powershell
$env:LOCAL_HOUSE = "B"
$env:LOCAL_DATABASE_URL = "<House B NeonDB URL>"
$env:PEER_DATABASE_URL = "<House A NeonDB URL>"
```

The server also accepts `HOUSE_B_DATABASE_URL` for the local database and `HOUSE_A_DATABASE_URL` for the peer database. Do not commit database URLs, passwords, or `.env` files to this public repository.

The device ID lists have defaults in `server.py`. If device IDs change, set `HOUSE_A_DEVICE_UIDS` and `HOUSE_B_DEVICE_UIDS` to comma-separated `parent_asset_uid` values.

`SHARING_START_UTC` is an optional ISO 8601 timestamp with a time zone. It is used when the peer database URL is unavailable and the server needs to decide whether a requested time window is entirely after sharing began.

## Run the system

In PowerShell, start the server:

```powershell
py .\server.py
```

When prompted for a port, enter `5000`.

Open a second PowerShell window and start the client:

```powershell
py .\client.py
```

Enter the server IP address and port. Use `127.0.0.1` when the client and server are on the same computer. From another computer, use the server computer’s network IP address. Enter a supported question or type `quit` to close the client. Stop the server with `Ctrl+C`.

## Supported questions

- What is the average moisture inside our kitchen fridges in the past hours, week and month?
- What is the average water consumption per cycle across our smart dishwashers in the past hour, week and month?
- Which house consumed more electricity in the past 24 hours, and by how much?

The client accepts these questions regardless of capitalization or extra spaces. It rejects unsupported questions before sending them to the server.

## Distributed query processing

The server matches each question to a query type, then reads numeric sensor values from the JSON payloads in the requested time window. It uses the configured device IDs and sensor-key names to select the relevant records.

When both database URLs are configured, the server reads each house’s records from that house’s own database. This avoids counting replicated copies as additional readings. If the peer database URL is unavailable, the server can use the local database for peer records only when the requested time window starts at or after `SHARING_START_UTC`. Older peer history requires access to the peer’s original database.

## Query calculations and completeness

- **Moisture:** The server calculates the arithmetic mean of matching numeric moisture readings for the past hour, week, and 30 days. It reports the reading count; it does not enforce a minimum count.
- **Dishwasher water:** The server integrates numeric flow readings in L/min using adjacent readings from the same device and sensor key. It skips intervals longer than five minutes and converts liters to US gallons. It reports total volume because the data does not reliably mark dishwasher cycle start and end times.
- **Electricity:** For the past 24 hours, the server integrates nonnegative current readings for each device and sensor key. It skips intervals longer than five minutes and estimates energy using 120 V and a power factor of 1.0. The comparison is returned only if both houses have positive sensor-time coverage. The result includes sample counts and coverage time; it is an estimate for monitored devices, not a calibrated whole-house meter reading.

The server uses UTC timestamps for filtering and displays result times in Pacific time.

## DataNiz metadata and sharing

DataNiz metadata helped identify each device and sensor. The server uses `parent_asset_uid` to map readings to House A or House B and sensor-key names to find moisture, current, and water-flow data. Topics and board names helped verify the device and sensor mappings.

Sharing forwards new readings after a connection is enabled; it does not copy older peer readings. The server uses each house’s original database for its historical readings when that database is configured.
