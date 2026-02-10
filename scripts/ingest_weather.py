import requests
import psycopg2
from datetime import datetime, timedelta

# ---------------- CONFIG ----------------
PIPELINE_NAME = "weather_hourly_api"

DB_CONFIG = {
    "host": "localhost",
    "dbname": "etl_lab",
    "user": "etl_user",
    "password": "1234"   # OK for now; env var later
}

CITIES = [
    {"name": "Delhi", "latitude": 28.61, "longitude": 77.21},
    {"name": "Bhubaneswar", "latitude": 20.27, "longitude": 85.84},
]

BASE_URL = "https://api.open-meteo.com/v1/forecast"


# ---------------- WATERMARK ----------------
def get_watermark(conn):
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT last_watermark_ts
            FROM ingestion_watermark
            WHERE pipeline_name = %s
            """,
            (PIPELINE_NAME,)
        )
        row = cur.fetchone()
        if row is None:
            raise RuntimeError("Watermark not found for pipeline")
        return row[0]


def update_watermark(conn, new_watermark):
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE ingestion_watermark
            SET last_watermark_ts = %s,
                updated_at = NOW()
            WHERE pipeline_name = %s
            """,
            (new_watermark, PIPELINE_NAME)
        )


# ---------------- API CALL ----------------
def fetch_weather(city):
    params = {
        "latitude": city["latitude"],
        "longitude": city["longitude"],
        "hourly": "temperature_2m,relativehumidity_2m",
        "timezone": "UTC"
    }

    response = requests.get(BASE_URL, params=params, timeout=10)
    response.raise_for_status()
    return response.json()


# ---------------- NORMALIZE + FILTER ----------------
def normalize_and_filter(data, city, effective_start):
    records = []

    times = data["hourly"]["time"]
    temps = data["hourly"]["temperature_2m"]
    hums = data["hourly"]["relativehumidity_2m"]

    for i in range(len(times)):
        weather_time = datetime.fromisoformat(times[i])

        # watermark + lookback filter
        if weather_time < effective_start:
            continue

        records.append({
            "weather_time": weather_time,
            "latitude": city["latitude"],
            "longitude": city["longitude"],
            "temperature_2m": temps[i],
            "relative_humidity": hums[i],
        })

    return records


# ---------------- UPSERT ----------------
def upsert_weather_records(conn, records):
    if not records:
        return 0

    with conn.cursor() as cur:
        for r in records:
            cur.execute(
                """
                INSERT INTO weather_hourly (
                    weather_time,
                    latitude,
                    longitude,
                    temperature_2m,
                    relative_humidity
                )
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (weather_time, latitude, longitude)
                DO UPDATE SET
                    temperature_2m = EXCLUDED.temperature_2m,
                    relative_humidity = EXCLUDED.relative_humidity,
                    ingested_at = NOW()
                """,
                (
                    r["weather_time"],
                    r["latitude"],
                    r["longitude"],
                    r["temperature_2m"],
                    r["relative_humidity"],
                )
            )

    return len(records)


# ---------------- MAIN PIPELINE ----------------
def main():
    conn = psycopg2.connect(**DB_CONFIG)

    try:
        # 1. Read watermark
        watermark = get_watermark(conn)
        print(f"Current watermark: {watermark}")

        # 2. Apply lookback window
        effective_start = watermark - timedelta(hours=1)
        print(f"Effective ingestion start: {effective_start}")

        total_rows = 0
        max_weather_time = None

        # 3. Fetch + process each city
        for city in CITIES:
            print(f"Fetching data for {city['name']}")

            data = fetch_weather(city)
            records = normalize_and_filter(data, city, effective_start)

            inserted = upsert_weather_records(conn, records)
            total_rows += inserted

            print(f"{city['name']} → {inserted} records upserted")

            # track max ingested timestamp
            if records:
                city_max = max(r["weather_time"] for r in records)
                if max_weather_time is None or city_max > max_weather_time:
                    max_weather_time = city_max

        # 4. Commit data ONLY if everything succeeded
        conn.commit()
        print(f"Total records processed: {total_rows}")

        # 5. Advance watermark safely
        if max_weather_time:
            update_watermark(conn, max_weather_time)
            conn.commit()
            print(f"Watermark advanced to: {max_weather_time}")

    finally:
        conn.close()


if __name__ == "__main__":
    main()
