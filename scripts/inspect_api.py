import requests
import json

CITIES = [
    {"name": "Delhi", "latitude": 28.61, "longitude": 77.21},
    {"name": "Bhubaneswar", "latitude": 20.27, "longitude": 85.84},
]

BASE_URL = "https://api.open-meteo.com/v1/forecast"

for city in CITIES:
    print(f"\n--- Inspecting API response for {city['name']} ---")

    params = {
        "latitude": city["latitude"],
        "longitude": city["longitude"],
        "hourly": "temperature_2m,relativehumidity_2m",
        "timezone": "UTC"
    }

    response = requests.get(BASE_URL, params=params, timeout=10)
    response.raise_for_status()

    data = response.json()

    # Print only the relevant part
    print(json.dumps(data["hourly"], indent=2)[:1000])

