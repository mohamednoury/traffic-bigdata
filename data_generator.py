import math
import random
from datetime import datetime, timezone


def _rush_hour_factor(hour_float: float) -> float:
    morning = math.exp(-((hour_float - 8.5) ** 2) / (2 * 1.1 ** 2))
    evening = math.exp(-((hour_float - 18.2) ** 2) / (2 * 1.3 ** 2))
    night_dip = 0.25 if (hour_float < 5.5 or hour_float > 23.0) else 1.0
    return max(0.15, min(1.0, (0.35 + 0.65 * max(morning, evening)) * night_dip))


def generate_sensor_batch(sensors: list, sim_time: datetime | None = None, incident_prob: float = 0.03) -> list[dict]:
    ts = sim_time or datetime.now(timezone.utc)
    hour_float = ts.hour + ts.minute / 60.0 + ts.second / 3600.0
    rush = _rush_hour_factor(hour_float)
    records = []

    for s in sensors:
        bias = float(s.get("congestion_bias", 0.3))
        cap = int(s.get("capacity_veh", 35))
        base_speed = float(s.get("base_speed_kmh", 70.0))

        load = min(1.0, max(0.05, rush * (0.65 + 0.6 * bias) + random.gauss(0.0, 0.08)))
        incident = 0.45 if random.random() < (incident_prob * (0.5 + bias)) else 1.0

        vehicle_count = max(0, int(round(cap * load + random.gauss(0.0, 2.0))))
        occupancy = round(min(0.98, max(0.02, load * (0.75 + 0.25 * bias) + random.gauss(0.0, 0.03))), 3)
        speed_drop = min(0.82, load * (0.35 + 0.45 * bias))
        speed_kmh = round(max(5.0, base_speed * (1.0 - speed_drop) * incident + random.gauss(0.0, 2.5)), 2)

        if speed_kmh >= 55.0:
            congestion_level = "FLUIDE"
        elif speed_kmh >= 30.0:
            congestion_level = "MODERE"
        else:
            congestion_level = "CONGESTIONNE"

        records.append({
            "timestamp": ts.isoformat(),
            "source": "sim_sensor",
            "sensor_id": s["sensor_id"],
            "segment_id": s["segment_id"],
            "speed_kmh": speed_kmh,
            "vehicle_count": vehicle_count,
            "occupancy": occupancy,
            "congestion_level": congestion_level
        })

    return records
