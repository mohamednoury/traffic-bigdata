
import math
from collections import defaultdict


def validate_data(records):
    valid = []

    for record in records:
        try:
            road = str(record["road"]).strip()
            speed = float(record["speed"])
            vehicles = int(record["vehicles"])

            if not road:
                continue

            if not math.isfinite(speed):
                continue

            if speed < 0 or vehicles < 0:
                continue

            valid.append({
                "road": road,
                "speed": speed,
                "vehicles": vehicles
            })

        except (KeyError, TypeError, ValueError, OverflowError):
            continue

    if not valid:
        raise ValueError("No valid traffic data available")

    return valid


def calculate_kpis(records):
    roads = defaultdict(list)

    for record in records:
        roads[record["road"]].append(record)

    road_statistics = []

    for road, measurements in sorted(roads.items()):
        average_speed = sum(
            r["speed"] for r in measurements
        ) / len(measurements)

        road_statistics.append({
            "road": road,
            "average_speed": round(average_speed, 2),
            "vehicle_count": sum(
                r["vehicles"] for r in measurements
            ),
            "congested": average_speed < 30
        })

    return {
        "total_records": len(records),
        "average_speed": round(
            sum(r["speed"] for r in records) / len(records), 2
        ),
        "total_vehicles": sum(
            r["vehicles"] for r in records
        ),
        "congested_roads": sum(
            r["congested"] for r in road_statistics
        ),
        "road_statistics": road_statistics
    }
