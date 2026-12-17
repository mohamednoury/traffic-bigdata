"""Extrait reproductible pour MLlib. Exécuter à la racine du dépôt."""
import csv
from datetime import datetime, timedelta


def prepare():
    with open("data/METR-LA.csv", encoding="utf-8-sig", newline="") as src, open(
            "data/ml_history.csv", "w", newline="", encoding="utf8") as dst:
        reader = csv.reader(src)
        sensors = next(reader)[1:21]
        writer = csv.writer(dst)
        writer.writerow(["segment_id", "window_start", "mean_speed_kmh"])
        n = skipped = 0
        start = datetime(2012, 3, 1)
        for row in reader:
            t = datetime.fromisoformat(row[0])
            if t >= start + timedelta(days=17):
                break
            for sensor, value in zip(sensors, row[1:]):
                # Une valeur nulle METR-LA est considérée comme manquante ici.
                v = float(value or 0) * 1.60934
                if not 0 < v <= 300:
                    skipped += 1
                    continue
                writer.writerow(["metr_la_" + sensor, t.isoformat(), round(v, 2)])
                n += 1
        print(n, "mesures retenues,", skipped, "écartées")


if __name__ == "__main__":
    prepare()
