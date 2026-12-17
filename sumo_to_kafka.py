import argparse
import json
import time
from datetime import datetime, timezone
from confluent_kafka import Producer
import traci


def main():
    parser = argparse.ArgumentParser(description="Stream SUMO simulation edge telemetry to Kafka.")
    parser.add_argument("--sumocfg", required=True, help="Path to SUMO .sumocfg file")
    parser.add_argument("--bootstrap", default="localhost:9092", help="Kafka bootstrap servers")
    parser.add_argument("--topic", default="trafic", help="Kafka topic name")
    parser.add_argument("--gui", action="store_true", help="Launch sumo-gui instead of sumo")
    parser.add_argument("--step-delay", type=float, default=0.2, help="Sleep seconds per simulation step")
    args = parser.parse_args()

    binary = "sumo-gui" if args.gui else "sumo"
    traci.start([binary, "-c", args.sumocfg])
    producer = Producer({"bootstrap.servers": args.bootstrap})

    try:
        step = 0
        while traci.simulation.getMinExpectedNumber() > 0:
            traci.simulationStep()
            ts = datetime.now(timezone.utc).isoformat()
            edge_ids = [e for e in traci.edge.getIDList() if not e.startswith(":")]

            for edge_id in edge_ids:
                veh_count = traci.edge.getLastStepVehicleNumber(edge_id)
                mean_speed_ms = traci.edge.getLastStepMeanSpeed(edge_id)
                occupancy = traci.edge.getLastStepOccupancy(edge_id)
                speed_kmh = round(max(0.0, mean_speed_ms * 3.6), 2)

                event = {
                    "timestamp": ts,
                    "source": "sumo",
                    "sensor_id": edge_id,
                    "segment_id": edge_id,
                    "speed_kmh": speed_kmh,
                    "vehicle_count": veh_count,
                    "occupancy": round(min(1.0, max(0.0, occupancy)), 3),
                    "congestion_level": "FLUIDE" if speed_kmh >= 55 else ("MODERE" if speed_kmh >= 30 else "CONGESTIONNE")
                }
                producer.produce(
                    topic=args.topic,
                    key=edge_id.encode("utf-8"),
                    value=json.dumps(event).encode("utf-8")
                )
            producer.poll(0)
            step += 1
            if step % 10 == 0:
                producer.flush()
                print(f"[SUMO STEP {step}] Streamed {len(edge_ids)} edges to '{args.topic}'")
            time.sleep(args.step_delay)
    finally:
        producer.flush()
        traci.close()


if __name__ == "__main__":
    main()
