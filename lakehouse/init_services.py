"""Prépare le bucket et le topic avant le premier démarrage du flux."""
import os
import time

from confluent_kafka.admin import AdminClient, NewTopic
from minio import Minio


def main():
    client = Minio("minio:9000", os.environ["AWS_ACCESS_KEY_ID"],
                   os.environ["AWS_SECRET_ACCESS_KEY"], secure=False)
    kafka = AdminClient({"bootstrap.servers": "kafka:29092"})
    for attempt in range(30):
        try:
            if not client.bucket_exists("trafic"):
                client.make_bucket("trafic")
            if "trafic" not in kafka.list_topics(timeout=5).topics:
                topic = NewTopic("trafic", num_partitions=3, replication_factor=1)
                kafka.create_topics([topic])["trafic"].result(timeout=10)
            print("Bucket et topic trafic prêts.")
            return
        except Exception as exc:
            if attempt == 29:
                raise
            print("Attente des services", exc)
            time.sleep(3)


if __name__ == "__main__":
    main()
