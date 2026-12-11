"""Producteur Kafka : rejoue les transactions PaySim dans le topic "transactions".

- Débit régulé (100 transactions/s par défaut), dans l'ordre du fichier (donc par step croissant).
- Clé du message = compte émetteur (nameOrig) : toutes les transactions d'un compte vont dans
  la même partition, donc sont lues dans l'ordre.
- Valeur = JSON de la transaction, avec tx_id (rang dans le CSV, identique au Parquet) et
  event_time (heure simulée = SIM_START + (step - 1) heures).
- isFraud et isFlaggedFraud ne sont PAS envoyés : la vérité terrain ne sert qu'à l'évaluation,
  faite après coup par jointure sur tx_id avec le Parquet.
- L'horodatage Kafka du message (heure réelle d'envoi) sert à mesurer la latence de détection.

Lancement (dans Docker) :
    docker compose --profile replay up producer
    docker compose run --rm -e MAX_MESSAGES=1000 -e START_STEP=600 producer
"""
import argparse
import csv
import json
import os
import signal
import sys
import time
from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer

FIELDS_SENT = ["step", "type", "amount", "nameOrig", "oldbalanceOrg", "newbalanceOrig",
               "nameDest", "oldbalanceDest", "newbalanceDest"]
INT_FIELDS = {"step"}
TEXT_FIELDS = {"type", "nameOrig", "nameDest"}
LOG_EVERY_S = 10


def parse_args() -> argparse.Namespace:
    env = os.environ.get
    p = argparse.ArgumentParser(description="Rejoue PaySim dans Kafka")
    p.add_argument("--bootstrap", default=env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    p.add_argument("--topic", default=env("KAFKA_TOPIC", "transactions"))
    p.add_argument("--csv", default=env("CSV_PATH", "data/PS_20174392719_1491204439457_log.csv"))
    p.add_argument("--rate", type=float, default=float(env("PRODUCER_RATE", "100")),
                   help="transactions par seconde (0 = sans limite)")
    p.add_argument("--start-step", type=int, default=int(env("START_STEP", "1")),
                   help="ignorer les transactions des steps précédents")
    p.add_argument("--start-tx-id", type=int, default=int(env("START_TX_ID", "1")),
                   help="reprendre à partir de ce tx_id")
    p.add_argument("--max-messages", type=int, default=int(env("MAX_MESSAGES", "0")),
                   help="nombre maximal de messages (0 = tout le fichier)")
    p.add_argument("--sim-start", default=env("SIM_START", "2026-01-01T00:00:00+00:00"),
                   help="date et heure simulées du step 1")
    return p.parse_args()


def to_message(tx_id: int, row: dict, sim_start: datetime) -> dict:
    msg = {"tx_id": tx_id}
    for f in FIELDS_SENT:
        v = row[f]
        msg[f] = int(v) if f in INT_FIELDS else v if f in TEXT_FIELDS else float(v)
    event_time = sim_start + timedelta(hours=msg["step"] - 1)
    msg["event_time"] = event_time.strftime("%Y-%m-%dT%H:%M:%SZ")
    return msg


def main() -> int:
    args = parse_args()
    sim_start = datetime.fromisoformat(args.sim_start).astimezone(timezone.utc)
    producer = Producer({
        "bootstrap.servers": args.bootstrap,
        "client.id": "fraudguard-producer",
        "acks": "all",
        "enable.idempotence": True,     # pas de doublon en cas de nouvel essai réseau
        "linger.ms": 5,
        "compression.type": "lz4",
    })

    stats = {"sent": 0, "delivered": 0, "errors": 0}

    def on_delivery(err, _msg):
        if err is not None:
            stats["errors"] += 1
            print(f"[producer] échec de livraison : {err}", file=sys.stderr)
        else:
            stats["delivered"] += 1

    stop = {"requested": False}

    def request_stop(signum, _frame):
        stop["requested"] = True
        print(f"[producer] signal {signum} reçu, arrêt propre...")

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)

    interval = 1.0 / args.rate if args.rate > 0 else 0.0
    print(f"[producer] {args.csv} -> {args.bootstrap} topic={args.topic} "
          f"débit={args.rate or 'illimité'}/s start_step={args.start_step} "
          f"start_tx_id={args.start_tx_id} max={args.max_messages or 'tout'}")

    start = last_log = next_send = None   # chronomètre démarré au premier envoi (après les lignes ignorées)
    last_tx_id, last_step = 0, 0
    with open(args.csv, newline="", encoding="utf-8") as fh:
        for tx_id, row in enumerate(csv.DictReader(fh), start=1):
            if stop["requested"] or (args.max_messages and stats["sent"] >= args.max_messages):
                break
            if tx_id < args.start_tx_id or int(row["step"]) < args.start_step:
                continue

            msg = to_message(tx_id, row, sim_start)
            if start is None:
                start = last_log = next_send = time.perf_counter()
            while True:
                try:
                    producer.produce(args.topic, key=msg["nameOrig"],
                                     value=json.dumps(msg, separators=(",", ":")),
                                     on_delivery=on_delivery)
                    break
                except BufferError:          # file d'envoi pleine : on laisse partir les messages
                    producer.poll(0.1)
            producer.poll(0)
            stats["sent"] += 1
            last_tx_id, last_step = tx_id, msg["step"]

            if interval:                      # régulation du débit
                next_send += interval
                delay = next_send - time.perf_counter()
                if delay > 0:
                    time.sleep(delay)
                else:
                    next_send = time.perf_counter()  # en retard : on ne rattrape pas en rafale

            now = time.perf_counter()
            if now - last_log >= LOG_EVERY_S:
                print(f"[producer] envoyés={stats['sent']:,} débit={stats['sent'] / (now - start):.1f}/s "
                      f"step={last_step} dernier tx_id={last_tx_id}")
                last_log = now

    remaining = producer.flush(30)
    elapsed = time.perf_counter() - start if start is not None else 0.0
    print(f"[producer] terminé : envoyés={stats['sent']:,} livrés={stats['delivered']:,} "
          f"erreurs={stats['errors']} non livrés={remaining} en {elapsed:.1f} s "
          f"({stats['sent'] / elapsed if elapsed else 0:.1f}/s)")
    if last_tx_id:
        print(f"[producer] dernier tx_id envoyé = {last_tx_id} (step {last_step}) ; "
              f"pour reprendre : START_TX_ID={last_tx_id + 1}")
    return 0 if stats["errors"] == 0 and remaining == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
