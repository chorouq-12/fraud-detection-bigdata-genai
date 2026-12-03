#!/usr/bin/env python3
"""Partie 1 - Collecte : producteur Kafka de transactions JSON.

Deux modes :
  * simulation (défaut) : génère des transactions de type PaySim avec des schémas de fraude
    réalistes (vidage de compte victime -> TRANSFER vers un compte "mule" -> CASH_OUT) ;
  * --csv <fichier PaySim> : rejoue le dataset Kaggle PaySim ligne par ligne.
"""
import argparse, csv, json, os, random, sys, time, uuid
from datetime import datetime, timezone
from kafka import KafkaProducer

TYPES = ["PAYMENT", "CASH_IN", "CASH_OUT", "TRANSFER", "DEBIT"]
WEIGHTS = [0.35, 0.22, 0.30, 0.08, 0.05]


class Simulator:
    def __init__(self, n_customers=5000, n_merchants=300, n_mules=8, fraud_rate=0.01, tx_per_step=500):
        self.customers = [f"C{i:09d}" for i in range(1, n_customers + 1)]
        self.merchants = [f"M{i:09d}" for i in range(1, n_merchants + 1)]
        self.mules = [f"C99{i:07d}" for i in range(1, n_mules + 1)]   # hubs de blanchiment
        self.bal = {}
        self.fraud_rate, self.tx_per_step, self.counter = fraud_rate, tx_per_step, 0

    def balance(self, acc):
        if acc.startswith("M"):
            return 0.0
        if acc not in self.bal:
            self.bal[acc] = round(random.lognormvariate(9.0, 1.0), 2)
        return self.bal[acc]

    def _rec(self, step, typ, orig, dest, amount, fraud):
        oo, od = self.balance(orig), self.balance(dest)
        no = oo + amount if typ == "CASH_IN" else max(oo - amount, 0.0)
        nd = od + amount if (typ == "TRANSFER" and not dest.startswith("M")) else od
        self.bal[orig] = no
        if not dest.startswith("M"):
            self.bal[dest] = nd
        return {"tx_id": str(uuid.uuid4()), "step": step, "type": typ, "amount": round(amount, 2),
                "nameOrig": orig, "oldbalanceOrg": round(oo, 2), "newbalanceOrig": round(no, 2),
                "nameDest": dest, "oldbalanceDest": round(od, 2), "newbalanceDest": round(nd, 2),
                "isFraud": int(fraud), "timestamp": datetime.now(timezone.utc).isoformat()}

    def _normal(self, step):
        typ = random.choices(TYPES, WEIGHTS)[0]
        orig = random.choice(self.customers)
        bal = self.balance(orig)
        if typ != "CASH_IN" and bal < 50:
            self.bal[orig] = bal = round(random.lognormvariate(8.5, 1.0), 2)
        amount = random.lognormvariate(6.5, 1.0)
        if typ != "CASH_IN":
            amount = min(amount, bal * random.uniform(0.05, 0.8))
        dest = random.choice(self.merchants if typ in ("PAYMENT", "DEBIT", "CASH_IN") else self.customers)
        return self._rec(step, typ, orig, dest, max(amount, 1.0), False)

    def _fraud_pair(self, step):
        victim, mule = random.choice(self.customers), random.choice(self.mules)
        if self.balance(victim) < 500:
            self.bal[victim] = round(random.uniform(5_000, 200_000), 2)
        amount = self.bal[victim] * random.uniform(0.9, 1.0)
        t1 = self._rec(step, "TRANSFER", victim, mule, amount, True)
        t2 = self._rec(step, "CASH_OUT", mule, random.choice(self.merchants), amount, True)
        return [t1, t2]

    def next(self):
        self.counter += 1
        step = 1 + self.counter // self.tx_per_step          # 1 step = 1 heure simulée
        if random.random() < self.fraud_rate:
            return self._fraud_pair(step)
        return [self._normal(step)]


def from_paysim(path):
    with open(path, newline="") as f:
        for r in csv.DictReader(f):
            yield {"tx_id": str(uuid.uuid4()), "step": int(r["step"]), "type": r["type"], "amount": float(r["amount"]),
                   "nameOrig": r["nameOrig"], "oldbalanceOrg": float(r["oldbalanceOrg"]), "newbalanceOrig": float(r["newbalanceOrig"]),
                   "nameDest": r["nameDest"], "oldbalanceDest": float(r["oldbalanceDest"]), "newbalanceDest": float(r["newbalanceDest"]),
                   "isFraud": int(r["isFraud"]), "timestamp": datetime.now(timezone.utc).isoformat()}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
    ap.add_argument("--topic", default="transactions")
    ap.add_argument("--n", type=int, default=100_000, help="nb de transactions (0 = infini)")
    ap.add_argument("--rate", type=float, default=200, help="msg/s (0 = débit maximal)")
    ap.add_argument("--fraud-rate", type=float, default=0.01)
    ap.add_argument("--csv", help="fichier PaySim (PS_20174392719_1491204439457_log.csv)")
    ap.add_argument("--seed", type=int, default=42)
    a = ap.parse_args()
    random.seed(a.seed)

    prod = KafkaProducer(bootstrap_servers=a.bootstrap, acks="all", linger_ms=20,
                         value_serializer=lambda v: json.dumps(v).encode(), key_serializer=lambda k: k.encode())
    if a.csv:
        stream = from_paysim(a.csv)
    else:
        sim = Simulator(fraud_rate=a.fraud_rate)
        def gen():
            while True:
                yield from sim.next()
        stream = gen()

    sent = 0
    try:
        for tx in stream:
            prod.send(a.topic, key=tx["nameOrig"], value=tx)
            sent += 1
            if sent % 5000 == 0:
                print(f"[producer] {sent} transactions envoyées", flush=True)
            if a.n and sent >= a.n:
                break
            if a.rate:
                time.sleep(1.0 / a.rate)
    except KeyboardInterrupt:
        pass
    finally:
        prod.flush()
        print(f"[producer] terminé : {sent} transactions -> topic '{a.topic}'")


if __name__ == "__main__":
    sys.exit(main())
