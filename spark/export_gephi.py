#!/usr/bin/env python3
"""Partie 2 - Export MongoDB -> CSV importables dans Gephi (Fichier > Ouvrir / Import Spreadsheet)."""
import argparse, csv, os
from pymongo import MongoClient

ap = argparse.ArgumentParser()
ap.add_argument("--mongo", default=os.getenv("MONGO_URI", "mongodb://localhost:27017"))
ap.add_argument("--out", default="output/gephi")
ap.add_argument("--min-weight", type=int, default=1, help="nb min de transactions par arête")
a = ap.parse_args()
os.makedirs(a.out, exist_ok=True)
db = MongoClient(a.mongo).fraud

edges = list(db.edges.find({"n_tx": {"$gte": a.min_weight}}))
used = {e["source"] for e in edges} | {e["target"] for e in edges}
with open(f"{a.out}/nodes.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["Id", "Label", "kind", "in_degree", "out_degree", "total_sent", "total_received", "n_fraud_sent", "n_fraud_received"])
    for n in db.nodes.find():
        if n["_id"] in used:
            w.writerow([n["_id"], n["_id"], n["kind"], n["in_degree"], n["out_degree"], n["total_sent"], n["total_received"],
                        n["n_fraud_sent"], n["n_fraud_received"]])
with open(f"{a.out}/edges.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["Source", "Target", "Type", "Weight", "total_amount", "n_fraud", "fraud_ratio"])
    for e in edges:
        w.writerow([e["source"], e["target"], "Directed", e["n_tx"], e["total_amount"], e["n_fraud"], e["fraud_ratio"]])
print(f"Export : {len(used)} noeuds, {len(edges)} arêtes -> {a.out}/nodes.csv et edges.csv")
