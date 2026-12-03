#!/usr/bin/env python3
"""Partie 4 - Agent IA : explique les alertes de fraude (conseiller) et rédige l'email client.

LLM_PROVIDER = ollama (Llama 3 local, défaut) | openai (GPT-4o) | mock (gabarit sans LLM, pour tester)
"""
import argparse, hashlib, json, os, re
from pathlib import Path
import requests
from pymongo import MongoClient

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
PROVIDER = os.getenv("LLM_PROVIDER", "ollama").lower()
OLLAMA_URL = os.getenv("OLLAMA_URL", "http://localhost:11434")
OLLAMA_MODEL = os.getenv("OLLAMA_MODEL", "llama3")
OPENAI_MODEL = os.getenv("OPENAI_MODEL", "gpt-4o")
OUT_DIR = Path(os.getenv("OUT_DIR", "output/emails"))

FIRST = ["Camille", "Lucas", "Léa", "Hugo", "Inès", "Nathan", "Chloé", "Louis", "Sarah", "Yanis"]
LAST = ["Martin", "Bernard", "Dubois", "Thomas", "Robert", "Petit", "Durand", "Leroy", "Moreau", "Simon"]

SYSTEM = """Tu es un assistant de la banque spécialisé dans la lutte contre la fraude.
Tu réponds UNIQUEMENT par un objet JSON avec exactement trois clés : "explication_conseiller", "email_objet", "email_corps".
- explication_conseiller : 4 à 6 phrases en français clair, sans jargon de data science, qui expliquent au conseiller pourquoi
  l'opération est suspecte (appuie-toi uniquement sur les motifs fournis) et quelle action proposer.
- email_corps : email personnalisé au client (prénom fourni), ton rassurant et sécuritaire, vouvoiement. Rappelle l'opération
  (montant, type, date, destinataire masqué), demande de la VALIDER ou de la REFUSER depuis l'application mobile officielle,
  et de rappeler le numéro figurant au dos de sa carte s'il ne reconnaît pas l'opération.
Règles strictes : ne jamais inclure de lien cliquable, ne jamais demander de mot de passe, code, PIN ou numéro de carte,
ne jamais affirmer qu'il y a fraude avec certitude (parle d'« opération inhabituelle »), ne rien inventer hors des données fournies,
ne pas mentionner le modèle de machine learning ni la probabilité au client."""


def fake_customer(account):
    h = int(hashlib.sha256(account.encode()).hexdigest(), 16)
    return FIRST[h % 10], LAST[(h // 10) % 10]            # clients simulés (dataset synthétique)


def mask(acc):
    return acc[:2] + "****" + acc[-3:]


def build_reasons(a, dest):
    r = []
    if a.get("orig_drained") == 1 or a["newbalanceOrig"] == 0:
        r.append(f"le compte émetteur est quasiment vidé ({a['oldbalanceOrg']:.2f} -> {a['newbalanceOrig']:.2f})")
    if a["type"] in ("TRANSFER", "CASH_OUT"):
        r.append(f"le type d'opération ({a['type']}) est celui le plus utilisé dans les scénarios de fraude")
    if a.get("amount_z", 0) and abs(a["amount_z"]) > 2:
        r.append(f"montant très éloigné des habitudes du compte (écart de {a['amount_dev']:.2f}, z={a['amount_z']:.1f})")
    if a["oldbalanceOrg"] > 0 and a["amount"] / a["oldbalanceOrg"] > 0.9:
        r.append(f"l'opération représente {100 * a['amount'] / a['oldbalanceOrg']:.0f} % du solde disponible")
    if a.get("acct_tx_count", 1) == 0:
        r.append("compte sans historique de transactions connu")
    if a.get("errorBalanceDest", 0) > 0.01 * a["amount"] and a["type"] == "TRANSFER":
        r.append("incohérence entre le montant reçu et la variation du solde du destinataire")
    if dest:
        if dest.get("in_degree", 0) >= 10:
            r.append(f"le destinataire reçoit des fonds de {dest['in_degree']} comptes différents (profil de hub / compte mule)")
        if dest.get("n_fraud_received", 0) > 0:
            r.append(f"le destinataire a déjà reçu {dest['n_fraud_received']} opération(s) frauduleuse(s) connue(s)")
    return r or ["score de risque élevé du modèle sans motif dominant"]


def call_llm(messages, facts):
    if PROVIDER == "ollama":
        r = requests.post(f"{OLLAMA_URL}/api/chat", timeout=300, json={
            "model": OLLAMA_MODEL, "messages": messages, "stream": False, "format": "json", "options": {"temperature": 0.3}})
        r.raise_for_status()
        return r.json()["message"]["content"]
    if PROVIDER == "openai":
        r = requests.post("https://api.openai.com/v1/chat/completions", timeout=120,
                          headers={"Authorization": f"Bearer {os.environ['OPENAI_API_KEY']}"},
                          json={"model": OPENAI_MODEL, "messages": messages, "temperature": 0.3,
                                "response_format": {"type": "json_object"}})
        r.raise_for_status()
        return r.json()["choices"][0]["message"]["content"]
    return mock_answer(facts)


def mock_answer(f):
    return json.dumps({
        "explication_conseiller": f"L'opération {f['type']} de {f['montant']} EUR présente plusieurs signaux inhabituels : "
                                  + "; ".join(f["motifs_risque"]) + ". Nous recommandons de contacter le client avant de valider l'opération.",
        "email_objet": "Vérification d'une opération sur votre compte",
        "email_corps": f"Bonjour {f['prenom_client']},\n\nPar mesure de sécurité, nous avons détecté une opération inhabituelle : "
                       f"{f['type']} de {f['montant']} EUR le {f['date']} vers {f['destinataire_masque']}.\n\n"
                       "Merci de la valider ou de la refuser depuis votre application mobile officielle. Si vous ne la reconnaissez pas, "
                       "contactez-nous au numéro figurant au dos de votre carte. Nous ne vous demanderons jamais votre code ou mot de passe.\n\n"
                       "Cordialement,\nVotre service Sécurité"})


def parse_json(txt):
    try:
        return json.loads(txt)
    except json.JSONDecodeError:
        m = re.search(r"\{.*\}", txt, re.S)
        return json.loads(m.group(0))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=5)
    ap.add_argument("--tx-id")
    a = ap.parse_args()
    db = MongoClient(MONGO_URI).fraud
    q = {"_id": a.tx_id} if a.tx_id else {}
    alerts = list(db.fraud_alerts.find(q).sort("fraud_probability", -1).limit(a.limit))
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    for al in alerts:
        dest = db.nodes.find_one({"_id": al["nameDest"]})            # contexte réseau issu de la Partie 2
        first, last = fake_customer(al["nameOrig"])
        facts = {"prenom_client": first, "type": al["type"], "montant": f"{al['amount']:.2f}", "date": al["event_time"],
                 "destinataire_masque": mask(al["nameDest"]), "compte_masque": mask(al["nameOrig"]),
                 "score_risque": round(al["fraud_probability"], 3), "motifs_risque": build_reasons(al, dest)}
        msgs = [{"role": "system", "content": SYSTEM},
                {"role": "user", "content": "Voici l'alerte à traiter (JSON) :\n" + json.dumps(facts, ensure_ascii=False)}]
        try:
            out = parse_json(call_llm(msgs, facts))
            assert {"explication_conseiller", "email_objet", "email_corps"} <= out.keys()
        except Exception as e:                                         # LLM indisponible ou réponse invalide -> repli sûr
            print(f"[agent] LLM indisponible/invalide ({e}) -> gabarit de repli")
            out = json.loads(mock_answer(facts))
        doc = {"_id": al["_id"], "facts": facts, "provider": PROVIDER, **out}
        db.ai_responses.replace_one({"_id": doc["_id"]}, doc, upsert=True)
        (OUT_DIR / f"{al['_id']}.txt").write_text(
            f"=== ALERTE {al['_id']} (score {facts['score_risque']}) ===\nMotifs : " + "; ".join(facts["motifs_risque"]) +
            f"\n\n--- Explication conseiller ---\n{out['explication_conseiller']}\n\n--- Email client ---\nObjet : {out['email_objet']}\n\n{out['email_corps']}\n",
            encoding="utf-8")
        print(f"\n=== {al['_id']} | {al['type']} {al['amount']:.2f} | score {facts['score_risque']} ===")
        print("CONSEILLER :", out["explication_conseiller"])
        print("EMAIL      :", out["email_objet"], "\n", out["email_corps"])


if __name__ == "__main__":
    main()
