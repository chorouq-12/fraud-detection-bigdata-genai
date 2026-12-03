"""Tests unitaires (cf. cours 2.8) du simulateur de transactions : python3 -m unittest discover -s tests"""
import os, random, sys, types, unittest
sys.modules.setdefault("kafka", types.SimpleNamespace(KafkaProducer=object))   # pas besoin de Kafka pour tester
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "producer"))
import kafka_producer as kp

class TestSimulator(unittest.TestCase):
    def setUp(self):
        random.seed(0)
        sim = kp.Simulator(fraud_rate=0.02)
        self.tx = [t for _ in range(5000) for t in sim.next()]

    def test_schema(self):
        keys = {"tx_id", "step", "type", "amount", "nameOrig", "oldbalanceOrg", "newbalanceOrig", "nameDest",
                "oldbalanceDest", "newbalanceDest", "isFraud", "timestamp"}
        self.assertTrue(all(keys == set(t) for t in self.tx))

    def test_no_negative_values(self):
        self.assertTrue(all(t["amount"] > 0 and t["newbalanceOrig"] >= 0 for t in self.tx))

    def test_fraud_pattern_is_transfer_then_cashout(self):
        sim = kp.Simulator(fraud_rate=1.0)
        a, b = sim.next()
        self.assertEqual((a["type"], b["type"], a["isFraud"], b["isFraud"]), ("TRANSFER", "CASH_OUT", 1, 1))
        self.assertLessEqual(a["newbalanceOrig"], 0.1 * a["oldbalanceOrg"])   # compte victime (quasi) vidé : >= 90 % du solde
        self.assertEqual(a["nameDest"], b["nameOrig"])             # l'argent transite par la mule

if __name__ == "__main__":
    unittest.main()
