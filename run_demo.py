import json
import time
from kafka import KafkaConsumer
from tabulate import tabulate
from datetime import datetime

consumer = KafkaConsumer(
    'raw-transactions',
    bootstrap_servers='localhost:9092',
    value_deserializer=lambda x: json.loads(x.decode('utf-8')),
    auto_offset_reset='latest',
    consumer_timeout_ms=1000
)

def score(tx):
    score = 0
    rules = []
    if tx.get('amount', 0) > 500:
        score += 35; rules.append('amount_velocity')
    if tx.get('is_international'):
        score += 30; rules.append('cross_border')
    if tx.get('merchant_category') in ['GAMBLING','CASH_ADVANCE','CRYPTOCURRENCY']:
        score += 25; rules.append('high_risk_mcc')
    hour = datetime.fromisoformat(tx['timestamp'].replace('Z','+00:00')).hour
    if hour < 5:
        score += 10; rules.append('off_hours')
    return score, rules

print("\n🔥 FinStream — Real-Time Anomaly Detection")
print("=" * 65)
print(f"{'Transaction':<15} {'Card':<12} {'Amount':>8} {'Score':>6} {'Risk':<10} Rules")
print("-" * 65)

processed = 0
try:
    while True:
        for msg in consumer:
            tx = msg.value
            s, rules = score(tx)
            risk = "🚨 HIGH" if s >= 70 else "⚠️  MED" if s >= 40 else "✅ LOW"
            if s >= 40:
                print(f"{tx['transaction_id'][:14]:<15} "
                      f"{tx['card_id']:<12} "
                      f"${tx['amount']:>7.2f} "
                      f"{s:>5}% "
                      f"{risk:<10} "
                      f"{', '.join(rules)}")
            processed += 1
            if processed % 100 == 0:
                print(f"\n  📊 Processed {processed} transactions...\n")
        time.sleep(1)
except KeyboardInterrupt:
    print(f"\n✅ Done. Processed {processed} transactions.")
