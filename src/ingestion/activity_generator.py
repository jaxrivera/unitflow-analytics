import json
import random
import uuid
from datetime import datetime
import os

def generate_activity():
    tenants = ['TENANT_ALPHA', 'TENANT_BETA', 'TENANT_GAMMA']
    activities = ['CHECK_IN', 'PAYMENT', 'RESERVATION', 'UPGRADE']
    
    return {
        "event_id": str(uuid.uuid4()),
        "tenant_id": random.choice(tenants),
        "activity_type": random.choice(activities),
        "amount": round(random.uniform(10.0, 500.0), 2),
        "metadata": {"source": "mobile_app", "region": "us-east-1"},
        "timestamp": datetime.now().isoformat()
    }

if __name__ == "__main__":
    os.makedirs('data/raw', exist_ok=True)
    # Write as JSON Lines (Standard for Spark/AWS Glue)
    with open('data/raw/activity_stream.json', 'w') as f:
        for _ in range(500):
            event = generate_activity()
            f.write(json.dumps(event) + '\n')
    print(f"📦 UnitFlow: 500 JSONL events collected in data/raw/")
