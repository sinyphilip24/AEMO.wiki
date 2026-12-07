import json
import time
import random
from datetime import datetime, timezone, timedelta
from azure.eventhub import EventHubProducerClient, EventData

CONNECTION_STR = "<PASTE_YOUR_EVENTSTREAM_CONNECTION_STRING_HERE>"
EVENTHUB_NAME = "<PASTE_YOUR_ENTITY_NAME_HERE>"

producer = EventHubProducerClient.from_connection_string(
    conn_str=CONNECTION_STR,
    eventhub_name=EVENTHUB_NAME
)

regions = ["VIC1", "NSW1", "QLD1", "SA1", "TAS1"]
aest = timezone(timedelta(hours=10))

print("Streaming live AEMO telemetry ticks to Eventstream...")

try:
    for batch_num in range(1, 25):  # Runs for ~50 seconds (24 batches x 5 regions = 120 events)
        event_data_batch = producer.create_batch()
        tick_time = datetime.now(aest).strftime("%Y-%m-%d %H:%M:%S")
        
        for region in regions:
            # Base realistic NEM values
            base_demand = {"NSW1": 8200, "VIC1": 5400, "QLD1": 6800, "SA1": 1600, "TAS1": 1100}[region]
            rrp = round(random.uniform(45.0, 140.0), 2)
            demand = round(base_demand + random.uniform(-350, 450), 2)
            
            # Inject realistic production anomalies (~10% of events)
            anomaly_roll = random.random()
            if anomaly_roll < 0.04:
                rrp = round(random.uniform(350.0, 1200.0), 2)  # Price spike (> $300 threshold)
            elif anomaly_roll < 0.07:
                rrp = None  # Corrupt/missing telemetry
            elif anomaly_roll < 0.10:
                demand = -150.0  # Impossible negative demand sensor glitch
                
            payload = {
                "SETTLEMENTDATE": tick_time,
                "REGIONID": region,
                "RRP": rrp,
                "TOTALDEMAND": demand,
                "INTERCONNECTORFLOW": round(random.uniform(-400, 400), 2),
                "SOURCE_TYPE": "STREAM_TELEMETRY"
            }
            event_data_batch.add(EventData(json.dumps(payload)))
            
            # Inject an intentional duplicate event (simulating at-least-once delivery)
            if region == "VIC1" and batch_num % 5 == 0:
                event_data_batch.add(EventData(json.dumps(payload)))
                
        producer.send_batch(event_data_batch)
        print(f"Batch {batch_num} sent at {tick_time}")
        time.sleep(2)
finally:
    producer.close()
    print("Stream producer finished.")
