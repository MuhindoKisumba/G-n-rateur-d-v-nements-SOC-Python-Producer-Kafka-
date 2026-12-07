from kafka import KafkaProducer
import json
import random
import time

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

countries = [
    {"country":"USA","lat":37.0902,"lon":-95.7129},
    {"country":"China","lat":35.8617,"lon":104.1954},
    {"country":"Russia","lat":61.5240,"lon":105.3188},
    {"country":"Brazil","lat":-14.2350,"lon":-51.9253},
    {"country":"DR Congo","lat":-4.0383,"lon":21.7587}
]

attacks = [
    "SSH Bruteforce",
    "SQL Injection",
    "VPN Suspicious",
    "TOR Traffic",
    "Malware Beacon"
]

while True:

    c = random.choice(countries)

    payload = {
        "country": c["country"],
        "lat": c["lat"],
        "lon": c["lon"],
        "attack": random.choice(attacks),
        "risk": round(random.uniform(0.5,1.0),2)
    }

    producer.send("soc_attacks", payload)

    print("[SENT]", payload)

    time.sleep(2)