import os
import json
import csv
from kafka import KafkaConsumer

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")

# Fichier de sauvegarde
CSV_FILE = "meteo_historique.csv"

# Créer le fichier CSV avec les headers si il n'existe pas
if not os.path.exists(CSV_FILE):
    with open(CSV_FILE, 'w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=[
            'ville', 'pays', 'temperature', 
            'humidite', 'vent', 'description', 'timestamp'
        ])
        writer.writeheader()

consumer = KafkaConsumer(
    'meteo',
    bootstrap_servers=KAFKA_BOOTSTRAP,
    value_deserializer=lambda v: json.loads(v.decode('utf-8')),
    auto_offset_reset='earliest'
)

print("💾 Sauvegarde des données météo en cours...\n")

count = 0
with open(CSV_FILE, 'a', newline='', encoding='utf-8') as f:
    writer = csv.DictWriter(f, fieldnames=[
        'ville', 'pays', 'temperature',
        'humidite', 'vent', 'description', 'timestamp'
    ])
    
    for message in consumer:
        meteo = message.value
        writer.writerow(meteo)
        f.flush()
        count += 1
        print(f"💾 Sauvegardé #{count} : {meteo['ville']} - {meteo['temperature']}°C")