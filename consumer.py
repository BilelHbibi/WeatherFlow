from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    'meteo',
    bootstrap_servers='localhost:9092',
    value_deserializer=lambda v: json.loads(v.decode('utf-8')),
    auto_offset_reset='earliest'
)

print("👂 Consumer démarré — En attente des données météo...\n")

for message in consumer:
    meteo = message.value
    print(f"📥 Reçu : {meteo['ville']} ({meteo['pays']})")
    print(f"   🌡️  Température : {meteo['temperature']}°C")
    print(f"   💧 Humidité   : {meteo['humidite']}%")
    print(f"   💨 Vent       : {meteo['vent']} m/s")
    print(f"   ☁️  Ciel       : {meteo['description']}")
    print(f"   🕐 Timestamp  : {meteo['timestamp']}")
    print()