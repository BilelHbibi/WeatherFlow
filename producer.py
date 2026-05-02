import os
import requests
import json
import time
from kafka import KafkaProducer

API_KEY = "3c272e1bd3630c6a309e84af0024fd80"
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")

villes = [
    # Tunisie
    "Tunis", "Sfax", "Sousse", "Bizerte", "Gabes",
    # Afrique du Nord
    "Algiers", "Oran", "Casablanca", "Rabat", "Cairo", "Alexandria", "Tripoli",
    # Europe
    "Paris", "London", "Rome", "Madrid", "Berlin", "Amsterdam",
    # Moyen-Orient
    "Dubai", "Riyadh", "Beirut", "Istanbul",
]

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

def get_meteo(ville):
    url = f"http://api.openweathermap.org/data/2.5/weather?q={ville}&appid={API_KEY}&units=metric"
    response = requests.get(url)
    data = response.json()
    
    if data["cod"] != 200:
        return None
    
    return {
        "ville": data["name"],
        "pays": data["sys"]["country"],
        "temperature": data["main"]["temp"],
        "humidite": data["main"]["humidity"],
        "vent": data["wind"]["speed"],
        "description": data["weather"][0]["description"],
        "timestamp": time.strftime("%Y-%m-%d %H:%M:%S")
    }

print("🚀 Producer démarré — Envoi des données météo vers Kafka...\n")

while True:
    for ville in villes:
        meteo = get_meteo(ville)
        if meteo:
            producer.send('meteo', value=meteo)
            print(f"📤 Envoyé : {meteo['ville']} - {meteo['temperature']}°C - {meteo['description']}")
        time.sleep(1)
    print("⏳ Attente 30 secondes...\n")
    time.sleep(30)