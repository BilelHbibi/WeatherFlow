import requests
import json
import time

API_KEY = "3c272e1bd3630c6a309e84af0024fd80"

villes = [
    "Tunis", "Sfax", "Sousse",
    "Algiers", "Casablanca", "Cairo",
    "Paris", "London", "Rome"
]

def get_meteo(ville):
    url = f"http://api.openweathermap.org/data/2.5/weather?q={ville}&appid={API_KEY}&units=metric"
    response = requests.get(url)
    data = response.json()
    
    if data["cod"] != 200:
        print(f"Erreur pour {ville}: {data['message']}")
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

# Test
print("🌍 Test de connexion API Météo\n")
for ville in villes:
    meteo = get_meteo(ville)
    if meteo:
        print(f"✅ {meteo['ville']} ({meteo['pays']}) - {meteo['temperature']}°C - {meteo['description']}")
    time.sleep(1)