import requests
import schedule 
import time
from kafka import KafkaProducer
import json
from datetime import datetime

API_KEY = None

with open("api_key.json", "r") as f:
    API_KEY = json.load(f)["key"]

STATION_INFORMATION_URL = "https://gbfs.lyft.com/gbfs/2.3/bkn/en/station_information.json"
STATION_STATUS_URL = "https://gbfs.lyft.com/gbfs/2.3/bkn/en/station_status.json"
WEATHER_URL = f"https://api.openweathermap.org/data/3.0/onecall?lat=40.730610&lon=-73.935242&exclude=minutely,hourly,daily&appid={API_KEY}"

producer = KafkaProducer(bootstrap_servers="localhost:9092")

#==========================================================================================================

def station_information():
    info = requests.get(STATION_INFORMATION_URL)

    if info.ok:
        req_data = info.json()
        for station in req_data["data"]["stations"]:

            new_data = {
                "station_id": station["station_id"],
                "capacity": station["capacity"],
                "lat": station["lat"],
                "lng": station["lon"]
            }

            send_message(None, new_data, "station_information")

#==========================================================================================================

def station_status():
    info = requests.get(STATION_STATUS_URL)
    ttl = None

    if info.ok:
        print("Refreshing station status...")
        req_data = info.json()

        ttl=min(300, req_data["ttl"])

        for station in req_data["data"]["stations"]:

            new_data = {
                "station_id": station["station_id"],
                "station_name":station["name"],
                "num_bikes_avaiable": station.get("num_bikes_available", 0),
                "num_docks_available": station.get("num_docks_available", 0)
            }

            send_message(None, new_data, "station_status")
        
    return ttl

#==========================================================================================================

def weather_info():
    info = requests.get(WEATHER_URL)

    if info.ok:
        req_data = info.json()

        with open("weather.json", "w") as f:
            json.dump(req_data, f, indent="\t")

        new_data = {
            #"time": datetime.fromtimestamp(req_data["current"]["dt"]).strftime("%Y-%m-%d %H:%M:%S"),
            "time": req_data["current"]["dt"],
            "temp": req_data["current"]["temp"],
            "clouds": req_data["current"]["clouds"],
            "wind_speed": req_data["current"]["wind_speed"],
        }

        print(new_data)

        send_message(None, new_data, "weather_info")
    else:
        print("Error")

    #producer.send("weather_info", json.dumps(new_data).encode("utf-8"))

#==========================================================================================================

def send_message(data: dict, stream: str):

    producer.send(stream,json.dumps(data).encode("utf-8"))

    producer.flush()
    

#==========================================================================================================

if __name__ == "__main__":

    weather_info()

    '''

    ttl=station_status()

    schedule.every(ttl).seconds.do(station_status)
    
    try:
        while True:
            schedule.run_pending()
            time.sleep(1)
    except:
        print("Stopping...")
        
    finally:
        producer.flush()
        producer.close()
    '''