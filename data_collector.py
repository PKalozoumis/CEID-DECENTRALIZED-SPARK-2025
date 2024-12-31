import requests
import schedule 
import time
from kafka import KafkaProducer
import json
from datetime import datetime
import argparse
import sys
import pymongo

API_KEY = None

with open("api_key.json", "r") as f:
    API_KEY = json.load(f)["key"]

STATION_INFORMATION_URL = "https://gbfs.lyft.com/gbfs/2.3/bkn/en/station_information.json"
STATION_STATUS_URL = "https://gbfs.lyft.com/gbfs/2.3/bkn/en/station_status.json"
WEATHER_URL = f"https://api.openweathermap.org/data/3.0/onecall?lat=40.730610&lon=-73.935242&exclude=minutely,hourly,daily&appid={API_KEY}"
mongo_client = pymongo.MongoClient("mongodb://localhost:27017/")

db=mongo_client["og_tables"]
weather_mongo=db["weather"]
info_mongo=db["info"]
status_mongo=db["status"]



weather_api_rate = 10 #Seconds
args = None
producer = KafkaProducer(bootstrap_servers="localhost:9092")

info_ttl = None
status_ttl = None

test_stations = []

max_status_time = {}

rounds = 0

#==========================================================================================================

def station_information():

    data = None

    test_stations.clear()
    temp_station_count = 0

    if args.test:
        with open("test/station_information.json", "r") as f:
            data = json.load(f)
    else:
        info = requests.get(STATION_INFORMATION_URL)

        if info.ok:
            data = info.json()

    if data is not None:
        for station in data["data"]["stations"]:

            if args.limit is not None and temp_station_count == args.limit:
                break

            new_data = {
                "timestamp": data["last_updated"],
                "station_id": station["station_id"],
                "station_name": station["name"],
                "capacity": station["capacity"],
                "lat": station["lat"],
                "lng": station["lon"]
            }

           
            send_message(new_data, "station_information")
            #info_mongo.insert_one(new_data)

            if args.limit is not None:

                test_stations.append(new_data["station_id"])

                temp_station_count += 1

                if temp_station_count == args.limit:
                    break

#==========================================================================================================

def station_status():
    
    global status_ttl
    global rounds
    data = None

    temp_station_count = 0

    if args.test:
        with open("test/station_status.json", "r") as f:
            data = json.load(f)
    else:
        info = requests.get(STATION_STATUS_URL)

        if info.ok:
            print("Refreshing station status...")
            data = info.json()

    if data is not None:
        if args.status_ttl is None and args.ttl is None:
            status_ttl=min(300, data["ttl"])

        for station in data["data"]["stations"]:

            if args.limit is not None:
                if station["station_id"] not in test_stations:
                    continue
                else:
                    temp_station_count += 1

                if temp_station_count == args.limit:
                    break

            new_data = {
                "timestamp": data["last_updated"] if rounds == 0 else station["last_reported"],
                "last_updated": data["last_updated"],
                "station_id": station["station_id"],
                "num_bikes_available": station.get("num_bikes_available", 0),
                "num_docks_available": station.get("num_docks_available", 0)
            }

            timestamp = int(new_data["timestamp"])

            if timestamp > max_status_time.get(new_data["station_id"], 0):
                print(f"New max timestamp for {new_data['station_id']}: {timestamp}")
                max_status_time[new_data["station_id"]] = timestamp

                send_message(new_data, "station_status")
                #status_mongo.insert_one(new_data)

    rounds += 1

#==========================================================================================================

def weather_info():

    data = None

    if args.test:
        with open("test/weather_info.json", "r") as f:
            data = json.load(f)
    else:
        info = requests.get(WEATHER_URL)

        if info.ok:
            data = info.json()

    if data is not None:
        new_data = {
            #"time": datetime.fromtimestamp(req_data["current"]["dt"]).strftime("%Y-%m-%d %H:%M:%S"),
            "timestamp": data["current"]["dt"],
            "temp": data["current"]["temp"],
            "clouds": data["current"]["clouds"],
            "wind_speed": data["current"]["wind_speed"],
        }

        send_message(new_data, "weather_info")
        #weather_mongo.insert_one(new_data)
    else:
        print("Error")

#==========================================================================================================

def send_message(data: dict, stream: str):
    print(f"To {stream}: {data}")
    producer.send(stream,json.dumps(data).encode("utf-8"))
    producer.flush()

#==========================================================================================================

if __name__ == "__main__":


    #Arguments (for testing purposes)
    parser = argparse.ArgumentParser(description="Kafka producer for the bike sharing analytics system", allow_abbrev=False)
    parser.add_argument("--test", action=argparse.BooleanOptionalAction, default=False)
    parser.add_argument("-ttl", type=int, action=argparse._StoreAction, default=None)
    parser.add_argument("-info-ttl", type=int, action=argparse._StoreAction, default=None)
    parser.add_argument("-status-ttl", type=int, action=argparse._StoreAction, default=None)
    parser.add_argument("-rounds", type=int, action=argparse._StoreAction, default=None)
    parser.add_argument("-limit", type=int, action=argparse._StoreAction, default=None)
    args = parser.parse_args()

    status_ttl = args.status_ttl if args.status_ttl is not None else args.ttl
    info_ttl = args.info_ttl if args.info_ttl is not None else args.ttl




    if info_ttl is None:
        info_ttl = 86400 #A day in seconds

    if args.test:
        station_status()
        station_information()
        weather_info()
    else:
        rounds = 0

        station_information()
        station_status()

        schedule.every(weather_api_rate).seconds.do(weather_info)
        schedule.every(status_ttl).seconds.do(station_status)
        schedule.every(info_ttl).seconds.do(station_information)

  
        
        try:
            while args.rounds is None or rounds < args.rounds:
                schedule.run_pending()
                time.sleep(1)
        except:
            print("Stopping...")
            
        finally:
            producer.flush()
            producer.close()