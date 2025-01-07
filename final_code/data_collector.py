import requests
import time
from kafka import KafkaProducer
import json
from datetime import datetime, timedelta
import argparse
import sys
import os
from colorama import Fore, Style
from apscheduler.schedulers.background import BackgroundScheduler
from threading import Lock

args = None
producer = KafkaProducer(bootstrap_servers=["localhost:9092"])
scheduler = BackgroundScheduler()

#APIs
#-------------------------------------------------------

API_KEY = None

with open("../api_key.json", "r") as f:
    API_KEY = json.load(f)["key"]

STATION_INFORMATION_URL = "https://gbfs.lyft.com/gbfs/2.3/bkn/en/station_information.json"
STATION_STATUS_URL = "https://gbfs.lyft.com/gbfs/2.3/bkn/en/station_status.json"
WEATHER_URL = f"https://api.openweathermap.org/data/3.0/onecall?lat=40.730610&lon=-73.935242&exclude=hourly,daily&appid={API_KEY}"

#Api rates
#-------------------------------------------------------
weather_api_rate = None
info_ttl = None
status_ttl = None

DEFAULT_INFO_TTL = 3600
DEFAULT_WEATHER_TTL = 600
UPDATE_RATE = 86400

#For reading test data from a file
#-------------------------------------------------------
test_path = None
test_data = {"status": None, "info": None, "weather": None}
test_index = {"status": 0, "info": 0, "weather": 0}
stop_test_execution = False #Test execution stops when one the APIs tries to read beyond its max index in the file
finished = {"status": False, "info": False, "weather": False}

#Other tests
#-------------------------------------------------------
rounds = 0
test_stations = []

#Helper
#-------------------------------------------------------

#Each API will use a global, agreed-upon timestamp when sending data to the topics
#We do not care about the real timestamp inside the data
#This timestamp is updated in the main thread
current_timestamp = int(datetime.now().timestamp())

#When we start the program
start_time = time.time()

#These let the main thread know that the respective task is running
info_running = False
status_running = False
weather_running = False

#How many times we called each API
sent_count = {
    "info": 0,
    "status": 0,
    "weather": 0
}

info_data = None
info_data_lock = Lock()

#==========================================================================================================

def info_msg(title: str, txt: str):
    print(f"{Fore.YELLOW}> {title}:{Style.RESET_ALL} {txt}")

#==========================================================================================================

#Periodically updates station_information data
#This data is static and is stored in a file, from which the station_information task pulls it
def update_info():

    global info_data

    if args.test: #TESTING: Load test dataset

        #Load test data if it hasn't already been loaded
        if test_data["info"] is None:
            with open(os.path.join(test_path, "station_information.json"), "r") as f:
                test_data["info"] = json.load(f)

        #Make sure data isn't currently being read when I write it
        with info_data_lock:
            #Test dataset contains a list of info files
            #Each time we retrieve the next file from the list
            info_data = test_data["info"][test_index["info"]]

        test_index["info"] += 1

    else: #Get data from the API
        info = requests.get(STATION_INFORMATION_URL)

        if info.ok:
            #Make sure data isn't currently being read when I write it
            with info_data_lock:
                info_data = info.json()

#==========================================================================================================

def station_information():
    #Maybe TODO: Filter out virtual stations (is_virtual_station = True)

    global info_running
    global stop_test_execution

    if finished["info"]:
        return
    
    info_running = True
    sent_count["info"] += 1
    temp_station_count = 0  

    #Make sure data isn't currently being written when I read it
    with info_data_lock:
        local_info_data = info_data

    if local_info_data is not None:
        for station in local_info_data["data"]["stations"]:

            #TESTING: Ignore station if it's not in the set of test stations
            if args.stations is not None and station["station_id"] not in test_stations:
                continue

            #TESTING: Stop after reading args.limit stations
            if args.limit is not None and temp_station_count == args.limit:
                break

            new_data = {
                "timestamp": current_timestamp + args.offset,
                "station_id": station["station_id"],
                "station_name": station["name"],
                "capacity": station["capacity"]
            }
           
            send_message(new_data, "station_information")

            #TESTING: If there are no predefined test stations (from an argument), add the current station to the test stations
            #You can only add up to args.limit test stations
            if args.stations is None and args.limit is not None:

                test_stations.append(new_data["station_id"])

                temp_station_count += 1

                if temp_station_count == args.limit:
                    break

    #TESTING: Stop if we reached the end of our test dataset for station_information
    if test_data["info"] is not None and test_index["info"] >= len(test_data["info"]):

        finished["info"] = True
        info_msg("station_information", "Reached the end of test data")

        #Terminate execution if no other task is going to run soon
        if ((status_ttl > 2*info_ttl) or (finished["status"])) and ((weather_api_rate > 2*info_ttl) or (finished["weather"])):
            info_msg("station_information", "Terminated test execution")
            stop_test_execution = True

    print()
    info_running = False

#==========================================================================================================

def station_status():

    global status_ttl
    global rounds
    global stop_test_execution
    global status_running

    if finished["status"]:
        return
    
    status_running = True
    sent_count["status"] += 1
    data = None
    temp_station_count = 0

    if args.test: #TESTING: Load test dataset

        #Load test dataset if it hasn't already been loaded
        if test_data["status"] is None:
            with open(os.path.join(test_path, "station_status.json"), "r") as f:
                test_data["status"] = json.load(f)

        #Test dataset contains a list of status files
        #Each time we retrieve the next file from the list
        data = test_data["status"][test_index["status"]]
        test_index["status"] += 1

    else: #Get data from the API
        info = requests.get(STATION_STATUS_URL)

        if info.ok:
            info_msg("station_status", "Refreshing..." + 20*' ')
            data = info.json()

    if data is not None:
        if not args.test and args.st is None and args.t is None:
            status_ttl=min(300, data["ttl"])

        for station in data["data"]["stations"]:

            #TESTING: Ignore station if it's not in the set of test stations
            if args.limit is not None or args.stations is not None:
                if station["station_id"] not in test_stations:
                    continue
                else:
                    temp_station_count += 1

            new_data = {
                "timestamp": current_timestamp + args.offset,
                "station_id": station["station_id"],
                "num_bikes_available": station.get("num_bikes_available", 0),
                "num_docks_available": station.get("num_docks_available", 0)
            }

            send_message(new_data, "station_status")

            #TESTING: Stop after reading args.limit stations
            if args.stations is None and temp_station_count == args.limit:
                break

    #TESTING: Stop if we reached the end of our test dataset for station_status
    if test_data["status"] is not None and test_index["status"] >= len(test_data["status"]):

        finished["status"] = True
        info_msg("station_status", "Reached the end of test data")

        #Terminate execution if no other task is going to run soon
        if ((info_ttl > 2*status_ttl) or (finished["info"])) and ((weather_api_rate > 2*status_ttl) or (finished["weather"])):
            info_msg("station_status", "Terminated test execution")
            stop_test_execution = True

    rounds += 1
    print()
    status_running = False

#==========================================================================================================

def weather_info():

    global weather_running
    global stop_test_execution

    if finished["weather"]:
        return
    
    weather_running = True
    sent_count["weather"] += 1
    data = None
    
    if args.test:  #TESTING: Load test dataset

        #Load test dataset if it hasn't already been loaded
        if test_data["weather"] is None:
            with open(os.path.join(test_path, "weather_info.json"), "r") as f:
                test_data["weather"] = json.load(f)

        #Test dataset contains a list of weather files
        #Each time we retrieve the next file from the list
        data = test_data["weather"][test_index["weather"]]
        test_index["weather"] += 1

    else: #Get data from the API
        info = requests.get(WEATHER_URL)

        if info.ok:
            data = info.json()

    if data is not None:
        new_data = {
            "timestamp": current_timestamp + args.offset,
            "temp": data["current"]["temp"],
            "clouds": data["current"]["clouds"],
            "wind_speed": data["current"]["wind_speed"],
            "precipitation": data["minutely"][0]["precipitation"]
        }

        send_message(new_data, "weather_info")
    else:
        print("Error")

    #TESTING: Stop if we reached the end of our test dataset for weather_info
    if test_data["weather"] is not None and test_index["weather"] >= len(test_data["weather"]):

        finished["weather"] = True
        info_msg("weather_info", "Reached the end of test data")

        #Terminate execution if no other task is going to run soon
        if ((info_ttl > 2*weather_api_rate) or (finished["info"])) and ((status_ttl > 2*weather_api_rate) or (finished["status"])):
            info_msg("weather_info", "Terminated test execution")
            stop_test_execution = True

    print()
    weather_running = False

#==========================================================================================================

def send_message(data: dict, stream: str):

    if not args.no_print:
        print(f"To {stream}: {data}")
    producer.send(stream,json.dumps(data).encode("utf-8"))
    producer.flush()

#==========================================================================================================

#Checks if a job is about to run or currently running
def job_running():
    jobs = scheduler.get_jobs()

    for job in jobs:
        next_run_time = job.next_run_time
        if next_run_time:
            current_time = datetime.now(next_run_time.tzinfo)
            time_diff = next_run_time - current_time
            if time_diff.total_seconds() <= 1 or status_running or info_running or weather_running:
                return True
            
    return False

#==========================================================================================================

#Update the timestamp that all topics will currently use
def update_current_timestamp():
    global current_timestamp

    jobs = scheduler.get_jobs()

    # Check if any job is about to run within 1 second
    for job in jobs:
        next_run_time = job.next_run_time
        if next_run_time:
            current_time = datetime.now(next_run_time.tzinfo)
            time_diff = next_run_time - current_time
            if time_diff.total_seconds() <= 1 or status_running or info_running or weather_running:
                continue
            else:
                current_timestamp = int(current_time.timestamp())

#==========================================================================================================

def format_time(seconds):
    days = seconds // (24 * 3600)
    hours = (seconds % (24 * 3600)) // 3600
    minutes = (seconds % 3600) // 60
    seconds = seconds % 60
    return f"{int(days)}d {int(hours):02d}:{int(minutes):02d}:{int(seconds):02d}"

#==========================================================================================================

def display_running_time(start_time):
    elapsed_time = time.time() - start_time
    formatted_time = format_time(elapsed_time) + f" (info: {sent_count['info']} status: {sent_count['status']} weather: {sent_count['weather']})"

    print(f"{formatted_time}", end="\r", flush=True)

#==========================================================================================================

def seconds_to_date(seconds):
    now = datetime.now()
    future_time = now + timedelta(seconds=seconds)
    return future_time.strftime("%d/%m/%Y %H:%M:%S")

#==========================================================================================================
if __name__ == "__main__":

    #TESTING: Arguments
    #------------------------------------------------------------------------------------
    parser = argparse.ArgumentParser(description="Kafka producer for the bike sharing analytics system", allow_abbrev=False)
    parser.add_argument("--test", action="store_true", default=False, help="Use a test dataset from JSON files")
    parser.add_argument("--status-only", action="store_true", default=False, help="Only call the status API")
    parser.add_argument("--info-only", action="store_true", default=False, help="Only call the info API")
    parser.add_argument("--weather-only", action="store_true", default=False, help="Do not print sent messages")
    parser.add_argument("--no-print", action="store_true", default=False, help="Only call the status API")
    parser.add_argument("dir", nargs="?", type=str, action="store", default="test", help="Path to test dataset (directory of JSON files)")
    parser.add_argument("-t", type=int, action="store", default=None, help="General API rate for all three APIs")
    parser.add_argument("-it", type=int, action="store", default=None, help="Station Information API rate")
    parser.add_argument("-st", type=int, action="store", default=None, help="Station Status API rate")
    parser.add_argument("-wt", type=int, action="store", default=None, help="Weather API rate")
    parser.add_argument("-stop", type=int, action="store", default=None, help="Max seconds to run for")
    parser.add_argument("-rounds", type=int, action="store", default=None, help="Number of status update rounds before exiting")
    parser.add_argument("-limit", type=int, action="store", default=None, help="Number of stations to use from the dataset")
    parser.add_argument("-offset", type=int, action="store", default=0, help="Time offset for each timestamp in seconds")
    parser.add_argument("-stations", type=str, action="store", default=None, help="Path to a JSON list containing the station IDs to test")
    args = parser.parse_args()

    #TESTING: Load test stations
    #------------------------------------------------------------------------------------

    if args.stations is not None:
        with open(args.stations, "r") as f:
            test_stations = json.load(f)

        print(f"Using stations {test_stations}")

    #TESTING: Determine test file
    #------------------------------------------------------------------------------------

    if args.test:
        if not os.path.exists("tests"):
            os.makedirs("tests")

        test_path = os.path.join("tests", args.dir)
        
        if not os.path.exists(test_path):
            print(f"Test configuration tests/{args.dir} does not exist")
            sys.exit()

    #TESTING: Determining API rates based on the parameters
    #------------------------------------------------------------------------------------

    #If in test mode, the API rate is exclusively specified in the file, and will be stored when each file is first opened
    if args.test:
        with open(os.path.join(test_path, "ttl.json"), "r") as f:
            ttl_json = json.load(f)
            status_ttl = ttl_json["status"]
            info_ttl = ttl_json["info"]
            weather_api_rate = ttl_json["weather"]

    else: #If exists, use task-specific ttl. Otherwise use generic ttl
        status_ttl = args.st if args.st is not None else args.t
        info_ttl = args.it if args.it is not None else args.t
        weather_api_rate = args.wt if args.wt is not None else args.t

    #If still not set, use default ttl values

    if info_ttl is None:
        info_ttl = DEFAULT_INFO_TTL

    if weather_api_rate is None:
        weather_api_rate = DEFAULT_WEATHER_TTL

    print(f"Set TTL values:\n\tstatus_ttl = {status_ttl}\n\tinfo_ttl={info_ttl}\n\tweather_api_rate={weather_api_rate}\n")

    #Get the station_information static data
    #------------------------------------------------------------------------------------
    update_info()

    #TESTING: Call only one API
    #------------------------------------------------------------------------------------
    if args.status_only:
        station_status()
        sys.exit()
    elif args.info_only:
        station_information()
        sys.exit()
    elif args.weather_only:
        weather_info()
        sys.exit()

    #Scheduling
    #------------------------------------------------------------------------------------
    if args.stop is not None:
        info_msg("INFO", f"Execution will stop in {format_time(args.stop)} ({seconds_to_date(args.stop)})\n")

    weather_info()
    station_information()
    station_status()

    scheduler.add_job(update_info, "interval", seconds=UPDATE_RATE)
    scheduler.add_job(weather_info, "interval", seconds=weather_api_rate)
    scheduler.add_job(station_information, "interval", seconds=info_ttl)
    scheduler.add_job(station_status, "interval", seconds=status_ttl)

    scheduler.start()
    
    try:
        while True:
            if args.test and stop_test_execution:
                break
            elif args.rounds is not None and rounds >= args.rounds:
                break

            display_running_time(start_time)
            update_current_timestamp()

            #Check if we reached max execution time
            #If a task is currently running, let is complete first before stopping
            if args.stop is not None and not job_running():
                if time.time() - start_time >= args.stop:
                    break

            time.sleep(1)

    except KeyboardInterrupt:
        pass
    finally:
        print("\rStopping..." + 50*' ' + "\n\nTotal time: ", end='')
        display_running_time(start_time)
        print()

        scheduler.shutdown()
        producer.flush()
        producer.close()