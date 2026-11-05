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
import logging
import configparser
from kafka.errors import KafkaError

config = configparser.ConfigParser()
config.read("config.ini")

args = None
producer = None
scheduler = BackgroundScheduler()

logger = logging.getLogger(f"bike_sharing_log")
handler = logging.FileHandler("bike_sharing.log")
formatter = logging.Formatter("%(asctime)s - %(levelname)s - %(message)s")
handler.setFormatter(formatter)
logger.addHandler(handler)
logger.setLevel(logging.DEBUG)
logger.propagate = False
disconnection_flag = False

#APIs
#-------------------------------------------------------

API_KEY = None

with open(config["Files"]["api_key_location"], "r") as f:
    API_KEY = json.load(f)["key"]

STATION_INFORMATION_URL = "https://gbfs.lyft.com/gbfs/2.3/bkn/en/station_information.json"
STATION_STATUS_URL = "https://gbfs.lyft.com/gbfs/2.3/bkn/en/station_status.json"
WEATHER_URL = f"https://api.openweathermap.org/data/3.0/onecall?lat=40.730610&lon=-73.935242&exclude=hourly,daily&appid={API_KEY}"

#Api rates
#-------------------------------------------------------
weather_api_rate = None
info_ttl = None #Rate for fetching data FROM THE STATIC INFO FILE
status_ttl = None
info_update_rate = None #Rate for UPDATING the static info file FROM THE API

DEFAULT_INFO_TTL = 3600 #1 hour
DEFAULT_WEATHER_TTL = 1200 #20 minutes
DEFAULT_INFO_UPDATE_RATE = 10800 #3 hours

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
start_time = None

#These let the main thread know that the respective task is running
info_running = False
status_running = False
weather_running = False

#How many times we called each API
sent_count = {
    "info": 0,
    "status": 0,
    "weather": 0,
    "update": 0
}

#For synchronization
info_data = None
info_updating = False

#Other threads cannot stop the application
#They must request shutdown from the main thread
request_shutdown = False

#==========================================================================================================

def create_producer():

    producer = None

    try:
        producer = KafkaProducer(
            bootstrap_servers=[f"{config['Kafka']['host']}:{config['Kafka']['port']}"],
            retries=5,  # Max 5 retries
            retry_backoff_ms=200  # Wait 200ms between retries
        )

        log_and_print(f"Connected to Kafka broker on {config['Kafka']['host']}:{config['Kafka']['port']} successfully")
        return producer
    except KafkaError as e:
        print(f"Failed to connect to Kafka broker on {config['Kafka']['host']}:{config['Kafka']['port']}")
        logger.error(f"Failed to connect to Kafka broker on {config['Kafka']['host']}:{config['Kafka']['port']}")
        sys.exit()

#==========================================================================================================

def info_msg(title: str, txt: str):
    print(f"{Fore.YELLOW}> {title}:{Style.RESET_ALL} {txt}")

#==========================================================================================================

def shutdown():
    print("\rStopping..." + 50*' ' + "\n\nTotal time: ", end='')
    logger.info(f"Shutting down with total time: {format_time(time.time() - start_time) if start_time is not None else 0}")
    logger.info(f"Final statistics: (info: {sent_count['info']} status: {sent_count['status']} weather: {sent_count['weather']} info_update: {sent_count['update']})")
    display_running_time()
    print()

    if not args.test:
        #Instruct spark to shutdown
        send_message({"message": "shutdown"},"shutdown")

    if scheduler.running:
        scheduler.shutdown()
    producer.flush()
    producer.close()

    logger.info("\n")

    sys.exit()

#==========================================================================================================

def request_api(api: str):

    data = None
    retries = 50 #Yes, it was necessary. Blame Cosmote
    global disconnection_flag
    global request_shutdown
    
    try:
        for i in range(retries):
            try:
                logger.info(f"Requesting API: {api}")

                if api == "info":
                    data = requests.get(STATION_INFORMATION_URL, timeout=10)
                elif api == "status":
                    data = requests.get(STATION_STATUS_URL, timeout=10)
                elif api == "weather":
                    data = requests.get(WEATHER_URL, timeout=10)

                for job in scheduler.get_jobs():
                    scheduler.resume_job(job.id)

                break

            except (requests.exceptions.ConnectionError, requests.exceptions.Timeout) as e:
                disconnection_flag = True
                #Pause all tasks
                for job in scheduler.get_jobs():
                    scheduler.pause_job(job.id)

                if i < retries:
                    msg = f"{'Connection' if isinstance(e, requests.exceptions.ConnectionError) else 'Timeout'} error. Retrying in 10 seconds..."  + 20*" "
                    print(msg)
                    logger.error(msg)
                else:
                    msg = "Reached the maximum amount of retries..." + 20*" "
                    print(msg)
                    logger.error(msg)
                    request_shutdown = True
                    return None
                
                time.sleep(10)

        if data is None:
            raise requests.exceptions.RequestException

        data.raise_for_status()
        return data
    
    except requests.exceptions.HTTPError:
        print(f"HTTP error occurred: {data.status_code} {data.reason}")
        logger.error(f"HTTP error occurred: {data.status_code} {data.reason}")
        request_shutdown = True
        return None

    except requests.exceptions.RequestException:
        print("Unknown error occurred")
        logger.error(f"Unknown error occurred")
        request_shutdown = True
        return None

#==========================================================================================================

#Periodically updates station_information data
#This data is static and is stored in the info_data variable, from which the station_information task pulls it
def update_info():
    global info_updating
    info_updating = True

    logger.info(f"Updating info dataset")

    sent_count["update"] += 1

    global info_data

    if args.test: #DEBUG: Load test dataset

        #Load test data if it hasn't already been loaded
        if test_data["info"] is None:
            with open(os.path.join(test_path, "station_information.json"), "r") as f:
                test_data["info"] = json.load(f)

        #Test dataset contains a list of info files
        #Each time we retrieve the next file from the list
        info_data = test_data["info"][test_index["info"]]
        test_index["info"] += 1

    else: #Get data directly from the API
        info = request_api("info")

        if info is None:
            return

        info_data = info.json()

    info_updating = False

#==========================================================================================================

def station_information():

    logger.info(f"Called station_information")

    global info_running
    global stop_test_execution

    if finished["info"]:
        return
    
    info_running = True
    sent_count["info"] += 1
    temp_station_count = 0  

    #Make sure data isn't currently being written when I read it
    waited = False
    while info_updating:
        if not waited:
            logger.info("Blocked station_information until static dataset finishes updating")
            waited = True
    
    if waited:
        logger.info("Resumed station_information")

    local_info_data = info_data

    if local_info_data is not None:
        for station in local_info_data["data"]["stations"]:

            #DEBUG: Ignore station if it's not in the set of test stations
            if args.stations is not None and station["station_id"] not in test_stations:
                continue

            #DEBUG: Stop after reading args.limit stations
            if args.limit is not None and temp_station_count == args.limit:
                break

            timestamp = current_timestamp + args.offset if not args.test else local_info_data["last_updated"]

            new_data = {
                "timestamp": timestamp,
                "station_id": station["station_id"],
                "station_name": station["name"],
                "capacity": station["capacity"]
            }
           
            send_message(new_data, "station_information")

            #DEBUG: If there are no predefined test stations (from an argument), add the current station to the test stations
            #You can only add up to args.limit test stations
            if args.stations is None and args.limit is not None:

                test_stations.append(new_data["station_id"])

                temp_station_count += 1

                if temp_station_count == args.limit:
                    break

    #DEBUG: Stop if we reached the end of our test dataset for station_information
    if test_data["info"] is not None and test_index["info"] >= len(test_data["info"]):

        finished["info"] = True
        info_msg("station_information", "Reached the end of test data")
        logger.info(f"Reached the end of test data for station_information")

        #Terminate execution if no other task is going to run soon
        if ((status_ttl > 2*info_ttl) or (finished["status"])) and ((weather_api_rate > 2*info_ttl) or (finished["weather"])):
            info_msg("station_information", "Terminated test execution")
            logger.info(f"Terminated test execution from station_information")
            stop_test_execution = True

    print()
    info_running = False

#==========================================================================================================

def station_status():

    logger.info(f"Called station_status")

    global status_ttl
    global rounds
    global stop_test_execution
    global status_running
    global disconnection_flag

    if finished["status"]:
        return
    
    status_running = True
    sent_count["status"] += 1
    data = None
    temp_station_count = 0

    if args.test: #DEBUG: Load test dataset

        #Load test dataset if it hasn't already been loaded
        if test_data["status"] is None:
            with open(os.path.join(test_path, "station_status.json"), "r") as f:
                test_data["status"] = json.load(f)

        #Test dataset contains a list of status files
        #Each time we retrieve the next file from the list
        data = test_data["status"][test_index["status"]]
        test_index["status"] += 1

    else: #Get data directly from the API
        status = request_api("status")
        if status is None:
            return
        info_msg("station_status", "Refreshing..." + 20*' ')
        data = status.json()

    if data is not None:

        #Set status ttl, if this is the first time calling the function
        if not args.test and args.st is None and args.t is None:
            status_ttl=min(300, data["ttl"])

        if not disconnection_flag:

            for station in data["data"]["stations"]:

                #DEBUG: Ignore station if it's not in the set of test stations
                if args.limit is not None or args.stations is not None:
                    if station["station_id"] not in test_stations:
                        continue
                    else:
                        temp_station_count += 1

                timestamp = current_timestamp + args.offset if not args.test else data["last_updated"]

                new_data = {
                    "timestamp": timestamp,
                    "station_id": station["station_id"],
                    "num_bikes_available": station.get("num_bikes_available", 0),
                    "num_docks_available": station.get("num_docks_available", 0)
                }

                send_message(new_data, "station_status")

                #DEBUG: Stop after reading args.limit stations
                if args.stations is None and temp_station_count == args.limit:
                    break
        
        #If we disconnected, we cancel the next API request
        #This is because we already got the data when we reconnected
        #And we don't know where the timeout happened within the minute
        #It's possible two API requests happen very close, and no data actually changes, so we just cancel the second one always
        else: 
            disconnection_flag = False
            logger.info(f"Cancelled send for station_status")

    #DEBUG: Stop if we reached the end of our test dataset for station_status
    if test_data["status"] is not None and test_index["status"] >= len(test_data["status"]):

        finished["status"] = True
        info_msg("station_status", "Reached the end of test data")
        logger.info(f"Reached the end of test data for station_status")

        #Terminate execution if no other task is going to run soon
        if ((info_ttl > 2*status_ttl) or (finished["info"])) and ((weather_api_rate > 2*status_ttl) or (finished["weather"])):
            info_msg("station_status", "Terminated test execution")
            logger.info(f"Terminated test execution from station_status")
            stop_test_execution = True

    rounds += 1
    print()
    status_running = False

#==========================================================================================================

def weather_info():

    logger.info(f"Called weather_info")

    global weather_running
    global stop_test_execution

    if finished["weather"]:
        return
    
    weather_running = True
    sent_count["weather"] += 1
    data = None
    
    if args.test:  #DEBUG: Load test dataset

        #Load test dataset if it hasn't already been loaded
        if test_data["weather"] is None:
            with open(os.path.join(test_path, "weather_info.json"), "r") as f:
                test_data["weather"] = json.load(f)

        #Test dataset contains a list of weather files
        #Each time we retrieve the next file from the list
        data = test_data["weather"][test_index["weather"]]
        test_index["weather"] += 1

    else: #Get data directly from the API
        weather = request_api("weather")
        if weather is None:
            return
        data = weather.json()

    if data is not None:

        timestamp = current_timestamp + args.offset if not args.test else data["current"]["dt"]

        new_data = {
            "timestamp": timestamp,
            "temp": data["current"]["temp"],
            "clouds": data["current"]["clouds"],
            "wind_speed": data["current"]["wind_speed"],
            "precipitation": data["minutely"][0]["precipitation"]
        }

        send_message(new_data, "weather_info")
    else:
        print("Error")

    #DEBUG: Stop if we reached the end of our test dataset for weather_info
    if test_data["weather"] is not None and test_index["weather"] >= len(test_data["weather"]):

        finished["weather"] = True
        info_msg("weather_info", "Reached the end of test data")
        logger.info(f"Reached the end of test data for weather_info")

        #Terminate execution if no other task is going to run soon
        if ((info_ttl > 2*weather_api_rate) or (finished["info"])) and ((status_ttl > 2*weather_api_rate) or (finished["status"])):
            info_msg("weather_info", "Terminated test execution")
            logger.info(f"Terminated test execution from weather_info")
            stop_test_execution = True

    print()
    weather_running = False

#==========================================================================================================

def send_message(data: dict, stream: str):

    def on_send_success(record_metadata):
        if not args.no_print:
            print(f"To {stream}: {data}")

    def on_send_error(excp):
        print(f"Send failed: {excp}")
        logger.error(f"Send failed: {excp}")

    future = producer.send(stream,json.dumps(data).encode("utf-8"))
    future.add_callback(on_send_success)
    future.add_errback(on_send_error)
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

            #Do not update timestamp if a job is currently running or about to run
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

def display_running_time():
    elapsed_time = time.time() - start_time if start_time is not None else 0
    formatted_time = format_time(elapsed_time) + f" (info: {sent_count['info']} status: {sent_count['status']} weather: {sent_count['weather']} info_update: {sent_count['update']})"

    print(f"{formatted_time}", end="\r", flush=True)

#==========================================================================================================

def seconds_to_date(seconds):
    now = datetime.now()
    future_time = now + timedelta(seconds=seconds)
    return future_time.strftime("%d/%m/%Y %H:%M:%S")

#==========================================================================================================

def log_and_print(msg):
    print(msg)
    logger.info(msg)

#==========================================================================================================
if __name__ == "__main__":

    #DEBUG: Arguments
    #------------------------------------------------------------------------------------
    parser = argparse.ArgumentParser(description="Kafka producer for the bike sharing analytics system", allow_abbrev=False)
    parser.add_argument("--test", action="store_true", default=False, help="Use a test dataset from JSON files")
    parser.add_argument("--status-only", action="store_true", default=False, help="Only call the status API")
    parser.add_argument("--info-only", action="store_true", default=False, help="Only call the info API")
    parser.add_argument("--weather-only", action="store_true", default=False, help="Only call the weather API")
    parser.add_argument("--no-print", action="store_true", default=False, help="Disable Kafka message printing")
    parser.add_argument("dir", nargs="?", type=str, action="store", default="test", help="Path to test dataset (directory of JSON files)")
    parser.add_argument("-t", type=int, action="store", default=None, help="General API rate for all three APIs")
    parser.add_argument("-it", type=int, action="store", default=None, help="Station Information API rate")
    parser.add_argument("-st", type=int, action="store", default=None, help="Station Status API rate")
    parser.add_argument("-wt", type=int, action="store", default=None, help="Weather API rate")
    parser.add_argument("-ut", type=int, action="store", default=None, help="Station Information static file update rate")
    parser.add_argument("-stop", type=int, action="store", default=None, help="Max seconds to run for")
    parser.add_argument("-rounds", type=int, action="store", default=None, help="Number of status update rounds before exiting")
    parser.add_argument("-limit", type=int, action="store", default=None, help="Number of stations to use from the dataset")
    parser.add_argument("-offset", type=int, action="store", default=0, help="Time offset for all timestamps in seconds")
    parser.add_argument("-stations", type=str, action="store", default=None, help="Path to a JSON list containing the station IDs to test")
    args = parser.parse_args()

    producer = create_producer()

    #DEBUG: Load test stations
    #------------------------------------------------------------------------------------

    if args.stations is not None:
        with open(args.stations, "r") as f:
            test_stations = json.load(f)

        print(f"Using stations {test_stations}")
        logger.info(f"Using test stations from {args.stations}: {test_stations}")

    #DEBUG: Determine test file
    #------------------------------------------------------------------------------------

    if args.test:
        logger.info("Test mode enabled")

        if not os.path.exists("tests"):
            os.makedirs("tests")

        test_path = os.path.join("tests", args.dir)
        
        if not os.path.exists(test_path):
            log_and_print(f"Test configuration tests/{args.dir} does not exist")
            sys.exit()

    #DEBUG: Determining API rates based on the parameters
    #------------------------------------------------------------------------------------

    #If in test mode, the API rate is exclusively specified in the file, and will be stored when each file is first opened
    if args.test:
        with open(os.path.join(test_path, "ttl.json"), "r") as f:
            ttl_json = json.load(f)
            status_ttl = ttl_json["status"]
            info_ttl = ttl_json["info"]
            weather_api_rate = ttl_json["weather"]
            info_update_rate = info_ttl

    else: #If exists, use task-specific ttl. Otherwise use generic ttl
        status_ttl = args.st if args.st is not None else args.t
        info_ttl = args.it if args.it is not None else args.t
        weather_api_rate = args.wt if args.wt is not None else args.t
        info_update_rate = args.ut if args.ut is not None else args.t

    #If still not set, use default ttl values

    if info_ttl is None:
        info_ttl = DEFAULT_INFO_TTL

    if weather_api_rate is None:
        weather_api_rate = DEFAULT_WEATHER_TTL

    if info_update_rate is None:
        info_update_rate = DEFAULT_INFO_UPDATE_RATE

    log_and_print(f"Set TTL values: (status_ttl={status_ttl}, info_ttl={info_ttl}, weather_api_rate={weather_api_rate}, info_update_rate={info_update_rate})")

    #Get the station_information static data
    #------------------------------------------------------------------------------------
    update_info()

    #DEBUG: Call only one API
    #------------------------------------------------------------------------------------
    if args.status_only:
        logger.info("Calling station_status only")
        station_status()
        sys.exit()
    elif args.info_only:
        logger.info("Calling station_information only")
        station_information()
        sys.exit()
    elif args.weather_only:
        logger.info("Calling weather_info only")
        weather_info()
        sys.exit()

    #Scheduling
    #------------------------------------------------------------------------------------
    if args.stop is not None:
        msg = f"Execution will stop in {format_time(args.stop)} ({seconds_to_date(args.stop)})"
        info_msg("INFO", msg+"\n")
        logger.debug(msg)

    weather_info()
    station_information()
    station_status()

    scheduler.add_job(update_info, "interval", seconds=info_update_rate)
    scheduler.add_job(weather_info, "interval", seconds=weather_api_rate)
    scheduler.add_job(station_information, "interval", seconds=info_ttl)
    scheduler.add_job(station_status, "interval", seconds=status_ttl)

    scheduler.start()
    start_time = time.time()

    try:
        while not request_shutdown:
            if args.test and stop_test_execution:
                break
            elif args.rounds is not None and rounds >= args.rounds:
                break

            display_running_time()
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
        shutdown()