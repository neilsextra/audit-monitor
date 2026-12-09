import re
import queue
import threading
import json
import time
from functools import reduce
import operator

from manager.monitor import Monitor
from manager.command import Command

class Snapshot:
    """Snapshots are point-in-time copies of all the Identity Manager Requests"""

    CHECKPOINT_COLUMN = "json:checkpoint"
    TOKENS_COLUMN = "json:tokens"
    INPROGRESS_ROW_KEY = "_"
    LOG_ROW_KEY = "-"

    FIELD_SEPARATOR = "-"
 
    def __init__(self, monitor, accessor, storage, register, command) -> None:
        """
        Instantiate the object - called from the 'container' 

        Parameters
        ----------
        self : object
            The 'self' owner object
        monitor : object
                The 'monitor' manages the logs and performance counters
        accessor : object
                 The 'accessor' the interface between the Identity Manager and the Audit Monitor
        storage : object
                 The 'storage' serializes the requests data to permanent storage within the datalake
         """
        
        self.monitor = monitor
        self.accessor = accessor
        self.storage = storage
        self.register = register
        self.command = command
          
    def set_logger(self, logger):
        """
        Set the FLASK logger 

        Parameters
        ----------
        self : object
            The 'self' owner object
        logger : object
            The logger object - manager fo log messages
        """
        self.logger = logger

    def set_request_row(self, request_id, creation_time):
        """
        Set a request row suiable for data lake ingestion

        Parameters
        ----------
        request_id : string
            The request's process idenitifiers
        creation_time : string  
            The request's details including the comments

        Return
        ------
            An unprocessed row row with the columns populated
        """
        return {
                "row_key": self.INPROGRESS_ROW_KEY,
                "cell": [ 
                    {
                        "column": {
                            "family": "text",
                            "qualifier": f"{creation_time}{Snapshot.FIELD_SEPARATOR}{request_id}",
                            "value": str(int(time.time()))
                        }
                    }     
                ]
            }

                
    def put_monitored(self, parameters:list, requests:object):
        """
        Parameters
        ----------
        parameters : list
                The snapshot parameters - datalake connection, identity manager connection and snapshot peformance parameters 
        requests : list
                An array of requests ready for processing
        """

        if len(requests) != 0:
            self.storage.bulk_put_row(parameters["datalake_url"], 
                        parameters["datalake_namespace"],
                        parameters["datalake_table_name"],
                        parameters["datalake_userid"],
                        parameters["datalake_password"],
                        requests)
            
    def processor(self, worker_id: int, parameters:list, credential:object, indexes:object, task_queue: queue.Queue):
        """
        Task to process all the messages on the queue

        Parameters
        ----------
        self : object
            The owner object
        parameters : list
            An list of name/value parameters
        credential : string
            The OAuth token (base64 encoded)
        indexes : list
            An list of fields with an a request to index
        task_queue : queue.Queue
            A FIFO queue that contains the unprocessed requests
        """
        
        def new_references(indexes):
            """
            Create the pointer indexes based on the fields defined in specific request details

            Parameters
            ----------
            indexes : object
                A list of indexes
            Return
            ------
                An index pointer structure - cleared
            """
            references = {}

            for index in indexes:
                references[index["index"]] = []

            return references

        def set_snapshot_cell(requestId, summary:object, history:object) -> object:
            """
            Parameters
            ----------
            summary : object
                The request's process
            history : object  
                The request's details including the comments

            Return
            ------
                An snapshot row with the columns populated
            """
            return {
                    "row_key": requestId,
                    "cell": [ 
                        {
                            "column": {
                                "family": "json",
                                "qualifier": "summary",
                                "value": json.dumps(summary, separators=(',', ':'))
                            }
                        },
                        {
                            "column": {
                                    "family": "json",
                                    "qualifier": "history",
                                    "value": json.dumps(history, separators=(',', ':'))
                            }
                        }      
                    ]
                }

        def set_index_cells(index:list, details:list) -> object:
            """
            Parameters
            ----------
            index : list
                The index definition
            details : object
                The detail's object

            Return
            ------
            row: object 
                only if the index field is present in the data
            """
            
            value = reduce(operator.getitem, index["field"].split("/"), details).strip().lower()

            return {
                    "row_key": value,
                    "cell": [ 
                        {
                            "column": {
                                "family": "text",
                                "qualifier": f"{details['creationTime']}{Snapshot.FIELD_SEPARATOR}{details['requestId']}",
                                "value": str(int(time.time()))
                            }
                        }    
                    ]
            } if value != None else None

        def add_snapshot(parameters:list, credential:str, process:list, summary:str, snapshots:list, processed:list, indexes:list):
            """
            Parameters
            ----------
            parameters : list
                 An list of name/value parameters   
            credential : list
                 The OAuth renewal token 
            process : list
                 The Request process (returned from identity manager)
            summary : list
                 The processes 
            indexes : list
                The index definition
            """

            request_details = self.accessor.get_request_details(parameters["identity_url"], 
                                                                parameters["identity_client"],
                                                                parameters["identity_secret"], 
                                                                credential, 
                                                                process['request_id'])
            history = json.loads(request_details["response"])     
            
            snapshots.append(set_snapshot_cell(process['request_id'], summary,  history))

            processed.append(process['column'])

            for index in indexes:

                column = set_index_cells(index,  processes[0])

                if column != None:  
                    references[index["index"]].append(column)

        def put_snapshot(parameters:list, snapshots:list, references: list) -> None:
            """
            Put (Write) a list of completed requests (summary and history) to the data lake

            Parameters
            ----------
            parameters : list
                The snapshot parameters - datalake connection, identity manager connection and snapshot peformance parameters
            snapshots : list
                The snapshot rows
            references : list
                The index entries
            """

            self.storage.bulk_put_row(parameters["datalake_url"], 
                    parameters["datalake_namespace"],
                    parameters["datalake_table_name"],
                    parameters["datalake_userid"],
                    parameters["datalake_password"],
                    snapshots
            )
           
            for reference in references.keys():  
 
                self.storage.bulk_put_row(parameters["datalake_url"], 
                    parameters["datalake_namespace"],
                    reference,
                    parameters["datalake_userid"],
                    parameters["datalake_password"],
                    references[reference]
            )

        def drop_requests(parameters:list, requests:list) -> None:
            """
            Drop the request from the persistent request queue

            Parameters
            ----------
            parameters : object
                The snapshot parameters - datalake connection, identity manager connection and snapshot peformance parameters
            requests : object  
                The request's queue to clear

            Return
            ------
                An snapshot row with the columns populated
            """

            for request in requests:
                column = request.split(":")
                
                _, status_code = self.storage.delete_cell(parameters["datalake_url"], 
                                parameters["datalake_userid"],
                                parameters["datalake_password"],                           
                                parameters["datalake_namespace"],
                                parameters["datalake_table_name"],
                                self.INPROGRESS_ROW_KEY,
                                column[0],
                                column[1])            

        """
        Nain processing begin here for each initiated task
        """                          
        self.monitor.message(f"[{worker_id}] worker - started processing...")

        snapshots = []
        processed = []
        skipped = []
        expired = []
        references = new_references(indexes)
 
        start_timer = 0
        counter = 0

        while True:    
            try:
                start_timer = time.perf_counter()
                
                request = task_queue.get(timeout=int(parameters["task_timeout"]))
            
                if (request == "close"):   
                    self.monitor.message(f"[{worker_id}] worker - close received...")
                    break

                process = json.loads(request)

                request_details = self.accessor.get_request(parameters["identity_url"], 
                                                    parameters["identity_client"],
                                                    parameters["identity_secret"], 
                                                    credential, 
                                                    process['request_id'])

                summary = json.loads(request_details["response"])

                processes = summary["processes"] if "processes" in summary else []

                if (len(processes) > 0 and "processStatus" in processes[0]):
                    self.monitor.message(f"[{worker_id}] processing - ({process['request_id']}) : {processes[0]["processStatus"]}")

                    add_snapshot(parameters, credential, process, processes[0], snapshots, processed, indexes)

                    if (processes[0]["processStatus"] in ["Completed", "Terminated"]):
                        request_details = self.accessor.get_request_details(parameters["identity_url"], 
                                                                            parameters["identity_client"],
                                                                            parameters["identity_secret"], 
                                                                            credential, 
                                                                            process['request_id'])
                        history = json.loads(request_details["response"])     
                        snapshots.append(set_snapshot_cell(process['request_id'], processes[0],  history))
                        processed.append(process['column'])

                        for index in indexes:
                            column = set_index_cells(index,  processes[0])

                            if column != None:  
                                references[index["index"]].append(column)
                                    
                        if (len(snapshots) >= parameters["batch_size"]):
                            self.logger.info(f"[{worker_id}] - {len(snapshots)} - storing")
                            
                            put_snapshot(parameters, snapshots, references)    
                            drop_requests(parameters, processed)   

                            snapshots.clear()  
                            processed.clear()                      

                            for index in references.keys():
                                references[index].clear()
                                
                        self.monitor.add_counter(Monitor.THROUGHPUT, len(json.dumps(snapshots, separators=(',', ':'))))
                        self.monitor.add_counter(Monitor.TIMES, (time.perf_counter() - start_timer) * 1000)

                    else: 
                        days_apart =  abs(int(time.time()) - int(process['creation_time'])) // 86400

                        if (days_apart > int(parameters["retain_period"])):
                            self.monitor.inc_counter(Monitor.EXPIRED)
                            self.monitor.message(f"[{worker_id}] expiring - ({process['request_id']}) : {parameters["retain_period"]} : {process['creation_time']} - {days_apart}")
                            expired.append(process['column'])
                            
                            if (len(expired) >= parameters["batch_size"]):
                                drop_requests(parameters, expired)
                                expired.clear()

                        else:
                            skipped.append(self.set_request_row(process['request_id'], process['creation_time']))
                            self.monitor.inc_counter(Monitor.SKIPPED)
                                   
                            if (len(skipped) >= parameters["batch_size"]):
                                self.put_monitored(parameters, skipped) 
                                drop_requests(parameters, skipped)
                                skipped.clear()

            except queue.Empty:
                continue
            
            except Exception as error:
                self.monitor.message(f"[Task] error {repr(error)}")
                self.monitor.inc(Monitor.EXCEPTIONS)
                return

        self.monitor.message(f"[{worker_id}] thread terminating...")
 
        if len(snapshots) > 0:
            self.logger.info(f"[{worker_id}] worker - {counter} - {len(snapshots)} - storing")
                 
            put_snapshot(parameters, snapshots, references)   
            drop_requests(parameters, processed)  

            self.monitor.add_counter(Monitor.THROUGHPUT, len(json.dumps(snapshots, separators=(',', ':'))))
            self.monitor.add_counter(Monitor.TIMES, (time.perf_counter() - start_timer) * 1000)           

        if (len(skipped) > 0):
             self.put_monitored(parameters, skipped) 
        
        if (len(expired) > 0):
              drop_requests(parameters, expired) 
        
        self.monitor.message(f"[{worker_id}] worker - thread terminated")

        task_queue.task_done()

    def task(self, logger,  monitor, parameters):            
        """
        Parameters
        ----------
        self : object
             The 'self' owner object
        logger : object
            The FLASK logger
        monitor : object
             The 'monitor' manages the logs and performance counters
        parameters : object
            The snapshot parameters - datalake connection, identity manager connection and snapshot peformance parameters
        """
        
        def process_config(config) -> object:
            """
            Parameters
            ----------
            config : object
                The configuration - contains the OAuth renewal token
            Return
            ------
                Configuration parameters
            """

            indexes = []

            for column in config:
                if column["col"] == "json:checkpoint":
                    column_values = json.loads(column["val"])            
                    checkpoint_time = column_values["time"]

                elif column["col"] == "json:control":
                    rest_service = json.loads(column["val"])
                    credential = {
                                "tokens" : rest_service["control"]["tokens"],
                                "urls": rest_service["control"]["urls"]
                            }
                elif column["col"] == "json:indexes":
                    indexes = json.loads(column["val"])

            return checkpoint_time, credential, indexes

        def get_requests(parameters:list, checkpoint_time:str) -> object:
            """
            Get all the requests greater than the creation time

            Parameters
            ----------
            parameters : list
                 The snapshot parameters - datalake connection, identity manager connection and snapshot peformance parameters
            creation_time : string  
                The request's details including the comments

            Return
            ------
                checkpoint_time: str
                    the new checkpoint time - next snapshot's execution commencement time
                request_count: int
                    the number of new requests
            """

            requests = []
            request_count = 0

            while True:  
                response = self.accessor.get_requests(parameters["identity_url"], 
                                                    parameters["identity_client"], 
                                                    parameters["identity_secret"], 
                                                    credential, 
                                                    0, 
                                                    parameters["page_size"], 
                                                    checkpoint_time)
               
                for request in response["requests"]:
                    requests.append(self.set_request_row(request['requestId'], request['creationTime']))                  
                    request_count += 1

                    checkpoint_time = request['creationTime']
            
                    self.monitor.inc_counter(Monitor.REQUESTS)

                self.monitor.message(f"[snapshot]:  ({response["status_code"]}) - {len(response["requests"])}") 

                self.put_monitored(parameters, requests) 
                
                if len(response["requests"]) != parameters["page_size"]:    
                    break; 
                else:
                    requests.clear()                           

            return request_count, checkpoint_time
    
        def queue_requests(parameters:list, task_queue:object):
            """
            Write the request id, etc to the task queue
            
            Parameters
            ----------
            request_id : string
                The request's process idenitifiers
            creation_time : string  
                The request's details including the comments

            Return
            ------
                An unprocessed row row with the columns populated
            """

            next = 0
            queue_length = 0
            batch_count = 0
        
            while True: 
                config, status_code = self.storage.get_columns(parameters["datalake_url"],  
                                                            parameters["datalake_userid"], 
                                                            parameters["datalake_password"], 
                                                            parameters["datalake_namespace"], 
                                                            parameters["datalake_table_name"],
                                                            self.INPROGRESS_ROW_KEY,
                                                            next,
                                                            int(parameters["scan_size"])) 

                for column in config:

                    parts = re.split(r'[:-]+', column["col"])
                    
                    days_apart =  abs(int(time.time()) - int(column["val"])) // 86400

                    if (days_apart == 0 or days_apart >= int(parameters["check_frequency"])):
                        task_queue.put(json.dumps({
                                "column": column["col"],
                                "family": parts[0],
                                "request_id": parts[2],
                                "creation_time": parts[1],
                                "review_time": column["val"]
                        }, separators=(',', ':')))
                    else:
                        self.monitor.message(f"[snapshot]: skipped - ({parts[2]}):{parts[1]} - {column["val"]}" +
                                             f" - {parameters["check_frequency"]}:{days_apart}")    
                        self.monitor.inc_counter(Monitor.SKIPPED)

                next += int(parameters["scan_size"])

                if (len(config) != int(parameters["scan_size"])):
                    print(f"len(config) : {len(config)} = {int(parameters["scan_size"])}")
                    break

            return next

        def set_log_record(snapshot_time:int, queued_requests: int, new_requests:int, checkpoint_time:int, time_taken:int):
            """
            Create and save a snapshot record

            Parameters
            ----------
            snapshot_time : int
                The snapshot time            
            queued_requests : int
                 The size of the request queue
            new_requests : int
                  The number of new of new requests
            checkpoint_time : int
                  The check point time
            time_taken : int
                  The time taken                     
            """ 
            history = []
            history.append(
            {
                "row_key": Snapshot.LOG_ROW_KEY,
                "cell": [ 
                    {
                        "column": {
                            "family": "json",
                            "qualifier": str(int(time.time())),
                            "value": json.dumps(
                                {
                                    "snapshot_time": snapshot_time,
                                    "queued_requests": queued_requests,
                                    "new_requests": new_requests,
                                    "checkpoint_time": checkpoint_time,
                                    "time_taken": time_taken
                                })
                        }
                    }    
                ]
            })

            return history
           
        try:
            started_on = int(time.time())
            task_queue = queue.Queue()
            threads = []

            num_worker_threads = parameters["threads"]

            config, status_code, _ = self.command.call(Command.Actions.GET_CONFIGURATION, parameters, [])

            if status_code not in [200, 201]:
                self.monitor.message(f"[execution] - unable to retrieve configuration from - '{parameters["datalake_namespace"]}':{parameters["datalake_table_name"]}")
                return

            checkpoint_time, credential, indexes = process_config(config)

            self.monitor.message(f'[execution] - threads={num_worker_threads} - checkpoint={checkpoint_time}')

            for worker in range(num_worker_threads):
                thread = threading.Thread(target=self.processor, args=(worker, parameters, credential, indexes, task_queue), daemon=True)
                thread.start()
                threads.append(thread)

            request_count, checkpoint_time = get_requests(parameters, checkpoint_time)
            queued_requests = queue_requests(parameters, task_queue)
 
            for worker in range(num_worker_threads):
                task_queue.put(f"close")
    
            for thread in threads:
                thread.join(timeout=int(parameters["task_timeout"]))

            self.register.checkpoint(parameters, checkpoint_time)
                
            self.monitor.message(f"[snapshot]: checkpoint written - {checkpoint_time}") 
              
            self.storage.bulk_put_row(
                            parameters["datalake_url"], 
                            parameters["datalake_namespace"], 
                            parameters["datalake_table_name"],   
                            parameters["datalake_userid"], 
                            parameters["datalake_password"], 
                            set_log_record(started_on, 
                                            queued_requests, 
                                            request_count,
                                            checkpoint_time, 
                                            int(time.time()) - started_on))
        except Exception as error:
            self.monitor.message(f"[Snaspshot] error {repr(error)}")

    def execute(self, parameters):
        """
        Begin the snapshot process

        Parameters
        ----------
        self : object
            The owner object
        parameters : object
            An array of name/value parameters
        """        
        thread = threading.Thread(target=self.task, args=(self.logger,  self.monitor, parameters), daemon=True)
        
        self.monitor.message(f"[execute]:  task thread: '{thread.name}'")
        thread.start()

        return { 
            "status_code" : 200, 
            "response": f"task: initiated - succesfully"
        }, 200
