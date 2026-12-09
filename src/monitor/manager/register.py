from manager.monitor import Monitor
from manager.storage import Storage
import json
import threading

class Register:
    def __init__(self, monitor, storage) -> None:
        """
        Instantiate the object - called from the 'container' 

        Parameters
        ----------
        self : object
            The 'self' owner object
        monitor : object
                The 'monitor' manages the logs and performance counters
        storage : object
                 The 'storage' serializes the requests data to permanent storage within the datalake
        """
        
        self.monitor = monitor
        self.storage = storage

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

    def checkpoint(self, parameters, time):
        """
        Write the checkpoint to the configuration record in the data lake table

        Parameters
        ----------
        self : object
            The owner object
        parameters : object
            An array of name/value parameters attached to the request
        time : int
            The checkpoint time to save
        """
        response = self.storage.put_row(parameters["datalake_url"],
                            parameters["datalake_namespace"],
                            parameters["datalake_table_name"],           
                            parameters["datalake_userid"],
                            parameters["datalake_password"],
                        "$", "json", "checkpoint", 
                    json.dumps({
                        'time': time
                    }))

        print(f"Checkpoint : {time} - {response.status_code}")
