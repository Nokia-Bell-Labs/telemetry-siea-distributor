# Copyright 2026 Nokia  
# Licensed under the BSD 3-Clause License.  
# SPDX-License-Identifier: BSD-3-Clause  
  
'''  
@author: Joerg.Abendroth  
'''

# Telemetry Distributor - Description

The Telemetry Distributor is the core element of the Secure Information Event Acquisition (SIEA) pipeline. It receives the security indicators and ensures distribution.
The downstream component, the Telemetry SIEA instances are the connectors to the other systems. In Telemtry that is mainly the ADI,
but can also be direct connectors of risk tools or other installation-specific control tower systems.
The distributor works on high priority events first, than on the queue of lower priority indicators. 

The distributor does not need to change when new indicator types are added to the Secure Information Event Acquisition pipeline. 


# Full Telemetry Secure Information Event Acquisition Pipeline

```text 
  [KAFKA] --> +-------------------------+ --REST--> +-------------------------+
              | Telemetry-siea-aggregator |          | Telemetry-siea-distributor |
              +-------------------------+          +-------------------------+
                                                             |
                                                          [KAFKA]
                                                             v
                                            +==================================+
                                            ||   Telemetry-siea-siea instances  ||
                                            ||   +------------------------+   ||
                                            ||   | Telemetry-siea-siea      |   ||
                                            ||   +------------------------+   ||
                                            +==================================+
                                                ^                         |
                                                |                         v
                                             [REST]                    [REST]

                         +------------+
                         |   mydb     |<---- read/write ---- Telemetry-siea-distributor
                         |  database  |<---- read/write ---- Telemetry-siea-siea
                         +------------+
```

## Requirements

- Linux and Python 3
- Access to a Kafka broker and the destination REST services

From the project root, create a virtual environment and install dependencies:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```


## Run / Usage

First edit the [configuration] 

Do the [inital setup]

The telemetry aggregator can be started as python script or as a docker container. 
The start order of the pipeline components are:
1. Telemetry-siea-siea instances
2. Telemetry-siea-distributor
3. Telemetry-siea-aggregator

Once the telemety-siea-siea and telemety-siea-distributor services are running, you can start the distributor service by doing:
From the project root:

```bash
bash ./run_distributor.sh
```

The script runs `Main.py` using `cfg/distributor.cfg` and writes logs to `logs/distributor.log`. Stop the service with `Ctrl+C`.


## Configuration

Edit `cfg/distributor.cfg` for your environment, by replacing the sample values. In particular:
1. Set the database parameters 
2. Set the Kafka broker (`pServers`), 

###  Database
The distributor communicates with the telemetry siea by kafka and database. 


## Initial setup
From the project root:

```bash
mkdir -p logs
```



## Project status

This project was developed within the TELEMETRY EU project, see https://telemetry-project.eu/ for more information. 


## License

This project is under the BSD License, see License for details.
