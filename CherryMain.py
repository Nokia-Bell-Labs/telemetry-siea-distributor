# Copyright 2026 Nokia
# Licensed under the BSD 3-Clause License.
# SPDX-License-Identifier: BSD-3-Clause

'''
@author: Joerg.Abendroth
@author: norbert.goetze
'''


import string
import cherrypy
import os, os.path

from kafka import KafkaProducer
import json

from Classes.DistributorService import RESTfulEventHandler
from Utils.CommandLine import get_options

import sqlalchemy as alchemy
from sqlalchemy.dialects import mysql
from sqlalchemy import event as alchemy_event

import numpy as np
import time
from datetime import datetime, timedelta
import pandas as pd



def main():
    
    distributorOptions = get_options()
    #configHander = ConfigHandler() 
 
    
    #stopit.priority = 10
    #hangup.priority = 10
    
    #cherrypy.engine.subscribe('stop', stopit)
    #cherrypy.engine.signal_handler.set_handler('SIGHUP', hangup)

    conf = {
        '/': {
            'tools.sessions.on': False,
            'tools.staticdir.root': os.path.abspath(os.getcwd())
        },
        '/static': {
            'tools.staticdir.on': True,
            'tools.staticdir.dir': './public'
        },
        '/high-priority-event/': {
            'tools.response_headers.on': True,
            'tools.response_headers.headers': [('Content-Type', 'text/plain')],
        },

        '/medium-priority-event/': {
            'tools.response_headers.on': True,
            'tools.response_headers.headers': [('Content-Type', 'text/plain')],
        },
        
        '/low-priority-event/': {
            'tools.response_headers.on': True,
            'tools.response_headers.headers': [('Content-Type', 'text/plain')],
        },
        '/high-priority-express-event/': {
            'tools.response_headers.on': True,
            'tools.response_headers.headers': [('Content-Type', 'text/plain')],
        },

        '/medium-priority-express-event/': {
            'tools.response_headers.on': True,
            'tools.response_headers.headers': [('Content-Type', 'text/plain')],
        },
        
        '/low-priority-express-event/': {
            'tools.response_headers.on': True,
            'tools.response_headers.headers': [('Content-Type', 'text/plain')],
        },
                
        '/reset-distributor/': {
            'tools.response_headers.on': True,
            'tools.response_headers.headers': [('Content-Type', 'text/plain')],
        },
                
        '/reset-event/': {
            'tools.response_headers.on': True,
            'tools.response_headers.headers': [('Content-Type', 'text/plain')],
        },
        
        '/start-maintenance-event/': {
            'tools.response_headers.on': True,
            'tools.response_headers.headers': [('Content-Type', 'text/plain')],
        },
                
        '/end-maintenance-event/': {
            'tools.response_headers.on': True,
            'tools.response_headers.headers': [('Content-Type', 'text/plain')],
        },
            
        '/get-system-status/': {
            'tools.response_headers.on': True,
            'tools.response_headers.headers': [('Content-Type', 'text/plain')],
        },

    }
    
    cherrypy.config.update({'server.socket_port': 5000, 'server.socket_host' : '0.0.0.0'})
    
    cherrypy.tree.mount(RESTfulEventHandler(distributorOptions), config=conf)
    
    time.sleep(40) 
    
    if hasattr(cherrypy.engine, 'block'):
        # 3.1 syntax
        print('3.1 syntax')
        cherrypy.engine.start()
        cherrypy.engine.block()
    else:
        # 3.0 syntax
        print('3.0 syntax')
        cherrypy.server.quickstart()
        cherrypy.engine.start()
        

      


if __name__ == '__main__':
    main()