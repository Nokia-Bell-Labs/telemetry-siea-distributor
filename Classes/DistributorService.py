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

from Classes.ConfigHandler import ConfigHandler

from Utils.CommandLine import prepare_logging

import sqlalchemy as alchemy
from sqlalchemy.dialects import mysql
from sqlalchemy import event as alchemy_event

import numpy as np
import time
from datetime import datetime, timedelta
import pandas as pd

import subprocess





class RESTfulEventHandler():
    # receives events via REST and generates tasks for SIEA via Kafka
    def __init__(self, options):

        self.highPriorityList = []
        self.mediumPriorityList  = []
        self.lowPriorityList  = []
        
        self.highPriorityExpressList = []
        self.mediumPriorityExpressList  = []
        self.lowPriorityExpressList  = []
        
        self.options = options
        
        options_str = ['%20s: %s' % ('--' + key, value) for key, value in options.__dict__.items()]
        
        
        self.log = prepare_logging(self.options)
        
        self.log.info('Options:\n%s' % '\n'.join(options_str))
        self.error = False
        
        # just in case we are printing dataframes...
        pd.set_option('display.max_columns', None)
        pd.set_option('display.max_rows', None)
        pd.set_option('expand_frame_repr', False)
        
        print('printOptions = %s' % np.get_printoptions())
        
        self.buildSieaTable = True
        
        self.buildSieaBusyTable = True
        self.buildSieaExpressBusyTable = True
        
        self.sieaTableName = None
        self.sieaBusyTableName = None
        self.sieaExpressBusyTableName = None
        
        self.distributorActiveFlag = False
        
        #alchemy
        self.url_taskDB = None
        self.old_url = None  
        self.engine = None
        self.connection = None
        
        # MySQL column names
        self.START_TIME = 'start_time'
        self.UPDATE_TIME = 'update_time'
        self.BUSY_FLAG = 'busy_flag'
        self.SIEA_NAME = 'name'
        self.SIEA_TASK_ID = 'task_id'
        self.TASK_STATUS = 'task_status'
        self.CURRENT_STATE = 'current_state'
        self.PREVIOUS_STATE = 'previous_state'
        self.TASK_URGENCY = 'task_urgency'
        self.TASK = 'task'
        self.TOPIC = 'topic'
        self.MESSAGE = 'message'
        
        ##############################################################################################
        # MySQL values
        self.sieaName = None
        self.topic = None
        self.message = None
        self.sieaTaskId = None
        self.distributorTaskId = 0
        self.taskStatus = None
        self.currentState = None
        self.previousState = None
        self.urgency = None
        self.task = None
        ##############################################################################################
        
        # MySQL data types
        self.myDtypes = {}
        self.myDtypes[self.START_TIME] = mysql.DATETIME(fsp=0)
        self.myDtypes[self.UPDATE_TIME] = mysql.DATETIME(fsp=0)
        self.myDtypes[self.SIEA_NAME] = mysql.TEXT
        self.myDtypes[self.SIEA_TASK_ID]= mysql.TEXT
        self.myDtypes[self.TASK_STATUS] = mysql.TEXT
        self.myDtypes[self.CURRENT_STATE] = mysql.TEXT
        self.myDtypes[self.PREVIOUS_STATE] = mysql.TEXT
        self.myDtypes[self.TASK_URGENCY] = mysql.TEXT
        self.myDtypes[self.BUSY_FLAG] = mysql.TEXT
        self.myDtypes[self.TASK] = mysql.TEXT
        self.myDtypes[self.TOPIC] = mysql.TEXT
        self.myDtypes[self.MESSAGE] = mysql.TEXT
               
        self.cfg = ConfigHandler()
        distributorConfig = self.cfg.get_config_data(None,self.options.cfg)
        
        if not isinstance(distributorConfig, pd.DataFrame):
            self.log.warning('configHandler file not found')
            exit(1)
        else:
            for  key, value in self.cfg.myDict.items():
                newValue = self.cfg.get_config_field(distributorConfig,key,first=False, wholestring=True)
                if newValue != []:
                    self.cfg.myDict[key] = newValue
                else:
                    self.error = True
                    break
            if self.error:
                self.log.warning('configHandler parameter %s missing' % (key))
                exit(1)
            else:
                
                self.distributorName = self.options.name
                
                self.sieaTableName = self.cfg.myDict[self.cfg.sieaTableName][0]
                self.sieaExpressBusyTableName = self.cfg.myDict[self.cfg.sieaExpressBusyTableName][0]
                self.sieaBusyTableName = self.cfg.myDict[self.cfg.sieaBusyTableName][0]
                 
    
                try:
                    self.producer = KafkaProducer(
                                                 bootstrap_servers=self.cfg.myDict[self.cfg.pServers][0]
                                                 )
                    
                
                except Exception as ex:
                    self.log.warning('connection to Kafka unsuccessful')
                    exit(1)  
    
                self.notes = self.cfg.myDict[self.cfg.notes][0]     
                
                
                # python3.6
                self.url_taskDB = 'mysql://%s:%s@%s:%s/%s' % (
                                                             self.cfg.myDict[self.cfg.account][0],
                                                             self.cfg.myDict[self.cfg.PW][0],
                                                             self.cfg.myDict[self.cfg.hostName][0],
                                                             self.cfg.myDict[self.cfg.hostPort][0],
                                                             self.cfg.myDict[self.cfg.databaseName][0]
                                                             )
                    
                #print(self.url_taskDB)
                
                error = self.connectEngine(self.url_taskDB) 
                
                if error:
                    # python3.8
                    self.url_taskDB = 'mysql+mysqlconnector://%s:%s@%s:%s/%s' % (
                                                                 self.cfg.myDict[self.cfg.account][0],
                                                                 self.cfg.myDict[self.cfg.PW][0],
                                                                 self.cfg.myDict[self.cfg.hostName][0],
                                                                 self.cfg.myDict[self.cfg.hostPort][0],
                                                                 self.cfg.myDict[self.cfg.databaseName][0]
                                                                 )
                
                    error = self.connectEngine(self.url_taskDB) 
                
                if error:
                    #self.log.warning('Problem detected when connecting engine to %s!' % (self.url_taskDB))
                    self.log.warning('Problem detected when connecting engine to DB!')
                else:
                    #self.log.info('Successfully connected engine to %s!' % (self.url_taskDB))
                    self.log.info('Successfully connected engine to DB')
                
                #self.task = None 
                self.buildSieaTable = True
                self.buildSieaBusyTable = True
                self.store_status()
                self.store_siea_ready_indication(self.sieaBusyTableName)  
                self.store_siea_ready_indication(self.sieaExpressBusyTableName)  
        
        self.log.info('good configHandler file')
    
    
    def connectEngine(self, url):
        error = self.disposeEngine()
        try:    
            #self.log.info('%s: creating engine' % url)
            #self.log.info('creating engine')
            self.engine = alchemy.create_engine(url, echo=False)
            #self.log.info('%s: connecting engine' % url)
            #self.log.info('connecting engine')
            self.connection = self.engine.connect()
        except Exception as ex:
            error = True
            #self.log.warning('%s: connectEngine does not work: %s' % (url, ex)) 
            self.log.warning('connectEngine does not work: %s' % (ex)) 
            
        self.old_url = url
        return(error)
    
        
    def disposeEngine(self): 
        error = False
        try:
            if self.connection:
                #self.log.info('%s: closing connection' % self.old_url)
                #self.log.info('closing connection')
                self.connection.close()
                while not self.connection.closed:
                      #self.log.info('%s: connection still busy: waiting for closing...' % self.old_url)
                      self.log.info('connection still busy: waiting for closing...')
                      time.sleep(1)         
            else:
                #self.log.warning('%s: connection not defined' % self.old_url)
                self.log.warning('connection not defined')
            
            if self.engine:
                #self.log.info('%s: disposing engine' % self.old_url)
                #self.log.info('disposing engine')
                self.engine.dispose() 
            else:
                #self.log.warning('%s: engine not defined' % self.old_url)    
                self.log.warning('engine not defined')           
        except Exception as ex:
            error = True
            #self.log.warning('%s: disposeEngine does not work: %s' % (self.old_url, ex))
            self.log.warning('disposeEngine does not work: %s' % (ex))
        return(error)                
    

        
    def store_status(self):
        
        # Generate comma-separated list for text-conversion
        
        sieaData = [{
                     self.START_TIME:         time.strftime("%Y-%m-%d %H:%M:%S", time.localtime()),   
                     self.UPDATE_TIME:        time.strftime("%Y-%m-%d %H:%M:%S", time.localtime()),          
                     self.SIEA_NAME:         self.sieaName,
                     self.TOPIC:             self.topic,
                     self.MESSAGE:           self.message,
                     self.SIEA_TASK_ID:      self.sieaTaskId,
                     self.TASK_STATUS:       self.taskStatus,
                     self.CURRENT_STATE:     self.currentState,
                     self.PREVIOUS_STATE:    self.previousState,
                     self.TASK_URGENCY:      self.urgency,
                     },
                     ]
            
        sieaStatistics = pd.DataFrame(data=sieaData)
        #self.log.warning('t1')
        error = False
        try:            
            error = self.connectEngine(self.url_taskDB) 
            if error:
                #self.log.warning('t2')
                return(error)
            
            if not self.buildSieaTable:
                sieaStatistics.to_sql(name=self.sieaTableName, if_exists ='append', con=self.connection, index=False)
                #self.log.warning('t3')
            else:
                self.buildIndexedTable('idx', self.START_TIME,
                                        self.sieaTableName, 
                                        sieaStatistics, 
                                        self.connection) 
                self.buildSieaTable = False
                #self.log.warning('t4')  
            
        except Exception as ex:
            self.log.warning('Exception: %s' % ex)
            error = True
        
        return(error) 
    
    
    def store_siea_ready_indication(self, tableName):
        
        # Generate comma-separated list for text-conversion

        busyEntry = [{
                     self.START_TIME:     time.strftime("%Y-%m-%d %H:%M:%S", time.localtime()),   
                     self.UPDATE_TIME:    time.strftime("%Y-%m-%d %H:%M:%S", time.localtime()),
                     self.SIEA_NAME:      self.sieaName,        
                     self.BUSY_FLAG:      'OFF',
                     },
                     ]
            
        busyEntryDataFrame = pd.DataFrame(data=busyEntry)
        
        error = False
        try:            
            error = self.connectEngine(self.url_taskDB) 
            if error:
                return(error)
            
            buildTable = False
            if self.sieaBusyTableName == tableName:
                if self.buildSieaBusyTable:
                    buildTable = True
                    self.buildSieaBusyTable = False  
            elif self.sieaExpressBusyTableName == tableName: 
                if self.buildSieaExpressBusyTable:
                    buildTable = True
                    self.buildSieaExpressBusyTable = False  
            else:
                pass
                       
            if not buildTable:        
                busyEntryDataFrame.to_sql(name=tableName, if_exists ='append', con=self.connection, index=False)
            else:
                self.buildIndexedTable('idx', self.START_TIME,
                                        tableName, 
                                        busyEntryDataFrame, 
                                        self.connection) 
                
            
            
        except Exception as ex:
            self.log.warning('Exception: %s' % ex)
            error = True
        
        return(error) 

        
    def buildIndexedTable(self, primaryKey, index, tableName, tableDataFrame, connection):
        
        error = True
        try:
            tableDataFrame.to_sql(name=tableName, if_exists ='append', con=connection,  index=False, chunksize=1000, dtype=self.myDtypes)
        except Exception as ex:
            self.log.error('cannot write into table %s!: %s' % (tableName, ex))
            return(error)

        cmd = ''

        try:
            if primaryKey != None:
                cmd = 'alter table %s add column `%s` INT UNSIGNED PRIMARY KEY AUTO_INCREMENT;' % (tableName, primaryKey)
                connection.execute(cmd)
                error = False
        except Exception as ex:
            self.log.warning('setting primary key in table %s does not work!: %s' % (tableName, ex))  
            self.log.warning('unsuccessful execution of mySQL command: %s' % cmd)
            error = True
        
        try:
            if index != None:
                cmd = 'ALTER TABLE %s ADD INDEX `%s` (`%s` ASC);' % (tableName, index, index) 
                connection.execute(cmd)
                error = False
        except Exception as ex:
            self.log.warning('setting index in table %s does not work!: %s' % (tableName, ex))  
            self.log.warning('unsuccessful execution of mySQL command: %s' % cmd)
            error = True
 
        
        if error:
            self.log.info('indexed table %s FAILED.  Possibly indexes already exist' % (tableName))   
        else:
            self.log.info('indexed table %s successfully built' % (tableName))
            
        return(error)  
 
    
    def check_busy_flag(self, tableName):
        startTime = None
        updateTime = None
        flag = None

        try:  
            error = self.connectEngine(self.url_taskDB) 
            if error:
                return('error', 'error')         
            flagData  = pd.read_sql('select * from %s;' % tableName,  con=self.connection) 
            #print('Busy Table contains %s' % flagData)            
            lastRecord = flagData.index[-1]
            startTime = flagData.loc[lastRecord, self.START_TIME]
            updateTime = flagData.loc[lastRecord, self.UPDATE_TIME]
            flag = flagData.loc[lastRecord, self.BUSY_FLAG]
        except Exception as ex:
            self.log.warning('Exception: %s' % ex)
            self.log.warning('Problem detected when processing Busy Table %s!' % (tableName))
        
        #print('startTime = %s' % startTime)    
        #print('updateTime = %s' % updateTime)
        #print('flag = %s' % flag)
        return (updateTime, flag)
     
    
    @cherrypy.expose
    def index(self):
        return open('index.html')  
        
    @cherrypy.expose
    def high_priority_event(self):
        self.log.info('\n\n\nprocessing high priority event')
        h = cherrypy.request.headers
        cl = cherrypy.request.headers['Content-Length']
        #ct = cherrypy.request.headers['Content-Type']
        #print('received update data....%s, %s' % (cl, h))
        rawbody = cherrypy.request.body.read(int(cl))
        #stringContent = rawbody.decode("utf-8")
        #print('content of data = %s' % stringContent) 
        
        body = json.loads(rawbody)
        # do something with body
        self.log.info('high priority event received: %s' % body)        
        self.highPriorityList.append(body)
        # This is a web service.  Consider multiple concurrent requests to CherryPy
        self.task = self.highPriorityList.pop(0)

        #####################
        # just for debugging
        #####################
        
        self.log.info('high priorityTask %s = %s' % (body['aggregatorTaskId'], self.task))
        # check if body != task
        
        #####################

        #print('checking if SIEA can take over a high priority task')
        updateTime, flag = self.check_busy_flag(self.sieaBusyTableName)
        loopCount = 0
        #maxLoopCount = 100
        maxLoopCount = 20
        error = False
        while flag=='ON':
            time.sleep(1)
            self.log.info('the SIEA is still busy and cannot process now a new high priority task')
            loopCount = loopCount + 1
            if loopCount > maxLoopCount:
                error = True
                break
            updateTime, flag = self.check_busy_flag(self.sieaBusyTableName)
        if error:
            self.log.error('cannot push high priority task into Kafka because the target SIEA instance is still busy --> max loop count exceeded !')
            return 'the SIEA cannot take over high priority task into Kafka because the target SIEA instance is still busy --> exiting low priority task !'     
        else:
            #print('SIEA can take over a high priority task')
            pass
        ###

        self.taskStatus = 'unassigned'
        #self.taskStatus = 'assigned'
        #self.taskStatus = 'finalized'
        content = body['attachments']
        self.distributorTaskId = self.distributorTaskId + 1
        self.sieaTaskId = '%s-%s' % (self.distributorTaskId, body['aggregatorTaskId'])
        content['SieaTaskId'] = self.sieaTaskId
        content['topic'] = body['topic']
        content['serviceLevel'] = 'high'
        self.message = json.dumps(content)
        self.log.info('sending high priority message to SIEA --> %s' % self.message)
        
        self.store_status()
        self.store_siea_ready_indication(self.sieaBusyTableName)

        binMessage = self.message.encode("ascii")   
        response = self.producer.send('AnomalyReport', value=binMessage, partition=0)
        result = response.get(timeout=10)
        #print(result)      
        self.log.info('high priority task sent')  
    
        # check if siea took over task...
        updateTime, flag = self.check_busy_flag(self.sieaBusyTableName)
        loopCount = 0
        #maxLoopCount = 100
        maxLoopCount = 10
        error = False
        while flag=='OFF':
            time.sleep(1)
            self.log.info('still waiting for the SIEA to take over the high priority task')
            loopCount = loopCount + 1
            if loopCount > maxLoopCount:
                error = True
                break
            updateTime, flag = self.check_busy_flag(self.sieaBusyTableName)
        if error:
            self.log.info('the SIEA cannot take over the task --> exiting high priority task !')
            return 'the SIEA cannot take over the task --> exiting high priority task !' 

        self.log.info('high priority task accepted')  
        return 'high priority task assigned'
    
    
      
    @cherrypy.expose
    def medium_priority_event(self):
        self.log.info('\n\n\nprocessing medium priority event')
        h = cherrypy.request.headers
        cl = cherrypy.request.headers['Content-Length']
        #ct = cherrypy.request.headers['Content-Type']
        #print('received update data....%s, %s' % (cl, h))
        rawbody = cherrypy.request.body.read(int(cl))
        #stringContent = rawbody.decode("utf-8")
        #print('content of data = %s' % stringContent) 
        
        body = json.loads(rawbody)
        # do something with body
        self.log.info('medium priority event received: %s' % body)        
        self.mediumPriorityList.append(body)
        
        while len(self.highPriorityList) != 0:
            self.log.info('delaying medium priority task by 10 secs')
            time.sleep(10)      

        self.task = self.mediumPriorityList.pop(0)

        #####################
        # just for debugging
        #####################
        
        self.log.info('mediumPriority Task %s = %s' % (body['aggregatorTaskId'], self.task))
        # check if body != task
        
        #####################

        #print('checking if SIEA can take over a medium priority task')
        updateTime, flag = self.check_busy_flag(self.sieaBusyTableName)
        loopCount = 0
        #maxLoopCount = 100
        maxLoopCount = 20
        error = False
        while flag=='ON':
            time.sleep(1)
            self.log.info('the SIEA is still busy and cannot process now a new medium priority task')
            loopCount = loopCount + 1
            if loopCount > maxLoopCount:
                error = True
                break
            updateTime, flag = self.check_busy_flag(self.sieaBusyTableName)
        if error:
            self.log.error('cannot push medium priority task into Kafka because the target SIEA instance is still busy --> max loop count exceeded !')
            return 'the SIEA cannot take over medium priority task into Kafka because the target SIEA instance is still busy --> exiting low priority task !'     
        else:
            #print('SIEA can take over a medium priority task')
            pass
        ###
        
        self.taskStatus = 'unassigned'
        #self.taskStatus = 'assigned'
        #self.taskStatus = 'finalized'
        content = body['attachments']
        self.distributorTaskId = self.distributorTaskId + 1
        self.sieaTaskId = '%s-%s' % (self.distributorTaskId, body['aggregatorTaskId'])
        content['SieaTaskId'] = self.sieaTaskId
        content['topic'] = body['topic']
        content['serviceLevel'] = 'medium'
        self.message = json.dumps(content)
        self.log.info('sending medium priority message to SIEA --> %s' % self.message)
        
        self.store_status()
        self.store_siea_ready_indication(self.sieaBusyTableName)
        binMessage = self.message.encode("ascii")   
        response = self.producer.send('AnomalyReport', value=binMessage, partition=0)
        result = response.get(timeout=10)
        #print(result)  
            
        self.log.info('medium priority task sent')  
        
        # check if siea took over task...
        updateTime, flag = self.check_busy_flag(self.sieaBusyTableName)
        loopCount = 0
        #maxLoopCount = 100
        maxLoopCount = 10
        error = False
        while flag=='OFF':
            time.sleep(1)
            self.log.info('still waiting for the SIEA to take over the medium priority task')
            loopCount = loopCount + 1
            if loopCount > maxLoopCount:
                error = True
                break
            updateTime, flag = self.check_busy_flag(self.sieaBusyTableName)
        if error:
            self.log.info('the SIEA cannot take over the task --> exiting medium priority task !')
            return 'the SIEA cannot take over the task --> exiting medium priority task !' 

        self.log.info('medium priority task accepted')  
        return 'medium priority task assigned'
        
    
    @cherrypy.expose
    def low_priority_event(self):
        self.log.info('\n\n\nprocessing low priority event')
        h = cherrypy.request.headers
        cl = cherrypy.request.headers['Content-Length']
        #ct = cherrypy.request.headers['Content-Type']
        #print('received update data....%s, %s' % (cl, h))
        rawbody = cherrypy.request.body.read(int(cl))
        #stringContent = rawbody.decode("utf-8")
        #print('content of data = %s' % stringContent) 
        
        body = json.loads(rawbody)
        # do something with body
        self.log.info('low priority event received: %s' % body)        
        self.lowPriorityList.append(body)
        
        while len(self.highPriorityList) != 0 or len(self.mediumPriorityList) != 0:
            self.log.info('delaying low priority task by 10 secs')
            time.sleep(10)      

        self.task = self.lowPriorityList.pop(0)

        #####################
        # just for debugging
        #####################
        
        self.log.info('lowPriority Task %s = %s' % (body['aggregatorTaskId'], self.task))
        # check if body != task
        
        #####################

        #print('checking if SIEA can take over a low priority task')
        updateTime, flag = self.check_busy_flag(self.sieaBusyTableName)
        loopCount = 0
        #maxLoopCount = 100
        maxLoopCount = 20
        error = False
        while flag=='ON':
            time.sleep(1)
            self.log.info('the SIEA is still busy and cannot process now a new low priority task')
            loopCount = loopCount + 1
            if loopCount > maxLoopCount:
                error = True
                break
            updateTime, flag = self.check_busy_flag(self.sieaBusyTableName)
        if error:
            self.log.error('cannot push low priority task into Kafka because the target SIEA instance is still busy --> max loop count exceeded !')
            return 'the SIEA cannot take over low priority task into Kafka because the target SIEA instance is still busy --> exiting low priority task !'     
        else:
            #print('SIEA can take over a low priority task')
            pass
        ###
        
        self.taskStatus = 'unassigned'
        #self.taskStatus = 'assigned'
        #self.taskStatus = 'finalized'
        content = body['attachments']
        self.distributorTaskId = self.distributorTaskId + 1
        self.sieaTaskId = '%s-%s' % (self.distributorTaskId, body['aggregatorTaskId'])
        content['SieaTaskId'] = self.sieaTaskId
        content['topic'] = body['topic']
        content['serviceLevel'] = 'low'
        self.message = json.dumps(content)
        self.log.info('sending low priority message to SIEA --> %s' % self.message)
        
        self.store_status()
        self.store_siea_ready_indication(self.sieaBusyTableName)
        binMessage = self.message.encode("ascii")   
        response = self.producer.send('AnomalyReport', value=binMessage, partition=0)
        result = response.get(timeout=10)
        #print(result)  
            
        self.log.info('low priority task sent')  
        
        # check if siea took over task...
        updateTime, flag = self.check_busy_flag(self.sieaBusyTableName)
        loopCount = 0
        #maxLoopCount = 100
        maxLoopCount = 10
        error = False
        while flag=='OFF':
            time.sleep(1)
            self.log.info('still waiting for the SIEA to take over the low priority task')
            loopCount = loopCount + 1
            if loopCount > maxLoopCount:
                error = True
                break
            updateTime, flag = self.check_busy_flag(self.sieaBusyTableName)
        if error:
            self.log.info('the SIEA cannot take over the task --> exiting low priority task !')
            return 'the SIEA cannot take over the task --> exiting low priority task !' 

        self.log.info('low priority task accepted')  
        return 'low priority task assigned'
  
    @cherrypy.expose
    def high_priority_express_event(self):
        self.log.info('\n\n\nprocessing high priority express event')
        h = cherrypy.request.headers
        cl = cherrypy.request.headers['Content-Length']
        #ct = cherrypy.request.headers['Content-Type']
        #print('received update data....%s, %s' % (cl, h))
        rawbody = cherrypy.request.body.read(int(cl))
        #stringContent = rawbody.decode("utf-8")
        #print('content of data = %s' % stringContent) 
        
        body = json.loads(rawbody)
        # do something with body
        self.log.info('high priority express event received: %s' % body)        
        self.highPriorityExpressList.append(body)
        # This is a web service.  Consider multiple concurrent requests to CherryPy
        self.task = self.highPriorityExpressList.pop(0)

        #####################
        # just for debugging
        #####################
        
        self.log.info('highPriorityExpress Task %s = %s' % (body['aggregatorTaskId'], self.task))
        # check if body != task
        
        #####################

        #print('checking if SIEA can take over a high priority express task')
        updateTime, flag = self.check_busy_flag(self.sieaExpressBusyTableName)
        loopCount = 0
        #maxLoopCount = 100
        maxLoopCount = 20
        error = False
        while flag=='ON':
            time.sleep(1)
            self.log.info('the SIEA is still busy and cannot process now a new high priority express task')
            loopCount = loopCount + 1
            if loopCount > maxLoopCount:
                error = True
                break
            updateTime, flag = self.check_busy_flag(self.sieaExpressBusyTableName)
        if error:
            self.log.error('cannot push high priority express task into Kafka because the target SIEA instance is still busy --> max loop count exceeded !')
            return 'the SIEA cannot take over high priority express task into Kafka because the target SIEA instance is still busy --> exiting low priority task !'     
        else:
            #print('SIEA can take over a high priority express task')
            pass
        ###

        self.taskStatus = 'unassigned'
        #self.taskStatus = 'assigned'
        #self.taskStatus = 'finalized'
        content = body['attachments']
        self.distributorTaskId = self.distributorTaskId + 1
        self.sieaTaskId = '%s-%s' % (self.distributorTaskId, body['aggregatorTaskId'])
        content['SieaTaskId'] = self.sieaTaskId
        content['topic'] = body['topic']
        content['serviceLevel'] = 'high'
        self.message = json.dumps(content)
        self.log.info('sending high priority express message to SIEA --> %s' % self.message)
        
        self.store_status()
        self.store_siea_ready_indication(self.sieaExpressBusyTableName)

        binMessage = self.message.encode("ascii")   
        response = self.producer.send('AnomalyExpressReport', value=binMessage, partition=0)
        result = response.get(timeout=10)
        #print(result)      
        self.log.info('high priority express task sent')  
    
        # check if siea took over task...
        updateTime, flag = self.check_busy_flag(self.sieaExpressBusyTableName)
        loopCount = 0
        #maxLoopCount = 100
        maxLoopCount = 10
        error = False
        while flag=='OFF':
            time.sleep(1)
            self.log.info('still waiting for the SIEA to take over the high priority express task')
            loopCount = loopCount + 1
            if loopCount > maxLoopCount:
                error = True
                break
            updateTime, flag = self.check_busy_flag(self.sieaExpressBusyTableName)
        if error:
            self.log.info('the SIEA cannot take over the task --> exiting high priority express task !')
            return 'the SIEA cannot take over the task --> exiting high priority express task !' 

        self.log.info('high priority express task accepted')  
        return 'high priority express task assigned'
    
    
      
    @cherrypy.expose
    def medium_priority_express_event(self):
        self.log.info('\n\n\nprocessing medium priority express event')
        h = cherrypy.request.headers
        cl = cherrypy.request.headers['Content-Length']
        #ct = cherrypy.request.headers['Content-Type']
        #print('received update data....%s, %s' % (cl, h))
        rawbody = cherrypy.request.body.read(int(cl))
        #stringContent = rawbody.decode("utf-8")
        #print('content of data = %s' % stringContent) 
        
        body = json.loads(rawbody)
        # do something with body
        self.log.info('medium priority express event received: %s' % body)        
        self.mediumPriorityExpressList.append(body)
        
        while len(self.highPriorityExpressList) != 0:
            self.log.info('delaying medium priority express task by 10 secs')
            time.sleep(10)      

        self.task = self.mediumPriorityExpressList.pop(0)

        #####################
        # just for debugging
        #####################
        
        self.log.info('mediumPriorityExpress Task %s = %s' % (body['aggregatorTaskId'], self.task))
        # check if body != task
        
        #####################

        #print('checking if SIEA can take over a medium priority express task')
        updateTime, flag = self.check_busy_flag(self.sieaExpressBusyTableName)
        loopCount = 0
        #maxLoopCount = 100
        maxLoopCount = 20
        error = False
        while flag=='ON':
            time.sleep(1)
            self.log.info('the SIEA is still busy and cannot process now a new medium priority express task')
            loopCount = loopCount + 1
            if loopCount > maxLoopCount:
                error = True
                break
            updateTime, flag = self.check_busy_flag(self.sieaExpressBusyTableName)
        if error:
            self.log.error('cannot push medium priority express task into Kafka because the target SIEA instance is still busy --> max loop count exceeded !')
            return 'the SIEA cannot take over medium priority express task into Kafka because the target SIEA instance is still busy --> exiting low priority task !'     
        else:
            #print('SIEA can take over a medium priority express task')
            pass
        ###
        
        self.taskStatus = 'unassigned'
        #self.taskStatus = 'assigned'
        #self.taskStatus = 'finalized'
        content = body['attachments']
        self.distributorTaskId = self.distributorTaskId + 1
        self.sieaTaskId = '%s-%s' % (self.distributorTaskId, body['aggregatorTaskId'])
        content['SieaTaskId'] = self.sieaTaskId
        content['topic'] = body['topic']
        content['serviceLevel'] = 'medium'
        self.message = json.dumps(content)
        self.log.info('sending medium priority express message to SIEA --> %s' % self.message)
        
        self.store_status()
        self.store_siea_ready_indication(self.sieaExpressBusyTableName)
        binMessage = self.message.encode("ascii")   
        response = self.producer.send('AnomalyExpressReport', value=binMessage, partition=0)
        result = response.get(timeout=10)
        #print(result)  
            
        self.log.info('medium priority express task sent')  
        
        # check if siea took over task...
        updateTime, flag = self.check_busy_flag(self.sieaExpressBusyTableName)
        loopCount = 0
        #maxLoopCount = 100
        maxLoopCount = 10
        error = False
        while flag=='OFF':
            time.sleep(1)
            self.log.info('still waiting for the SIEA to take over the medium priority express task')
            loopCount = loopCount + 1
            if loopCount > maxLoopCount:
                error = True
                break
            updateTime, flag = self.check_busy_flag(self.sieaExpressBusyTableName)
        if error:
            self.log.info('the SIEA cannot take over the task --> exiting medium priority express task !')
            return 'the SIEA cannot take over the task --> exiting medium priority express task !' 

        self.log.info('medium priority express task accepted')  
        return 'medium priority express task assigned'
        
    
    @cherrypy.expose
    def low_priority_express_event(self):
        self.log.info('\n\n\nprocessing low priority express event')
        h = cherrypy.request.headers
        cl = cherrypy.request.headers['Content-Length']
        #ct = cherrypy.request.headers['Content-Type']
        #print('received update data....%s, %s' % (cl, h))
        rawbody = cherrypy.request.body.read(int(cl))
        #stringContent = rawbody.decode("utf-8")
        #print('content of data = %s' % stringContent) 
        
        body = json.loads(rawbody)
        # do something with body
        self.log.info('low priority express event received: %s' % body)        
        self.lowPriorityExpressList.append(body)
        
        while len(self.highPriorityExpressList) != 0 or len(self.mediumPriorityExpressList) != 0:
            self.log.info('delaying low priority express task by 10 secs')
            time.sleep(10)      

        self.task = self.lowPriorityExpressList.pop(0)

        #####################
        # just for debugging
        #####################
        
        self.log.info('lowPriorityExpress Task %s = %s' % (body['aggregatorTaskId'], self.task))
        # check if body != task
        
        #####################

        #print('checking if SIEA can take over a low priority express task')
        updateTime, flag = self.check_busy_flag(self.sieaExpressBusyTableName)
        loopCount = 0
        #maxLoopCount = 100
        maxLoopCount = 20
        error = False
        while flag=='ON':
            time.sleep(1)
            self.log.info('the SIEA is still busy and cannot process now a new low priority express task')
            loopCount = loopCount + 1
            if loopCount > maxLoopCount:
                error = True
                break
            updateTime, flag = self.check_busy_flag(self.sieaExpressBusyTableName)
        if error:
            self.log.error('cannot push low priority express task into Kafka because the target SIEA instance is still busy --> max loop count exceeded !')
            return 'the SIEA cannot take over low priority express task into Kafka because the target SIEA instance is still busy --> exiting low priority task !'     
        else:
            #print('SIEA can take over a low priority express task')
            pass
        ###
        
        self.taskStatus = 'unassigned'
        #self.taskStatus = 'assigned'
        #self.taskStatus = 'finalized'
        content = body['attachments']
        self.distributorTaskId = self.distributorTaskId + 1
        self.sieaTaskId = '%s-%s' % (self.distributorTaskId, body['aggregatorTaskId'])
        content['SieaTaskId'] = self.sieaTaskId
        content['topic'] = body['topic']
        content['serviceLevel'] = 'low'
        self.message = json.dumps(content)
        self.log.info('sending low priority express message to SIEA --> %s' % self.message)
        
        self.store_status()
        self.store_siea_ready_indication(self.sieaExpressBusyTableName)
        binMessage = self.message.encode("ascii")   
        response = self.producer.send('AnomalyExpressReport', value=binMessage, partition=0)
        result = response.get(timeout=10)
        #print(result)  
            
        self.log.info('low priority express task sent')  
        
        # check if siea took over task...
        updateTime, flag = self.check_busy_flag(self.sieaExpressBusyTableName)
        loopCount = 0
        #maxLoopCount = 100
        maxLoopCount = 10
        error = False
        while flag=='OFF':
            time.sleep(1)
            self.log.info('still waiting for the SIEA to take over the low priority express task')
            loopCount = loopCount + 1
            if loopCount > maxLoopCount:
                error = True
                break
            updateTime, flag = self.check_busy_flag(self.sieaExpressBusyTableName)
        if error:
            self.log.info('the SIEA cannot take over the task --> exiting low priority express task !')
            return 'the SIEA cannot take over the task --> exiting low priority express task !' 

        self.log.info('low priority express task accepted')  
        return 'low priority express task assigned'
    
    
    @cherrypy.expose
    def reset_distributor(self):
        self.log.info('\n\n\nreset event received\n\n')   
        cherrypy.engine.restart()        
        return 'restarted the DistributorService engine'
    
    
    @cherrypy.expose
    def index(self):
        return open('index.html')  

    # @cherrypy.expose
    # def get_system_status(self):
    #     self.log.info('checking status')
    #     return 'checked status'    


def stopit():
    print('stop handler invoked')
    #...

def hangup():
    print('hangup handler invoked')
    #...

