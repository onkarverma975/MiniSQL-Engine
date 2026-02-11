#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
MiniSQL Engine - I/O and Data Reading Module

This module provides the IOClass which handles all input/output operations
for the MiniSQL Engine, including:
- Reading and parsing table metadata from metadata.txt
- Reading data from CSV table files
- Formatting and printing query output headers and data

The metadata file format expected:
    <begin_table>
    table_name
    column1
    column2
    ...
    <end_table>

Author: MiniSQL Engine Contributors
"""

import csv
import sys
import re


class IOClass:
    """
    Handles all I/O operations for the MiniSQL Engine.
    
    This class is responsible for:
    - Parsing the metadata.txt file to build a schema dictionary
    - Reading CSV data files with caching for performance
    - Formatting and printing query results
    
    Attributes:
        dictionary (dict): Maps table names to lists of column names.
                          Example: {'table1': ['col_a', 'col_b'], 'table2': ['col_c']}
        files (dict): Cache of already-read CSV file data to avoid re-reading.
                     Example: {'table1.csv': [['1', '2'], ['3', '4']]}
    """
    
    def __init__(self):
        """
        Initialize the IOClass by reading and parsing the metadata file.
        
        Reads './metadata.txt' and constructs a dictionary mapping each
        table name to its list of column names. The metadata file uses
        <begin_table> and <end_table> tags to delimit table definitions.
        
        Raises:
            IOError: If metadata.txt cannot be found or read.
        """
        self.dictionary = {}
        self.files = {}
        
        # Parse metadata.txt to build table schema dictionary
        f = open('./metadata.txt', 'r')
        check = 0
        for line in f:
            # Start of a new table definition
            if line.strip() == "<begin_table>":
                check = 1
                continue
            # First line after <begin_table> is the table name
            if check == 1:
                tableName = line.strip()
                self.dictionary[tableName] = []
                check = 0
                continue
            # All other lines until <end_table> are column names
            if not line.strip() == '<end_table>':
                self.dictionary[tableName].append(line.strip())

    def readMetadata(self):
        """
        Return the table metadata dictionary.
        
        Returns:
            dict: Dictionary mapping table names to lists of column names.
                  Example: {'table1': ['a', 'b'], 'table2': ['c', 'd']}
        """
        return self.dictionary

    def readFile(self, tName, fileData):
        """
        Read data from a CSV table file into the provided list.
        
        Uses an internal cache to avoid re-reading files that have
        already been loaded. Each row is stored as a list of string values.
        
        Args:
            tName (str): The filename of the table (e.g., 'table1.csv').
            fileData (list): List to populate with row data. Each row is
                           a list of string values representing column data.
        
        Note:
            The fileData list is modified in-place by appending rows to it.
            If the file was previously read, cached data is used.
        """
        if tName in self.files:
            # Use cached data if available
            fileData = list(self.files[tName])
        else:
            # Read from CSV file and cache the result
            with open(tName, 'rb') as f:
                reader = csv.reader(f)
                for row in reader:
                    fileData.append(row)
            self.files[tName] = fileData

    def printHeader(self, columnNames, tableNames):
        """
        Print the output header with formatted column names.
        
        Formats column names as 'tablename.columnname' for clarity,
        especially useful when dealing with joins across multiple tables.
        
        Args:
            columnNames (list): List of column names to display.
            tableNames (list): List of table names to search for columns.
        
        Output Format:
            OUTPUT : 
            table1.col_a,table1.col_b
        """
        print "OUTPUT : "
        # Build formatted header string with table.column notation
        string = ""
        for col in columnNames:
            for tab in tableNames:
                if col in self.dictionary[tab]:
                    if not string == "":
                        string += ','
                    string += tab + '.' + col
        print string

    def printData(self, fileData, columnNames, tableNames):
        """
        Print the query result data rows.
        
        Iterates through each row of data and prints only the values
        for the specified columns in the order they appear in columnNames.
        
        Args:
            fileData (list): List of data rows, where each row is a list
                           of string values.
            columnNames (list): List of column names to include in output.
            tableNames (list): List of table names (uses first table for
                             column index lookup).
        
        Output Format:
            Each row is printed with values separated by spaces,
            one row per line.
        """
        for data in fileData:
            for col in columnNames:
                # Find column index and print corresponding value
                print data[self.dictionary[tableNames[0]].index(col)],
            print

