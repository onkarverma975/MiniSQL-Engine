#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
MiniSQL Engine - Main Entry Point

This module serves as the entry point for the MiniSQL Engine application.
It initializes the query processor and executes SQL queries passed via
command line arguments.

Usage:
    python main.py "<sql_query>"

Example:
    python main.py "SELECT * FROM table1"
    python main.py "SELECT a, b FROM table1 WHERE a > 5"

Author: MiniSQL Engine Contributors
"""

from Process import *


def main():
    """
    Main function that initializes and runs the SQL query processor.
    
    This function:
    1. Creates a QueryProcessor instance which loads table metadata
    2. Processes the SQL query provided as a command line argument
    
    The query must be passed as the first command line argument enclosed
    in quotes to handle spaces properly.
    
    Raises:
        IndexError: If no query argument is provided
        SystemExit: If the query syntax is invalid or tables/columns not found
    """
    query = QueryProcessor()
    query.processQuery(str(sys.argv[1]))


if __name__ == "__main__":
    main()
