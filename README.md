# Mini-SQL-Engine

A lightweight SQL engine to parse and execute simple SQL queries, implemented in Python.

## Table of Contents
- [Description](#description)
- [Project Structure](#project-structure)
- [Installation](#installation)
- [Usage](#usage)
- [Supported Queries](#supported-queries)
- [Metadata Format](#metadata-format)

## Description
- Main source code is in ![main.py](main.py)
- Database contains only integer data.
- Queries are entirely case insensitive.
- Only simple queries can be performed. Nested queries are not allowed.
- Error handling is implemented with sufficient error debugging details.

### Run Query
Inside ![src](src/) directory, run `python mini_sql.py "<sql_query>"`

## Project Structure
```
MiniSQL-Engine/
├── main.py         # Entry point - accepts SQL query as argument
├── Process.py      # Query parsing and execution logic
├── Read.py         # I/O operations, metadata parsing, file reading
├── Display.py      # Display utilities (reserved for future use)
├── metadata.txt    # Table schema definitions
├── table1.csv      # Sample data table 1
├── table2.csv      # Sample data table 2
└── README.md       # This documentation
```

## Installation
```bash
git clone https://github.com/onkarverma975/MiniSQL-Engine.git
cd MiniSQL-Engine
```

## Metadata Format
Tables are defined in `metadata.txt`:
```
<begin_table>
table_name
column1
column2
<end_table>
```

### Valid queries
- Normal select queries
  - `select * from table1`
  - `select a, b from table1`
- Aggregate functions like `min`, `max`, `avg`, `sum`, `count`
  - `select max(a), min(b) from table1`
- Select distinct values of a column
  - `select distinct(a) from table1`
- Conditional select with at most two conditions joined by `and` or `or`
  - `select a from table1 where a = 10`
  - `select a, b from table1 where a = c or b = 5`
- Table join and aliasing
  - `select * from table1, table2`
  - `select a, t1.b, c, t2.d from table1 as t1, table2 as t2 where t1.b = t2.b and t2.d >= 0`

## License
This project is open source and available for educational purposes.
