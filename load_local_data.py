"""Готує локальну MySQL замість навчальної: створює схеми й завантажує olympic_dataset.athlete_event_results.

Запуск: python load_local_data.py Olympic_Athlete_Event_Results.csv
"""
import csv
import os
import sys

import MySQLdb

COLUMNS = ["edition", "edition_id", "country_noc", "sport", "event", "result_id",
           "athlete", "athlete_id", "pos", "medal", "isTeamSport"]

connection = MySQLdb.connect(
    host=os.getenv("MYSQL_HOST", "127.0.0.1"),
    port=int(os.getenv("MYSQL_PORT", "3306")),
    user=os.getenv("MYSQL_USER", "root"),
    password=os.getenv("MYSQL_PASSWORD", ""),
    charset="utf8mb4",
)
cursor = connection.cursor()
cursor.execute("CREATE DATABASE IF NOT EXISTS koshelenko")
cursor.execute("CREATE DATABASE IF NOT EXISTS olympic_dataset")
cursor.execute(
    "CREATE TABLE IF NOT EXISTS olympic_dataset.athlete_event_results ("
    + ", ".join(f"{column} VARCHAR(255)" for column in COLUMNS) + ")"
)
cursor.execute("DELETE FROM olympic_dataset.athlete_event_results")

with open(sys.argv[1], encoding="utf-8-sig", newline="") as file:
    rows = [[row[column] for column in COLUMNS] for row in csv.DictReader(file)]

insert = (f"INSERT INTO olympic_dataset.athlete_event_results ({', '.join(COLUMNS)}) "
          f"VALUES ({', '.join(['%s'] * len(COLUMNS))})")
for start in range(0, len(rows), 5000):
    cursor.executemany(insert, rows[start:start + 5000])
connection.commit()
print(f"Завантажено рядків: {len(rows)}")
