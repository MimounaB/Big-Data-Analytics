#!/usr/bin/env python3
import sys
import csv

reader = csv.reader(sys.stdin)

for row in reader:
    if not row or row[0] == "event_id":
        continue

    event_id, student_id, event_type, department, event_time = row

    if event_type == "check-in":
        print(f"DEPT:{department}\t1")

    print(f"TYPE:{event_type}\t1")

    if event_type == "check-in" and event_time > "2026-11-10T08:15:00Z":
        print(f"LATE:{event_id}\t{student_id},{department},{event_time}")