import csv
import os
from datetime import datetime


def init_analytics_file(analytics_file: str) -> None:
    if not os.path.exists(analytics_file):
        with open(analytics_file, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["DateTime", "ExamID_StudentID", "ScanCount"])


def update_analytics_file(analytics_file: str, qr_data: str, scan_count: int) -> None:
    scan_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    with open(analytics_file, "a", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow([scan_time, qr_data, scan_count])
