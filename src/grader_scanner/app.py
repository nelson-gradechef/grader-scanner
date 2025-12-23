import logging
import os
import threading
import time
import tkinter as tk
from tkinter import messagebox, ttk

from dotenv import load_dotenv, set_key
from watchdog.observers import Observer

from .processor import QRFileProcessor


class AppGUI:
    def __init__(self, root):
        self.root = root
        self.root.title("GradeChef Scanner")
        self.root.geometry("400x300")

        # Load current env values
        load_dotenv()
        self.base_folder = tk.StringVar(value=os.getenv("BASE_FOLDER", r"D:\GradeChef\PyhtonApp"))
        self.r2_access_key = tk.StringVar(value=os.getenv("R2_ACCESS_KEY_ID", ""))
        self.r2_secret_key = tk.StringVar(value=os.getenv("R2_SECRET_ACCESS_KEY", ""))
        self.r2_endpoint = tk.StringVar(value=os.getenv("R2_ENDPOINT", ""))
        self.r2_bucket = tk.StringVar(value=os.getenv("R2_BUCKET", ""))
        self.sns_topic_arn = tk.StringVar(value=os.getenv("SNS_TOPIC_ARN", ""))
        self.aws_region = tk.StringVar(value=os.getenv("AWS_REGION", "us-east-1"))

        # Create UI
        ttk.Label(root, text="Base Folder:").grid(row=0, column=0, sticky=tk.W, padx=10, pady=5)
        ttk.Entry(root, textvariable=self.base_folder, width=40).grid(row=0, column=1, padx=10, pady=5)

        ttk.Label(root, text="R2 Access Key:").grid(row=1, column=0, sticky=tk.W, padx=10, pady=5)
        ttk.Entry(root, textvariable=self.r2_access_key, width=40).grid(row=1, column=1, padx=10, pady=5)

        ttk.Label(root, text="R2 Secret Key:").grid(row=2, column=0, sticky=tk.W, padx=10, pady=5)
        ttk.Entry(root, textvariable=self.r2_secret_key, width=40, show="*").grid(row=2, column=1, padx=10, pady=5)

        ttk.Label(root, text="R2 Endpoint:").grid(row=3, column=0, sticky=tk.W, padx=10, pady=5)
        ttk.Entry(root, textvariable=self.r2_endpoint, width=40).grid(row=3, column=1, padx=10, pady=5)

        ttk.Label(root, text="R2 Bucket:").grid(row=4, column=0, sticky=tk.W, padx=10, pady=5)
        ttk.Entry(root, textvariable=self.r2_bucket, width=40).grid(row=4, column=1, padx=10, pady=5)

        ttk.Label(root, text="SNS Topic ARN:").grid(row=5, column=0, sticky=tk.W, padx=10, pady=5)
        ttk.Entry(root, textvariable=self.sns_topic_arn, width=40).grid(row=5, column=1, padx=10, pady=5)

        ttk.Label(root, text="AWS Region:").grid(row=6, column=0, sticky=tk.W, padx=10, pady=5)
        ttk.Entry(root, textvariable=self.aws_region, width=40).grid(row=6, column=1, padx=10, pady=5)

        ttk.Button(root, text="Save Settings", command=self.save_settings).grid(row=7, column=0, columnspan=2, pady=20)

        # Status label
        self.status_label = ttk.Label(root, text="Monitoring: Not started")
        self.status_label.grid(row=8, column=0, columnspan=2, pady=10)

        # Start monitoring in a thread
        self.monitoring = False
        self.start_monitoring()

    def save_settings(self):
        try:
            env_file = ".env"
            set_key(env_file, "BASE_FOLDER", self.base_folder.get())
            set_key(env_file, "R2_ACCESS_KEY_ID", self.r2_access_key.get())
            set_key(env_file, "R2_SECRET_ACCESS_KEY", self.r2_secret_key.get())
            set_key(env_file, "R2_ENDPOINT", self.r2_endpoint.get())
            set_key(env_file, "R2_BUCKET", self.r2_bucket.get())
            set_key(env_file, "SNS_TOPIC_ARN", self.sns_topic_arn.get())
            set_key(env_file, "AWS_REGION", self.aws_region.get())
            messagebox.showinfo("Success", "Settings saved! Restart the app to apply changes.")
        except Exception as e:
            messagebox.showerror("Error", f"Failed to save settings: {e}")

    def start_monitoring(self):
        if not self.monitoring:
            self.monitoring = True
            threading.Thread(target=self.run_monitoring, daemon=True).start()
            self.status_label.config(text="Monitoring: Started")

    def run_monitoring(self):
        load_dotenv()
        base_folder = os.getenv("BASE_FOLDER", r"D:\GradeChef\PyhtonApp")
        processor = QRFileProcessor(base_folder=base_folder)
        observer = Observer()
        observer.schedule(processor, processor.input_folder, recursive=False)
        observer.start()
        logger = logging.getLogger("GradeChefApp")
        logger.info(f"Monitoring folder: {os.path.abspath(processor.input_folder)}")
        try:
            while self.monitoring:
                time.sleep(1)
        except KeyboardInterrupt:
            logger.info("Shutdown requested...")
        finally:
            observer.stop()
            observer.join(timeout=5)
            logger.info("File monitor stopped.")


def main() -> None:
    root = tk.Tk()
    app = AppGUI(root)
    root.mainloop()


if __name__ == "__main__":
    main()
