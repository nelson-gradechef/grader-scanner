import os
import shutil
import time
from pathlib import Path
from typing import Any

import boto3
from watchdog.events import FileSystemEventHandler

from .analytics import init_analytics_file, update_analytics_file
from .image_utils import (
    crop_image,
    decode_qr_codes,
    extract_rect,
    read_image,
    save_image,
)
from .logging_utils import setup_logging
from .qr_utils import parse_qr_json
from .upload_queue import UploadQueueManager, UploadTask


def ensure_folders_exist(folders: list) -> None:
    for folder in folders:
        os.makedirs(folder, exist_ok=True)


class QRFileProcessor(FileSystemEventHandler):
    def __init__(self, base_folder: str) -> None:
        self.base_folder = base_folder
        self.input_folder = os.path.join(self.base_folder, "input")
        self.output_folder = os.path.join(self.base_folder, "output")
        self.error_folder = os.path.join(self.base_folder, "error")
        self.log_folder = os.path.join(self.base_folder, "log")
        self.analytics_file = os.path.join(self.log_folder, "scan_analytics.csv")
        self.performance_log_file = os.path.join(self.log_folder, "performance_log.csv")
        self.last_qr_data: str | None = None
        self.sequence_counter = 1
        self.qr_history: dict[str, Any] = {}
        self.qr_filenames: dict[str, list[str]] = {}  # Track filenames for each QR code
        
        # Batch processing attributes
        self.current_batch_qr: str | None = None
        self.batch_files: list[str] = []  # Files in current batch
        self.batch_timeout = 30  # seconds to wait before sending batch
        self.last_file_time = None
        self.batches_sent = 0
        
        # Batch upload tracking - track pending uploads per batch
        self.pending_batch_uploads: dict[str, dict] = {}  # batch_qr -> {task_ids: set, sns_data: dict}

        ensure_folders_exist(
            [self.input_folder, self.output_folder, self.error_folder, self.log_folder]
        )

        self.logger = setup_logging(self.log_folder)
        init_analytics_file(self.analytics_file)
        self.init_performance_log()

        # R2 config from environment
        self.r2_access_key = os.getenv("R2_ACCESS_KEY_ID")
        self.r2_secret_key = os.getenv("R2_SECRET_ACCESS_KEY")
        self.r2_endpoint = os.getenv("R2_ENDPOINT")
        self.r2_bucket = os.getenv("R2_BUCKET")

        # SNS config from environment
        self.sns_topic_arn = os.getenv("SNS_TOPIC_ARN")
        self.aws_region = os.getenv("AWS_REGION", "us-east-1")
        
        # AWS credentials from environment (separate from R2)
        self.aws_access_key = os.getenv("AWS_ACCESS_KEY_ID")
        self.aws_secret_key = os.getenv("AWS_SECRET_ACCESS_KEY")

        # Validate R2 configuration
        if not all(
            [self.r2_access_key, self.r2_secret_key, self.r2_endpoint, self.r2_bucket]
        ):
            self.logger.error(
                "R2 configuration is incomplete. Please check your .env file."
            )
            self.logger.error(
                f"R2_ACCESS_KEY_ID: {'SET' if self.r2_access_key else 'MISSING'}"
            )
            self.logger.error(
                f"R2_SECRET_ACCESS_KEY: {'SET' if self.r2_secret_key else 'MISSING'}"
            )
            self.logger.error(
                f"R2_ENDPOINT: {'SET' if self.r2_endpoint else 'MISSING'}"
            )
            self.logger.error(f"R2_BUCKET: {'SET' if self.r2_bucket else 'MISSING'}")
            raise ValueError("R2 configuration is incomplete")

        # Validate SNS configuration (optional - log warning if missing)
        if not self.sns_topic_arn:
            self.logger.warning(
                "SNS_TOPIC_ARN not configured. SNS notifications will be disabled."
            )
        elif not self.aws_access_key or not self.aws_secret_key:
            self.logger.warning(
                "AWS credentials not configured. SNS notifications will be disabled."
            )
        else:
            self.logger.info("SNS notifications enabled.")

        # Configure boto3 with timeouts to prevent hanging
        from botocore.config import Config

        config = Config(
            connect_timeout=30,  # 30 seconds to establish connection
            read_timeout=60,  # 60 seconds to read response
            retries={"max_attempts": 3, "mode": "standard"},  # Retry up to 3 times
        )

        self.r2_client = boto3.client(
            "s3",
            endpoint_url=self.r2_endpoint,
            aws_access_key_id=self.r2_access_key,
            aws_secret_access_key=self.r2_secret_key,
            region_name="auto",
            config=config,
        )

        # Initialize SNS client if configured
        if self.sns_topic_arn and self.aws_access_key and self.aws_secret_key:
            self.sns_client = boto3.client(
                "sns",
                aws_access_key_id=self.aws_access_key,
                aws_secret_access_key=self.aws_secret_key,
                region_name=self.aws_region,
                config=config,
            )
        else:
            self.sns_client = None

        # Initialize upload queue manager for parallel uploads
        self.upload_queue = UploadQueueManager(
            max_workers=4,  # 4 parallel uploads
            queue_size=50,  # Queue up to 50 uploads
            upload_timeout=60,  # 60 second timeout per upload
            logger=self.logger,
            s3_client=self.r2_client,
            bucket=self.r2_bucket
        )
        self.upload_queue.start()

        # Add callback for upload results
        self.upload_queue.add_callback("processor", self._handle_upload_result)

        self.process_existing_files()

    def start_upload_queue(self):
        """Start the upload queue manager."""
        if hasattr(self, 'upload_queue'):
            self.upload_queue.start()
            self.logger.info("Upload queue started")

    def stop_upload_queue(self):
        """Stop the upload queue manager."""
        if hasattr(self, 'upload_queue'):
            stats = self.upload_queue.get_stats()
            self.logger.info(f"Stopping upload queue. Stats: {stats}")
            self.upload_queue.stop(wait=True)
            self.logger.info("Upload queue stopped")

    def get_upload_queue_stats(self):
        """Get upload queue statistics."""
        if hasattr(self, 'upload_queue'):
            return self.upload_queue.get_stats()
        return {"error": "Upload queue not initialized"}

    def _handle_upload_result(self, result):
        """Handle upload result from the queue manager."""
        task_id = result.task.task_id
        
        if result.success:
            self.logger.info(f"[UPLOAD] Upload completed successfully for {task_id} in {result.upload_time:.2f}s")
        else:
            self.logger.error(f"[UPLOAD] Upload failed for {task_id}: {result.error}")
            # Move file to error folder if upload failed
            try:
                error_path = os.path.join(self.error_folder, f"{task_id}_upload_failed{os.path.splitext(result.task.file_path)[1]}")
                shutil.move(result.task.file_path, error_path)
                self.logger.info(f"[UPLOAD] Moved failed upload file to: {error_path}")
            except Exception as e:
                self.logger.error(f"[UPLOAD] Failed to move file to error folder: {e}")

        # Check if this upload completes any pending batches
        self._check_batch_completion(task_id, result.success)

    def _check_batch_completion(self, task_id: str, success: bool) -> None:
        """Check if completing this upload finishes any pending batches."""
        completed_batches = []
        
        for batch_key, batch_info in self.pending_batch_uploads.items():
            if task_id in batch_info['expected_uploads']:
                # This upload belongs to this batch
                if success:
                    batch_info['completed_uploads'].add(task_id)
                else:
                    batch_info['failed_uploads'].add(task_id)
                
                # Check if all expected uploads for this batch are now complete
                total_expected = len(batch_info['expected_uploads'])
                total_completed = len(batch_info['completed_uploads']) + len(batch_info['failed_uploads'])
                
                self.logger.info(f"[BATCH] Batch '{batch_key}': {total_completed}/{total_expected} uploads complete")
                
                if total_completed >= total_expected:
                    # All uploads for this batch are complete
                    self.logger.info(f"[BATCH] All uploads complete for batch '{batch_key}'. Sending SNS message.")
                    self._send_batch_sns_when_uploads_complete(batch_key, batch_info)
                    completed_batches.append(batch_key)
        
        # Remove completed batches from tracking
        for batch_key in completed_batches:
            del self.pending_batch_uploads[batch_key]
            self.logger.info(f"[BATCH] Removed completed batch '{batch_key}' from tracking")

    def _send_batch_sns_when_uploads_complete(self, batch_key: str, batch_info: dict) -> None:
        """Send SNS message for a batch after all uploads are complete."""
        print(f"[DEBUG] Sending SNS for batch '{batch_key}' - Completed: {len(batch_info['completed_uploads'])}, Failed: {len(batch_info['failed_uploads'])}, Expected: {len(batch_info['expected_uploads'])}")
        try:
            qr_data = batch_info['qr_data']
            filenames = batch_info['filenames']
            reason = batch_info['reason']
            
            # Add upload completion info to the reason
            completed_count = len(batch_info['completed_uploads'])
            failed_count = len(batch_info['failed_uploads'])
            total_count = len(batch_info['expected_uploads'])
            
            enhanced_reason = f"{reason}_uploads_complete_{completed_count}_success_{failed_count}_failed"
            
            self.logger.info(f"[BATCH] Sending SNS for batch '{batch_key}' with {completed_count}/{total_count} successful uploads")
            
            # Send the SNS message
            self.send_batch_sns_message(qr_data, filenames, enhanced_reason)
            
        except Exception as e:
            self.logger.error(f"[BATCH] Failed to send SNS for completed batch '{batch_key}': {e}")

    def init_performance_log(self) -> None:
        """Initialize performance log CSV file with headers."""
        if not os.path.exists(self.performance_log_file):
            with open(self.performance_log_file, 'w', newline='') as f:
                f.write("timestamp,filename,step1_read_time,step2_qr_decode_time,step3_move_file_time,step4_upload_time,step5_sns_time,total_time,file_size_bytes,has_qr_code,exam_id,student_id\n")

    def log_performance(self, filename: str, timings: dict, file_size: int, has_qr: bool, exam_id: str = "", student_id: str = "") -> None:
        """Log performance metrics to CSV file."""
        try:
            timestamp = time.strftime("%Y-%m-%d %H:%M:%S")
            total_time = sum(timings.values())
            
            with open(self.performance_log_file, 'a', newline='') as f:
                f.write(f"{timestamp},{filename},{timings.get('step1', 0):.4f},{timings.get('step2', 0):.4f},{timings.get('step3', 0):.4f},{timings.get('step4', 0):.4f},{timings.get('step5', 0):.4f},{total_time:.4f},{file_size},{has_qr},{exam_id},{student_id}\n")
        except Exception as e:
            self.logger.error(f"Failed to log performance metrics: {e}")

    def send_batch_sns_message(self, qr_data_str: str, filenames: list, reason: str = "batch_complete") -> None:
        """Send SNS message for a completed batch."""
        if not self.sns_client or not self.sns_topic_arn:
            self.logger.info("[BATCH] SNS not configured, skipping batch notification.")
            return

        try:
            import json
            from .qr_utils import parse_qr_json

            exam_id, student_id = parse_qr_json(qr_data_str)

            if not filenames:
                self.logger.warning(f"[BATCH] No files found for QR code batch: {qr_data_str}")
                return

            self.batches_sent += 1
            message = {
                "batch_id": self.batches_sent,
                "exam_id": str(exam_id),
                "student_id": str(student_id),
                "filenames": filenames,
                "file_count": len(filenames),
                "batch_complete_reason": reason,
                "timestamp": time.strftime("%Y-%m-%d %H:%M:%S")
            }

            message_json = json.dumps(message)
            print(f"[DEBUG] SNS Message to be sent: {message_json}")
            self.logger.info(f"[BATCH] Sending batch SNS message (Reason: {reason}): {message_json}")

            response = self.sns_client.publish(
                TopicArn=self.sns_topic_arn,
                Message=message_json,
                Subject=f"GradeChef Scanner - Batch Complete for Exam {exam_id} (#{self.batches_sent})"
            )

            self.logger.info(f"[BATCH] Batch SNS message sent successfully. MessageId: {response.get('MessageId', 'N/A')}")

        except Exception as e:
            self.logger.error(f"[BATCH] Failed to send batch SNS message: {e}")

    def finalize_current_batch(self, reason: str = "new_qr_detected") -> None:
        """Finalize the current batch and track uploads for SNS notification."""
        if not self.batch_files:
            return

        self.logger.info(f"[BATCH] Finalizing batch with {len(self.batch_files)} files. Reason: {reason}")

        # Track this batch for SNS notification after uploads complete
        if self.current_batch_qr:
            batch_key = f"{self.current_batch_qr}_{reason}_{int(time.time())}"
            
            # Calculate expected upload task IDs for this batch
            expected_task_ids = set()
            for filename in self.batch_files:
                # Parse exam_id and student_id from QR data
                from .qr_utils import parse_qr_json
                exam_id, student_id = parse_qr_json(self.current_batch_qr)
                task_id = f"{exam_id}_{student_id}_{filename}"
                expected_task_ids.add(task_id)
            
            # Store batch info for later SNS sending
            self.pending_batch_uploads[batch_key] = {
                'qr_data': self.current_batch_qr,
                'filenames': self.batch_files.copy(),
                'expected_uploads': expected_task_ids,
                'completed_uploads': set(),
                'failed_uploads': set(),
                'reason': reason,
                'finalized_at': time.time()
            }
            
            self.logger.info(f"[BATCH] Tracking batch '{batch_key}' with {len(expected_task_ids)} expected uploads")

        # Clear the batch
        self.batch_files = []
        self.current_batch_qr = None
        self.logger.info("[BATCH] Batch finalized and cleared.")

    def add_file_to_batch(self, qr_data_str: str, filename: str) -> None:
        """Add a file to the current batch."""
        current_time = time.time()
        
        # Add file to current batch (batch management is now handled in QR processing)
        self.batch_files.append(filename)
        self.last_file_time = current_time
        self.logger.info(f"[BATCH] Added {filename} to batch for QR: {qr_data_str}. Batch now has {len(self.batch_files)} files.")

    def check_batch_timeout(self) -> None:
        """Check if current batch has timed out and should be sent."""
        if self.current_batch_qr and self.last_file_time:
            current_time = time.time()
            if current_time - self.last_file_time >= self.batch_timeout:
                self.logger.info(f"[BATCH] Batch timeout reached ({self.batch_timeout}s). Finalizing batch.")
                self.finalize_current_batch("timeout")
    
    def finalize_all_batches(self) -> None:
        """Send any remaining batches when processing is complete."""
        if self.current_batch_qr:
            self.logger.info(f"[BATCH] Finalizing remaining batch for QR: {self.current_batch_qr}")
            self.finalize_current_batch(reason="shutdown")
        
        # Wait for all pending batch uploads to complete
        if hasattr(self, 'upload_queue') and self.pending_batch_uploads:
            self.logger.info(f"Finalizing {len(self.pending_batch_uploads)} pending batches...")
            
            # Send SNS for all pending batches immediately
            for batch_key, batch_info in list(self.pending_batch_uploads.items()):
                self.logger.info(f"[BATCH] Sending SNS for batch '{batch_key}' during finalization")
                self._send_batch_sns_when_uploads_complete(batch_key, batch_info)
                del self.pending_batch_uploads[batch_key]
        
        final_stats = self.upload_queue.get_stats() if hasattr(self, 'upload_queue') else {}
        self.logger.info(f"Upload queue final stats: {final_stats}")

    def __del__(self):
        """Destructor to ensure proper cleanup."""
        self.stop_upload_queue()

    def process_existing_files(self) -> None:
        """
        Step 1: Read all files in the input folder and process them in order of creation time.
        """
        try:
            files = []
            for filename in os.listdir(self.input_folder):
                filepath = os.path.join(self.input_folder, filename)
                if os.path.isfile(filepath):
                    creation_time = os.path.getctime(filepath)
                    files.append((creation_time, filepath))
            files.sort(key=lambda x: x[0])
            for _, filepath in files:
                self.process_single_file(filepath)
        except Exception as e:
            self.logger.error(f"Error processing existing files: {e}")

    def on_created(self, event: Any) -> None:
        if not event.is_directory:
            time.sleep(1)
            self.process_single_file(event.src_path)

    def process_single_file(self, filepath: str) -> None:
        """Process single file with detailed timing for each step."""
        filename = os.path.basename(filepath)
        file_size = os.path.getsize(filepath) if os.path.exists(filepath) else 0
        timings = {}
        has_qr = False
        exam_id = ""
        student_id = ""
        total_start_time = time.time()

        try:
            # Step 1: Read file
            step1_start = time.time()
            self.logger.info(f"[STEP 1] Reading file: {filename}")
            image = read_image(filepath)
            step1_end = time.time()
            timings['step1'] = step1_end - step1_start
            self.logger.info(f"[STEP 1] File read completed in {timings['step1']:.4f}s")
            
            if image is None:
                self.logger.error(f"[STEP 1] Could not read image: {filepath}")
                self.move_to_error_folder(filepath, reason="Unreadable image")
                return

            # Step 2: QR Code Processing
            step2_start = time.time()
            self.logger.info("[STEP 2] Decoding QR code from image.")
            qr_codes = decode_qr_codes(image)
            
            if qr_codes:
                has_qr = True
                qr_data_raw = qr_codes[0].data
                qr_data_str = (
                    qr_data_raw.decode("utf-8")
                    if isinstance(qr_data_raw, bytes)
                    else str(qr_data_raw)
                )
                self.logger.info(f"[STEP 2] QR code found: {qr_data_str}")
                exam_id, student_id = parse_qr_json(qr_data_raw)
                self.logger.info(f"[STEP 2] Parsed exam_id: {exam_id}, student_id: {student_id}")

                # Check if this is a new QR code (different from current batch)
                if qr_data_str != self.current_batch_qr:
                    self.logger.info(f"[STEP 2] New QR code detected: {qr_data_str}")
                    # Finalize previous batch if exists
                    self.finalize_current_batch("new_qr_detected")
                    # Start new batch
                    self.current_batch_qr = qr_data_str
                    self.batch_files = []
                    self.last_file_time = time.time()
                    self.sequence_counter = 1
                else:
                    self.logger.info(f"[STEP 2] Continuing with existing QR batch: {qr_data_str}")

                # Update last QR data for fallback
                self.last_qr_data = qr_data_str

                self.qr_history.setdefault(qr_data_str, 0)
                self.qr_history[qr_data_str] += 1
                update_analytics_file(
                    self.analytics_file, qr_data_str, self.qr_history[qr_data_str]
                )

                x, y, w, h = extract_rect(qr_codes[0].rect)
                self.logger.info(f"[STEP 2] Cropping image below QR code at y={y}, h={h}.")
                cropped_img = crop_image(image, y, h)
            else:
                has_qr = False
                if self.last_qr_data is None:
                    self.logger.error("[STEP 2] No QR code found and no previous QR data available. Moving to error folder.")
                    step2_end = time.time()
                    timings['step2'] = step2_end - step2_start
                    self.move_to_error_folder(filepath, reason="No QR and no history")
                    return
                else:
                    qr_data_str = self.last_qr_data
                    self.logger.info(f"[STEP 2] No QR code found, using last QR data: {qr_data_str}")
                    exam_id, student_id = parse_qr_json(qr_data_str)
                    self.logger.info(f"[STEP 2] Parsed exam_id: {exam_id}, student_id: {student_id}")
                    cropped_img = image
                    self.qr_history.setdefault(qr_data_str, 0)
                    self.qr_history[qr_data_str] += 1
                    update_analytics_file(
                        self.analytics_file, qr_data_str, self.qr_history[qr_data_str]
                    )

            step2_end = time.time()
            timings['step2'] = step2_end - step2_start
            self.logger.info(f"[STEP 2] QR processing completed in {timings['step2']:.4f}s")

            # Step 3: Move file to output folder
            step3_start = time.time()
            shape = getattr(cropped_img, "shape", None)
            if (
                cropped_img is not None
                and isinstance(shape, tuple)
                and len(shape) >= 2
                and shape[0] > 0
                and shape[1] > 0
            ):
                save_image(filepath, cropped_img)
                self.logger.info(f"[STEP 3] Cropped image saved to {filepath}")
                self.logger.info("[STEP 3] Moving file to output folder with exam_id and student_id folders.")
                new_filepath = self.move_and_rename_file(filepath, qr_data_str, timings)
                step3_end = time.time()
                timings['step3'] = step3_end - step3_start
                self.logger.info(f"[STEP 3] File move completed in {timings['step3']:.4f}s")
                
                if new_filepath:
                    # Step 4: Queue upload to R2 (non-blocking)
                    step4_start = time.time()
                    try:
                        exam_id_str = str(exam_id)
                        student_id_str = str(student_id)
                        r2_key = f"{exam_id_str}/{student_id_str}/{os.path.basename(new_filepath)}"
                        
                        # Create upload task
                        task_id = f"{exam_id_str}_{student_id_str}_{os.path.basename(new_filepath)}"
                        upload_task = UploadTask(
                            task_id=task_id,
                            file_path=str(new_filepath),
                            r2_key=str(r2_key),
                            metadata={
                                "exam_id": exam_id_str,
                                "student_id": student_id_str,
                                "original_filename": os.path.basename(new_filepath)
                            }
                        )
                        
                        # Submit to upload queue (non-blocking)
                        self.logger.info(f"[STEP 4] Queuing upload for {task_id}: {r2_key}")
                        if self.upload_queue.submit_upload(upload_task):
                            self.logger.info(f"[STEP 4] Upload queued successfully for {task_id}")
                        else:
                            self.logger.error(f"[STEP 4] Failed to queue upload for {task_id} - queue full")
                            self.move_to_error_folder(new_filepath, reason="Upload queue full")
                            return
                            
                        step4_end = time.time()
                        timings['step4'] = step4_end - step4_start
                        self.logger.info(f"[STEP 4] Upload queued in {timings['step4']:.4f}s")

                        # Step 5: Add to batch (SNS sent when batch is complete)
                        step5_start = time.time()
                        self.add_file_to_batch(qr_data_str, os.path.basename(new_filepath))
                        self.check_batch_timeout()  # Check if we need to send batch due to timeout
                        step5_end = time.time()
                        timings['step5'] = step5_end - step5_start
                        self.logger.info(f"[STEP 5] File added to batch in {timings['step5']:.4f}s")

                    except Exception as upload_exc:
                        step4_end = time.time()
                        timings['step4'] = step4_end - step4_start
                        timings['step5'] = 0
                        self.logger.error(f"[ERROR] Failed to queue upload for {new_filepath}: {upload_exc}")
                        self.move_to_error_folder(new_filepath, reason=f"Upload queue failed: {upload_exc}")
                        return
                        
                    self.sequence_counter += 1
            else:
                step3_end = time.time()
                timings['step3'] = step3_end - step3_start
                timings['step4'] = 0
                timings['step5'] = 0
                self.logger.error(f"[STEP 3] Invalid cropped image shape: {shape}")
                self.move_to_error_folder(filepath, reason="Invalid cropped image shape")
                return

            # Log performance metrics
            total_end_time = time.time()
            total_time = total_end_time - total_start_time
            self.logger.info(f"[COMPLETE] File processing completed in {total_time:.4f}s total. Ready for next file.")
            self.log_performance(filename, timings, file_size, has_qr, str(exam_id), str(student_id))
            
            # Update last file time for batch timeout tracking
            self.last_file_time = time.time()

        except Exception as e:
            total_end_time = time.time()
            # Fill in any missing timings with 0
            for step in ['step1', 'step2', 'step3', 'step4', 'step5']:
                if step not in timings:
                    timings[step] = 0
            
            self.logger.error(f"[ERROR] Error processing file {filepath}: {e}")
            self.log_performance(filename, timings, file_size, has_qr, str(exam_id), str(student_id))
            self.move_to_error_folder(filepath, reason=str(e))

    def move_and_rename_file(self, filepath: str, qr_data_str: str, timings: dict) -> str | None:
        """Move file to output/<exam_id>/<student_id>/ folder structure."""
        try:
            exam_id, student_id = parse_qr_json(qr_data_str)
            if not exam_id or not student_id:
                self.logger.error(f"[STEP 3] Invalid QR data for file {filepath}: exam_id or student_id missing.")
                self.move_to_error_folder(filepath, reason="Invalid QR data: missing exam_id or student_id")
                return None
                
            exam_id = str(exam_id)
            student_id = str(student_id)
            subfolder_path = os.path.join(self.output_folder, exam_id, student_id)
            os.makedirs(subfolder_path, exist_ok=True)
            file_extension = str(Path(filepath).suffix)
            new_filename = f"{student_id}_{self.sequence_counter}{file_extension}"
            new_filepath = os.path.join(subfolder_path, new_filename)
            shutil.move(filepath, new_filepath)
            self.logger.info(f"[STEP 3] File moved to: {new_filepath}")

            # Track filename for this QR code
            if qr_data_str not in self.qr_filenames:
                self.qr_filenames[qr_data_str] = []
            self.qr_filenames[qr_data_str].append(new_filename)
            
            return new_filepath

        except Exception as e:
            self.logger.error(f"[ERROR] Error moving file {filepath}: {e}")
            self.move_to_error_folder(filepath, reason=str(e))
            return None

    def upload_file_to_r2(self, file_path: str, r2_key: str) -> None:
        try:
            self.logger.info("[STEP 4] Starting upload to R2...")
            self.r2_client.upload_file(file_path, self.r2_bucket, r2_key)
            self.logger.info(f"[STEP 4] Successfully uploaded {file_path} to R2 bucket {self.r2_bucket} with key {r2_key}")
        except Exception as e:
            self.logger.error(f"[STEP 4] Failed to upload {file_path} to R2: {e}")
            raise e

    def send_sns_message(self, exam_id: str, student_id: str, qr_data_str: str) -> None:
        """Step 5: Send SNS message with exam_id, student_id, and list of filenames."""
        if not self.sns_client or not self.sns_topic_arn:
            self.logger.info("[STEP 5] SNS not configured, skipping notification.")
            return

        try:
            filenames = self.qr_filenames.get(qr_data_str, [])
            message = {
                "exam_id": exam_id,
                "student_id": student_id,
                "filenames": filenames
            }
            import json
            message_json = json.dumps(message)
            self.logger.info(f"[STEP 5] Sending SNS message: {message_json}")

            response = self.sns_client.publish(
                TopicArn=self.sns_topic_arn,
                Message=message_json,
                Subject=f"GradeChef Scanner - New Images for Exam {exam_id}"
            )

            self.logger.info(f"[STEP 5] SNS message sent successfully. MessageId: {response.get('MessageId', 'N/A')}")

        except Exception as e:
            self.logger.error(f"[STEP 5] Failed to send SNS message: {e}")

    def move_to_error_folder(self, filepath: str, reason: str = "") -> None:
        try:
            file_extension = Path(filepath).suffix
            base_name = Path(filepath).stem
            new_filename = f"{base_name}_error{file_extension}"
            new_filepath = os.path.join(self.error_folder, new_filename)
            shutil.move(filepath, new_filepath)
            self.logger.error(
                f"File moved to error folder as: {new_filepath}. Reason: {reason}"
            )
        except Exception as e:
            self.logger.error(f"Failed to move file {filepath} to error folder: {e}")
