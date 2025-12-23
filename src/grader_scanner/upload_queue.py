"""
Parallel upload queue system for R2/S3 uploads.
Provides asynchronous upload processing with thread pool for improved performance.
"""
import threading
import time
from concurrent.futures import ThreadPoolExecutor, Future
from dataclasses import dataclass
from typing import Optional, Callable, Dict, Any
from queue import Queue, Empty
import logging


@dataclass
class UploadTask:
    """Represents an upload task in the queue."""
    task_id: str
    file_path: str
    r2_key: str
    metadata: Optional[Dict[str, Any]] = None
    callback: Optional[Callable] = None
    created_at: float = None

    def __post_init__(self):
        if self.created_at is None:
            self.created_at = time.time()


class UploadResult:
    """Result of an upload operation."""
    def __init__(self, task: UploadTask, success: bool, error: Optional[str] = None,
                 upload_time: float = 0.0, **kwargs):
        self.task = task
        self.success = success
        self.error = error
        self.upload_time = upload_time
        self.completed_at = time.time()
        self.extra_data = kwargs


class UploadQueueManager:
    """
    Manages parallel uploads to R2/S3 using a thread pool.
    Provides queue-based upload processing with callbacks and error handling.
    """

    def __init__(self, max_workers: int = 4, queue_size: int = 100,
                 upload_timeout: int = 30, logger: Optional[logging.Logger] = None,
                 s3_client: Any = None, bucket: str = None):
        """
        Initialize the upload queue manager.

        Args:
            max_workers: Maximum number of concurrent upload threads
            queue_size: Maximum size of the upload queue
            upload_timeout: Timeout for individual uploads in seconds
            logger: Optional logger instance
            s3_client: S3/R2 client for uploads
            bucket: Bucket name for uploads
        """
        self.max_workers = max_workers
        self.queue_size = queue_size
        self.upload_timeout = upload_timeout
        self.logger = logger or logging.getLogger(__name__)
        self.s3_client = s3_client
        self.bucket = bucket

        # Threading components
        self.executor = ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="UploadWorker")
        self.task_queue = Queue(maxsize=queue_size)
        self.result_queue = Queue()

        # Background processing threads
        self.queue_processor_thread = None
        self.result_processor_thread = None

        # State tracking
        self.running = False
        self.tasks_submitted = 0
        self.tasks_completed = 0
        self.tasks_failed = 0

        # Callbacks
        self.upload_callbacks: Dict[str, Callable] = {}

        # Locks for thread safety
        self.stats_lock = threading.Lock()

        self.logger.info(f"UploadQueueManager initialized with {max_workers} workers, queue size {queue_size}")

    def start(self):
        """Start the upload queue processing."""
        if self.running:
            self.logger.warning("UploadQueueManager is already running")
            return

        self.running = True
        
        # Start background processing threads
        self.queue_processor_thread = threading.Thread(target=self._queue_processor, daemon=True, name="QueueProcessor")
        self.result_processor_thread = threading.Thread(target=self._result_processor, daemon=True, name="ResultProcessor")
        
        self.queue_processor_thread.start()
        self.result_processor_thread.start()
        
        self.logger.info("UploadQueueManager started with background processing threads")

    def stop(self, wait: bool = True):
        """Stop the upload queue processing."""
        if not self.running:
            return

        self.logger.info("Stopping UploadQueueManager...")
        self.running = False

        if wait:
            # Wait for background threads to finish
            if self.queue_processor_thread and self.queue_processor_thread.is_alive():
                self.queue_processor_thread.join(timeout=5.0)
            if self.result_processor_thread and self.result_processor_thread.is_alive():
                self.result_processor_thread.join(timeout=5.0)
            
            self.executor.shutdown(wait=True)
            self.logger.info("UploadQueueManager stopped")
        else:
            self.executor.shutdown(wait=False)

    def submit_upload(self, task: UploadTask) -> bool:
        """
        Submit an upload task to the queue.

        Args:
            task: UploadTask instance to process

        Returns:
            bool: True if task was queued successfully, False if queue is full
        """
        if not self.running:
            self.logger.error("UploadQueueManager is not running")
            return False

        try:
            self.task_queue.put(task, timeout=1.0)  # 1 second timeout
            with self.stats_lock:
                self.tasks_submitted += 1
            self.logger.debug(f"Queued upload task: {task.task_id}")
            return True
        except Exception as e:
            self.logger.error(f"Failed to queue upload task {task.task_id}: {e}")
            return False

    def _process_upload_task(self, task: UploadTask) -> UploadResult:
        """
        Process a single upload task.
        This method runs in a worker thread.
        """
        start_time = time.time()

        try:
            self.logger.info(f"[UPLOAD] Starting upload for {task.task_id}: {task.file_path} -> {task.r2_key}")

            # Import here to avoid circular imports
            from .s3_utils import upload_file_to_r2

            # Perform the upload
            success = upload_file_to_r2(self.s3_client, self.bucket, task.file_path, task.r2_key, self.logger)

            upload_time = time.time() - start_time

            if success:
                self.logger.info(f"[UPLOAD] Successfully uploaded {task.task_id} in {upload_time:.2f}s")
                result = UploadResult(task, True, upload_time=upload_time)
            else:
                self.logger.error(f"[UPLOAD] Failed to upload {task.task_id}")
                result = UploadResult(task, False, error="Upload failed", upload_time=upload_time)

        except Exception as e:
            upload_time = time.time() - start_time
            self.logger.error(f"[UPLOAD] Exception uploading {task.task_id}: {e}")
            result = UploadResult(task, False, error=str(e), upload_time=upload_time)

        # Update statistics
        with self.stats_lock:
            self.tasks_completed += 1
            if not result.success:
                self.tasks_failed += 1

        return result

    def _result_processor(self):
        """Process completed upload results."""
        while self.running:
            try:
                result = self.result_queue.get(timeout=1.0)

                # Call task-specific callback if provided
                if result.task.callback:
                    try:
                        result.task.callback(result)
                    except Exception as e:
                        self.logger.error(f"Error in upload callback for {result.task.task_id}: {e}")

                # Call registered callbacks
                for callback in self.upload_callbacks.values():
                    try:
                        callback(result)
                    except Exception as e:
                        self.logger.error(f"Error in upload callback: {e}")

                self.result_queue.task_done()

            except Empty:
                continue
            except Exception as e:
                self.logger.error(f"Error processing upload result: {e}")

    def _queue_processor(self):
        """Process tasks from the queue and submit to thread pool."""
        while self.running:
            try:
                task = self.task_queue.get(timeout=1.0)

                # Submit to thread pool
                future = self.executor.submit(self._process_upload_task, task)

                # Add callback to handle result
                future.add_done_callback(lambda f, t=task: self._handle_future_result(f, t))

                self.task_queue.task_done()

            except Empty:
                continue
            except Exception as e:
                self.logger.error(f"Error processing queue task: {e}")

    def _handle_future_result(self, future: Future, task: UploadTask):
        """Handle completion of a future task."""
        try:
            result = future.result()
            self.result_queue.put(result)
        except Exception as e:
            self.logger.error(f"Error handling future result for {task.task_id}: {e}")
            # Create error result
            error_result = UploadResult(task, False, error=str(e))
            self.result_queue.put(error_result)

    def get_stats(self) -> Dict[str, Any]:
        """Get current statistics."""
        with self.stats_lock:
            return {
                "running": self.running,
                "tasks_submitted": self.tasks_submitted,
                "tasks_completed": self.tasks_completed,
                "tasks_failed": self.tasks_failed,
                "tasks_pending": self.task_queue.qsize(),
                "tasks_in_progress": self.tasks_submitted - self.tasks_completed,
                "success_rate": (self.tasks_completed - self.tasks_failed) / max(self.tasks_completed, 1),
                "max_workers": self.max_workers,
                "queue_size": self.queue_size
            }

    def add_callback(self, name: str, callback: Callable):
        """Add a callback function for upload results."""
        self.upload_callbacks[name] = callback
        self.logger.info(f"Added upload callback: {name}")

    def remove_callback(self, name: str):
        """Remove a callback function."""
        if name in self.upload_callbacks:
            del self.upload_callbacks[name]
            self.logger.info(f"Removed upload callback: {name}")

    def __enter__(self):
        """Context manager entry."""
        self.start()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit."""
        self.stop(wait=True)