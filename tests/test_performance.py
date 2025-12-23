"""
Performance baseline test for GradeChef Scanner.
This test copies images from the batch folder one by one and measures processing time.
"""
import os
import shutil
import time
import csv
from pathlib import Path
from dotenv import load_dotenv
import pytest

from grader_scanner.processor import QRFileProcessor


class PerformanceTestRunner:
    def __init__(self, source_folder: str, base_folder: str):
        self.source_folder = source_folder
        self.base_folder = base_folder
        self.input_folder = os.path.join(base_folder, "input")
        self.results_file = os.path.join(base_folder, "log", "baseline_performance_results.csv")
        
    def setup_test_environment(self):
        """Clean up and prepare test environment."""
        # Clean up existing files
        for folder_name in ["output", "error", "input"]:
            folder_path = os.path.join(self.base_folder, folder_name)
            if os.path.exists(folder_path):
                shutil.rmtree(folder_path)
            os.makedirs(folder_path, exist_ok=True)
            
        # Initialize results file
        os.makedirs(os.path.join(self.base_folder, "log"), exist_ok=True)
        with open(self.results_file, 'w', newline='') as f:
            writer = csv.writer(f)
            writer.writerow([
                "test_run", "image_number", "filename", "file_size_bytes",
                "copy_time", "processing_time", "total_time",
                "step1_read", "step2_qr", "step3_move", "step4_upload", "step5_sns",
                "has_qr", "exam_id", "student_id", "status"
            ])
    
    def get_source_images(self):
        """Get list of images from source folder in numerical order."""
        images = []
        for filename in os.listdir(self.source_folder):
            if filename.lower().endswith(('.png', '.jpg', '.jpeg')):
                filepath = os.path.join(self.source_folder, filename)
                # Try to extract number from filename for sorting
                try:
                    # Extract number from filename (e.g., "1.jpg" -> 1)
                    num = int(Path(filename).stem)
                    images.append((num, filename, filepath))
                except ValueError:
                    # If can't extract number, use filename as is
                    images.append((999, filename, filepath))
        
        # Sort by number
        images.sort(key=lambda x: x[0])
        return [(filename, filepath) for _, filename, filepath in images]
    
    def copy_and_measure(self, source_path: str, filename: str):
        """Copy file to input folder and measure time taken."""
        dest_path = os.path.join(self.input_folder, filename)
        
        copy_start = time.time()
        shutil.copy2(source_path, dest_path)
        copy_end = time.time()
        
        return dest_path, copy_end - copy_start
    
    def parse_performance_log(self, filename: str):
        """Parse the latest entry from performance log for this file."""
        performance_log = os.path.join(self.base_folder, "log", "performance_log.csv")
        if not os.path.exists(performance_log):
            return None
            
        try:
            with open(performance_log, 'r') as f:
                reader = csv.DictReader(f)
                rows = list(reader)
                # Find the latest entry for this filename
                for row in reversed(rows):
                    if row['filename'] == filename:
                        return {
                            'step1_read_time': float(row['step1_read_time']),
                            'step2_qr_decode_time': float(row['step2_qr_decode_time']),
                            'step3_move_file_time': float(row['step3_move_file_time']),
                            'step4_upload_time': float(row['step4_upload_time']),
                            'step5_sns_time': float(row['step5_sns_time']),
                            'total_time': float(row['total_time']),
                            'file_size_bytes': int(row['file_size_bytes']),
                            'has_qr_code': row['has_qr_code'].lower() == 'true',
                            'exam_id': row['exam_id'],
                            'student_id': row['student_id']
                        }
        except Exception as e:
            print(f"Error parsing performance log: {e}")
        return None
    
    def run_baseline_test(self, num_runs: int = 3):
        """Run baseline performance test."""
        print(f"Starting baseline performance test with {num_runs} runs...")
        
        # Get source images
        images = self.get_source_images()
        if not images:
            print("No images found in source folder!")
            return
            
        print(f"Found {len(images)} images to process")
        
        for run in range(1, num_runs + 1):
            print(f"\n=== Run {run}/{num_runs} ===")
            
            # Initialize processor for each run to avoid state carryover
            processor = QRFileProcessor(self.base_folder)
            
            for img_num, (filename, source_path) in enumerate(images, 1):
                print(f"\nProcessing image {img_num}: {filename}")
                
                # Get file size
                file_size = os.path.getsize(source_path)
                
                # Copy file and measure copy time
                test_start = time.time()
                dest_path, copy_time = self.copy_and_measure(source_path, filename)
                print(f"  Copy time: {copy_time:.4f}s")
                
                # Process the file directly (bypassing the file watcher)
                processing_start = time.time()
                try:
                    processor.process_single_file(dest_path)
                    processing_end = time.time()
                    processing_time = processing_end - processing_start
                    total_time = processing_end - test_start
                    status = "SUCCESS"
                    print(f"  Processing time: {processing_time:.4f}s")
                    print(f"  Total time: {total_time:.4f}s")
                except Exception as e:
                    processing_end = time.time()
                    processing_time = processing_end - processing_start
                    total_time = processing_end - test_start
                    status = f"ERROR: {str(e)}"
                    print(f"  Processing ERROR: {e}")
                    print(f"  Processing time: {processing_time:.4f}s")
                    print(f"  Total time: {total_time:.4f}s")
                
                # Parse detailed timings from performance log
                perf_data = self.parse_performance_log(filename)
                if perf_data:
                    step_timings = {
                        'step1_read': perf_data['step1_read_time'],
                        'step2_qr': perf_data['step2_qr_decode_time'],
                        'step3_move': perf_data['step3_move_file_time'],
                        'step4_upload': perf_data['step4_upload_time'],
                        'step5_sns': perf_data['step5_sns_time'],
                        'has_qr': perf_data['has_qr_code'],
                        'exam_id': perf_data['exam_id'],
                        'student_id': perf_data['student_id']
                    }
                    print(f"  Step 1 (Read): {step_timings['step1_read']:.4f}s")
                    print(f"  Step 2 (QR): {step_timings['step2_qr']:.4f}s")
                    print(f"  Step 3 (Move): {step_timings['step3_move']:.4f}s")
                    print(f"  Step 4 (Upload): {step_timings['step4_upload']:.4f}s")
                    print(f"  Step 5 (SNS): {step_timings['step5_sns']:.4f}s")
                else:
                    step_timings = {
                        'step1_read': 0, 'step2_qr': 0, 'step3_move': 0,
                        'step4_upload': 0, 'step5_sns': 0, 'has_qr': False,
                        'exam_id': '', 'student_id': ''
                    }
                
                # Log results
                with open(self.results_file, 'a', newline='') as f:
                    writer = csv.writer(f)
                    writer.writerow([
                        run, img_num, filename, file_size,
                        f"{copy_time:.4f}", f"{processing_time:.4f}", f"{total_time:.4f}",
                        f"{step_timings['step1_read']:.4f}",
                        f"{step_timings['step2_qr']:.4f}",
                        f"{step_timings['step3_move']:.4f}",
                        f"{step_timings['step4_upload']:.4f}",
                        f"{step_timings['step5_sns']:.4f}",
                        step_timings['has_qr'],
                        step_timings['exam_id'],
                        step_timings['student_id'],
                        status
                    ])
                
                # Small delay between files
                time.sleep(1)
            
            # Wait for all uploads to complete and send SNS messages
            print("\nWaiting for all uploads to complete and SNS messages to be sent...")
            processor.finalize_all_batches()
            print("All batches finalized and SNS messages sent.")
        
        print(f"\nBaseline test completed! Results saved to: {self.results_file}")
        self.print_summary()
    
    def print_summary(self):
        """Print summary of test results."""
        try:
            with open(self.results_file, 'r') as f:
                reader = csv.DictReader(f)
                rows = list(reader)
            
            if not rows:
                print("No results to summarize")
                return
            
            success_rows = [row for row in rows if row['status'] == 'SUCCESS']
            total_times = [float(row['total_time']) for row in success_rows]
            upload_times = [float(row['step4_upload']) for row in success_rows]
            sns_times = [float(row['step5_sns']) for row in success_rows]
            
            print(f"\n=== PERFORMANCE SUMMARY ===")
            print(f"Total files processed: {len(rows)}")
            print(f"Successful: {len(success_rows)}")
            print(f"Failed/Error: {len(rows) - len(success_rows)}")
            
            if total_times:
                print(f"Average total time: {sum(total_times)/len(total_times):.4f}s")
                print(f"Min total time: {min(total_times):.4f}s")
                print(f"Max total time: {max(total_times):.4f}s")
                print(f"Average upload time: {sum(upload_times)/len(upload_times):.4f}s")
                print(f"Average SNS time: {sum(sns_times)/len(sns_times):.4f}s")
                
                # Step-by-step breakdown
                step1_times = [float(row['step1_read']) for row in success_rows]
                step2_times = [float(row['step2_qr']) for row in success_rows]
                step3_times = [float(row['step3_move']) for row in success_rows]
                
                print(f"\n=== STEP BREAKDOWN ===")
                print(f"Average Step 1 (Read): {sum(step1_times)/len(step1_times):.4f}s")
                print(f"Average Step 2 (QR): {sum(step2_times)/len(step2_times):.4f}s")
                print(f"Average Step 3 (Move): {sum(step3_times)/len(step3_times):.4f}s")
                print(f"Average Step 4 (Upload): {sum(upload_times)/len(upload_times):.4f}s")
                print(f"Average Step 5 (SNS): {sum(sns_times)/len(sns_times):.4f}s")
        except Exception as e:
            print(f"Error generating summary: {e}")


@pytest.mark.performance
def test_step_by_step_performance_breakdown():
    """Run baseline performance test with step-by-step breakdown."""
    load_dotenv()
    
    # Configuration
    source_folder = r"D:\GradeChef\RawImage\Batch"
    base_folder = os.getenv("BASE_FOLDER", r"D:\GradeChef\PyhtonApp")
    
    # Validate source folder exists
    if not os.path.exists(source_folder):
        pytest.skip(f"Source folder not found: {source_folder}")
    
    # Check if required credentials are available
    required_env_vars = [
        "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY", "R2_ENDPOINT", "R2_BUCKET",
        "SNS_TOPIC_ARN", "AWS_REGION", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"
    ]
    
    missing_vars = [var for var in required_env_vars if not os.getenv(var)]
    if missing_vars:
        pytest.skip(f"Missing environment variables: {missing_vars}")
    
    # Run the test
    runner = PerformanceTestRunner(source_folder, base_folder)
    runner.setup_test_environment()
    runner.run_baseline_test(num_runs=2)  # Reduced to 2 runs for initial testing


if __name__ == "__main__":
    test_step_by_step_performance_breakdown()