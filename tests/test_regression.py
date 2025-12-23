import os
import shutil
import tempfile
from unittest.mock import MagicMock, patch

import pytest

from grader_scanner.processor import QRFileProcessor


def make_temp_dirs():
    base = tempfile.mkdtemp()
    for sub in ["input", "output", "error", "log"]:
        os.makedirs(os.path.join(base, sub), exist_ok=True)
    return base


@patch.dict(
    os.environ,
    {
        "R2_ACCESS_KEY_ID": "test_key",
        "R2_SECRET_ACCESS_KEY": "test_secret",
        "R2_ENDPOINT": "https://test.r2.cloudflarestorage.com",
        "R2_BUCKET": "test_bucket",
    },
)
@patch("grader_scanner.processor.setup_logging")
@patch("grader_scanner.processor.init_analytics_file")
@patch("grader_scanner.processor.boto3.client")
def test_process_existing_files_empty(mock_boto, mock_analytics, mock_logger):
    base = make_temp_dirs()
    try:
        QRFileProcessor(base)
        print("[PASS] No error when processing empty input folder.")
    except Exception as e:
        print(f"[FAIL] Exception raised for empty input folder: {e}")
        pytest.fail(f"Exception raised for empty input folder: {e}")
    finally:
        shutil.rmtree(base)


@patch.dict(
    os.environ,
    {
        "R2_ACCESS_KEY_ID": "test_key",
        "R2_SECRET_ACCESS_KEY": "test_secret",
        "R2_ENDPOINT": "https://test.r2.cloudflarestorage.com",
        "R2_BUCKET": "test_bucket",
    },
)
@patch("grader_scanner.processor.setup_logging")
@patch("grader_scanner.processor.init_analytics_file")
@patch("grader_scanner.processor.boto3.client")
def test_process_single_file_unreadable(mock_boto, mock_analytics, mock_logger):
    base = make_temp_dirs()
    try:
        processor = QRFileProcessor(base)
        # Create a dummy file that is not an image
        bad_file = os.path.join(base, "input", "bad.txt")
        with open(bad_file, "w") as f:
            f.write("not an image")
        processor.process_single_file(bad_file)
        # Should move to error folder
        error_files = os.listdir(os.path.join(base, "error"))
        if any("bad_error" in f for f in error_files):
            print("[PASS] Unreadable file moved to error folder as expected.")
        else:
            print("[FAIL] Unreadable file not found in error folder.")
            pytest.fail("Unreadable file not found in error folder.")
    finally:
        shutil.rmtree(base)


@patch.dict(
    os.environ,
    {
        "R2_ACCESS_KEY_ID": "test_key",
        "R2_SECRET_ACCESS_KEY": "test_secret",
        "R2_ENDPOINT": "https://test.r2.cloudflarestorage.com",
        "R2_BUCKET": "test_bucket",
    },
)
@patch("grader_scanner.processor.setup_logging")
@patch("grader_scanner.processor.init_analytics_file")
@patch("grader_scanner.processor.boto3.client")
def test_r2_upload_method(mock_boto_client, mock_analytics, mock_logger):
    """Test that the upload_file_to_r2 method properly calls the R2 client."""
    base = make_temp_dirs()
    try:
        mock_r2_client = MagicMock()
        mock_boto_client.return_value = mock_r2_client
        processor = QRFileProcessor(base)

        # Create a test file to upload
        test_file = os.path.join(base, "test_upload.txt")
        with open(test_file, "w") as f:
            f.write("test content")

        # Test the upload method directly
        test_key = "test_exam/test_student/test_upload.txt"
        processor.upload_file_to_r2(test_file, test_key)

        # Verify the R2 client was called with correct parameters
        mock_r2_client.upload_file.assert_called_once_with(
            test_file, processor.r2_bucket, test_key
        )
        print("[PASS] R2 client upload_file called with correct parameters.")

    finally:
        shutil.rmtree(base)


def test_r2_integration():
    import boto3
    import botocore
    from dotenv import load_dotenv

    load_dotenv()
    r2_access_key = os.getenv("R2_ACCESS_KEY_ID")
    r2_secret_key = os.getenv("R2_SECRET_ACCESS_KEY")
    r2_endpoint = os.getenv("R2_ENDPOINT")
    r2_bucket = os.getenv("R2_BUCKET")
    if not all([r2_access_key, r2_secret_key, r2_endpoint, r2_bucket]):
        print(
            "[SKIP] R2 credentials not set in environment. Skipping R2 integration test."
        )
        pytest.skip("R2 credentials not set in environment")
    config = botocore.config.Config(connect_timeout=5, read_timeout=10)
    r2_client = boto3.client(
        "s3",
        endpoint_url=r2_endpoint,
        aws_access_key_id=r2_access_key,
        aws_secret_access_key=r2_secret_key,
        region_name="auto",
        config=config,
    )
    test_file = "r2_test_upload.txt"
    with open(test_file, "w") as f:
        f.write("R2 test upload!")
    try:
        r2_client.upload_file(test_file, r2_bucket, "r2_test_upload.txt")
        print(f"[PASS] Successfully uploaded {test_file} to R2 bucket {r2_bucket}.")
    except botocore.exceptions.ConnectTimeoutError:
        print(
            "[SKIP] Network timeout: Could not connect to R2 endpoint. Skipping R2 integration test."
        )
        pytest.skip("Network timeout: Could not connect to R2 endpoint.")
    except Exception as e:
        print(f"[FAIL] R2 upload failed: {e}")
        pytest.fail(f"R2 upload failed: {e}")
    finally:
        os.remove(test_file)


# More regression tests can be added for QR decode, S3 upload, etc., using mocks.


@patch.dict(
    os.environ,
    {
        "R2_ACCESS_KEY_ID": "test_key",
        "R2_SECRET_ACCESS_KEY": "test_secret",
        "R2_ENDPOINT": "https://test.r2.cloudflarestorage.com",
        "R2_BUCKET": "test_bucket",
        "SNS_TOPIC_ARN": "arn:aws:sns:us-east-1:123456789012:GradeChef-Notifications",
        "AWS_REGION": "us-east-1",
    },
)
@patch("grader_scanner.processor.setup_logging")
@patch("grader_scanner.processor.init_analytics_file")
@patch("grader_scanner.processor.boto3.client")
def test_sns_message_sending_enabled(mock_boto_client, mock_analytics, mock_logger):
    """Test that SNS message is sent when SNS is configured."""
    base = make_temp_dirs()
    try:
        # Mock both R2 and SNS clients
        mock_r2_client = MagicMock()
        mock_sns_client = MagicMock()
        mock_boto_client.side_effect = [mock_r2_client, mock_sns_client]

        processor = QRFileProcessor(base)

        # Verify SNS client was created
        assert processor.sns_client is not None
        assert processor.sns_topic_arn == "arn:aws:sns:us-east-1:123456789012:GradeChef-Notifications"

        # Test sending SNS message
        qr_data = '{"exam_id": "test_exam_123", "student_id": "test_student_456"}'
        processor.qr_filenames[qr_data] = ["test_file_1.png", "test_file_2.png"]

        processor.send_sns_message("test_exam_123", "test_student_456", qr_data)

        # Verify SNS publish was called
        mock_sns_client.publish.assert_called_once()
        call_args = mock_sns_client.publish.call_args

        # Verify message structure
        message_arg = call_args[1]['Message']
        import json
        message_data = json.loads(message_arg)

        assert message_data["exam_id"] == "test_exam_123"
        assert message_data["student_id"] == "test_student_456"
        assert message_data["filenames"] == ["test_file_1.png", "test_file_2.png"]

        # Verify topic ARN
        assert call_args[1]['TopicArn'] == "arn:aws:sns:us-east-1:123456789012:GradeChef-Notifications"

        print("[PASS] SNS message sent with correct structure when SNS is enabled.")

    finally:
        shutil.rmtree(base)


@patch.dict(
    os.environ,
    {
        "R2_ACCESS_KEY_ID": "test_key",
        "R2_SECRET_ACCESS_KEY": "test_secret",
        "R2_ENDPOINT": "https://test.r2.cloudflarestorage.com",
        "R2_BUCKET": "test_bucket",
        # SNS not configured
    },
)
@patch("grader_scanner.processor.setup_logging")
@patch("grader_scanner.processor.init_analytics_file")
@patch("grader_scanner.processor.boto3.client")
def test_sns_message_sending_disabled(mock_boto_client, mock_analytics, mock_logger):
    """Test that SNS message is not sent when SNS is not configured."""
    base = make_temp_dirs()
    try:
        mock_r2_client = MagicMock()
        # Only return R2 client, SNS client should not be created
        mock_boto_client.return_value = mock_r2_client

        processor = QRFileProcessor(base)

        # Verify SNS client was not created
        assert processor.sns_client is None
        assert processor.sns_topic_arn is None or processor.sns_topic_arn == ""

        # Test sending SNS message (should not actually send)
        qr_data = '{"exam_id": "test_exam_123", "student_id": "test_student_456"}'
        processor.qr_filenames[qr_data] = ["test_file_1.png"]

        processor.send_sns_message("test_exam_123", "test_student_456", qr_data)

        # Verify only R2 client was called (not SNS)
        assert mock_boto_client.call_count == 1  # Only R2 client

        print("[PASS] SNS message not sent when SNS is disabled.")

    finally:
        shutil.rmtree(base)


@patch.dict(
    os.environ,
    {
        "R2_ACCESS_KEY_ID": "test_key",
        "R2_SECRET_ACCESS_KEY": "test_secret",
        "R2_ENDPOINT": "https://test.r2.cloudflarestorage.com",
        "R2_BUCKET": "test_bucket",
        "SNS_TOPIC_ARN": "arn:aws:sns:us-east-1:123456789012:GradeChef-Notifications",
        "AWS_REGION": "us-east-1",
    },
)
@patch("grader_scanner.processor.setup_logging")
@patch("grader_scanner.processor.init_analytics_file")
@patch("grader_scanner.processor.boto3.client")
def test_sns_message_error_handling(mock_boto_client, mock_analytics, mock_logger):
    """Test that SNS errors don't break the processing flow."""
    base = make_temp_dirs()
    try:
        # Mock both R2 and SNS clients
        mock_r2_client = MagicMock()
        mock_sns_client = MagicMock()
        mock_sns_client.publish.side_effect = Exception("SNS publish failed")
        mock_boto_client.side_effect = [mock_r2_client, mock_sns_client]

        processor = QRFileProcessor(base)

        # Test sending SNS message that will fail
        qr_data = '{"exam_id": "test_exam_123", "student_id": "test_student_456"}'
        processor.qr_filenames[qr_data] = ["test_file_1.png"]

        # This should not raise an exception
        processor.send_sns_message("test_exam_123", "test_student_456", qr_data)

        # Verify SNS publish was attempted
        mock_sns_client.publish.assert_called_once()

        print("[PASS] SNS error handling works correctly - exceptions don't break flow.")

    finally:
        shutil.rmtree(base)


@patch.dict(
    os.environ,
    {
        "R2_ACCESS_KEY_ID": "test_key",
        "R2_SECRET_ACCESS_KEY": "test_secret",
        "R2_ENDPOINT": "https://test.r2.cloudflarestorage.com",
        "R2_BUCKET": "test_bucket",
        "SNS_TOPIC_ARN": "arn:aws:sns:us-east-1:123456789012:GradeChef-Notifications",
        "AWS_REGION": "us-east-1",
    },
)
@patch("grader_scanner.processor.setup_logging")
@patch("grader_scanner.processor.init_analytics_file")
@patch("grader_scanner.processor.boto3.client")
def test_sns_filename_tracking(mock_boto_client, mock_analytics, mock_logger):
    """Test that filenames are properly tracked for SNS messages."""
    base = make_temp_dirs()
    try:
        # Mock both R2 and SNS clients
        mock_r2_client = MagicMock()
        mock_sns_client = MagicMock()
        mock_boto_client.side_effect = [mock_r2_client, mock_sns_client]

        processor = QRFileProcessor(base)

        # Simulate processing multiple files with same QR code
        qr_data = '{"exam_id": "test_exam_123", "student_id": "test_student_456"}'

        # Add filenames as they would be added during processing
        processor.qr_filenames.setdefault(qr_data, [])
        processor.qr_filenames[qr_data].append("test_student_456_1.png")
        processor.qr_filenames[qr_data].append("test_student_456_2.png")
        processor.qr_filenames[qr_data].append("test_student_456_3.png")

        # Send SNS message
        processor.send_sns_message("test_exam_123", "test_student_456", qr_data)

        # Verify message contains all filenames
        call_args = mock_sns_client.publish.call_args
        message_arg = call_args[1]['Message']
        import json
        message_data = json.loads(message_arg)

        expected_filenames = ["test_student_456_1.png", "test_student_456_2.png", "test_student_456_3.png"]
        assert message_data["filenames"] == expected_filenames

        print("[PASS] SNS message contains all tracked filenames.")

    finally:
        shutil.rmtree(base)
