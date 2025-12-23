from typing import Any

from botocore.exceptions import ClientError


def upload_file_to_s3(
    s3_client: Any, bucket: str, file_path: str, s3_key: str, logger: Any
) -> None:
    try:
        s3_client.upload_file(file_path, bucket, s3_key)
        logger.info(f"Uploaded {file_path} to S3 bucket {bucket} with key {s3_key}")
    except ClientError as e:
        logger.error(f"Failed to upload {file_path} to S3: {e}")
        raise e


def upload_file_to_r2(
    s3_client: Any, bucket: str, file_path: str, r2_key: str, logger: Any
) -> bool:
    """
    Upload a file to R2 (Cloudflare's S3-compatible storage).

    Args:
        s3_client: Boto3 S3 client configured for R2
        bucket: R2 bucket name
        file_path: Local file path to upload
        r2_key: Key/path in R2 bucket
        logger: Logger instance for logging

    Returns:
        bool: True if upload successful, False otherwise
    """
    try:
        s3_client.upload_file(file_path, bucket, r2_key)
        logger.info(f"Successfully uploaded {file_path} to R2 bucket {bucket} with key {r2_key}")
        return True
    except ClientError as e:
        logger.error(f"Failed to upload {file_path} to R2: {e}")
        return False
    except Exception as e:
        logger.error(f"Unexpected error uploading {file_path} to R2: {e}")
        return False
