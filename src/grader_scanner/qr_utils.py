import json


def parse_qr_json(raw_qr_data: str | bytes) -> tuple[str | None, str | None]:
    """
    Parse QR code data as JSON and extract exam_id and student_id.

    Args:
        raw_qr_data (str or bytes): The raw data from the QR code.

    Returns:
        tuple: (exam_id, student_id) if found, else (None, None)
    """
    if isinstance(raw_qr_data, bytes):
        raw_qr_data = raw_qr_data.decode("utf-8")

    # Clean up the JSON string by replacing non-breaking spaces and other problematic characters
    raw_qr_data = raw_qr_data.replace('\xa0', ' ')  # Replace non-breaking space
    raw_qr_data = raw_qr_data.replace('Â', '')      # Remove Â character that appears with non-breaking space
    raw_qr_data = raw_qr_data.strip()                # Remove leading/trailing whitespace

    try:
        data = json.loads(raw_qr_data)
        exam_id = data.get("exam_id")
        student_id = data.get("student_id")
        return exam_id, student_id
    except Exception:
        return None, None
