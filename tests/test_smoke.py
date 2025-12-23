import os
from unittest.mock import MagicMock, patch

import pytest


def test_main_runs(caplog):
    """Test that main() starts up correctly without running the infinite loop."""
    # Skip this test if running in CI to avoid any potential hanging
    if os.environ.get("CI"):
        pytest.skip("Skipping infinite loop test in CI environment")

    from grader_scanner.app import main

    with (
        caplog.at_level("INFO"),
        patch.dict(
            os.environ,
            {
                "R2_ACCESS_KEY_ID": "test_key",
                "R2_SECRET_ACCESS_KEY": "test_secret",
                "R2_ENDPOINT": "https://test.r2.cloudflarestorage.com",
                "R2_BUCKET": "test_bucket",
            },
        ),
        patch("grader_scanner.app.Observer") as mock_observer_class,
        patch("grader_scanner.processor.setup_logging") as mock_logging,
        patch("grader_scanner.processor.init_analytics_file"),
        patch("grader_scanner.processor.boto3.client"),
        patch("time.sleep", side_effect=KeyboardInterrupt("Test exit")),
    ):
        # Set up mocks
        mock_observer = MagicMock()
        mock_observer_class.return_value = mock_observer
        mock_logger = MagicMock()
        mock_logging.return_value = mock_logger

        # Call main() - should exit due to mocked KeyboardInterrupt
        main()

        # Verify observer was started and stopped
        mock_observer.start.assert_called_once()
        mock_observer.stop.assert_called_once()

    # Check that monitoring message was logged
    assert "Monitoring folder" in caplog.text


def test_app_imports():
    """Simple test to verify the app module can be imported."""
    from grader_scanner import app

    assert hasattr(app, "main")
    assert callable(app.main)
