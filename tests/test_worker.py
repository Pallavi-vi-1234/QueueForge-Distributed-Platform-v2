
import pytest

from workers.worker import execute_job


def test_process_file_success():
    job = {
        "task_name": "process_file",
        "payload": {"filename": "sample.pdf"}
    }

    result = execute_job(job)

    assert result["filename"] == "sample.pdf"
    assert result["message"] == "File processing demo completed"


def test_process_file_missing_filename():
    job = {
        "task_name": "process_file",
        "payload": {}
    }

    with pytest.raises(ValueError, match="Filename is required"):
        execute_job(job)


def test_unsupported_task():
    job = {
        "task_name": "invalid_task",
        "payload": {}
    }

    with pytest.raises(ValueError, match="Unsupported task"):
        execute_job(job)
