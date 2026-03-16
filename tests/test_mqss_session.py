import importlib.util
import json
import pathlib
import sys
import types
from dataclasses import dataclass
from enum import Enum


def _load_mqss_session_module():
    module_name = "_test_mqss_session_module"
    module_path = pathlib.Path(__file__).resolve().parents[1] / "perceval_interop" / "mqss" / "mqss_session.py"

    fake_mqss = types.ModuleType("mqss_client")

    class FakeJobStatus(str, Enum):
        PENDING = "PENDING"
        WAITING = "WAITING"
        FAILED = "FAILED"
        COMPLETED = "COMPLETED"
        CANCELLED = "CANCELLED"

    @dataclass
    class FakeCircuitJobRequest:
        circuits: str
        circuit_format: str
        resource_name: str
        shots: int
        no_modify: bool
        queued: bool

    @dataclass
    class FakeResult:
        counts: object

    class FakeMQSSClient:
        instances = []

        def __init__(self, token, base_url, is_hpc=False):
            self.token = token
            self.base_url = base_url
            self.is_hpc = is_hpc
            self.submitted = []
            self.cancelled = []
            FakeMQSSClient.instances.append(self)

        def get_resource_info(self, name):
            return types.SimpleNamespace(
                name=name,
                online=True,
                qubits=12,
                connectivity=[[0, 1]],
                instructions=[("cz", None)],
            )

        def get_num_pending_jobs(self, name):
            assert name == "sim:mqss"
            return 4

        def submit_job(self, job_request):
            self.submitted.append(job_request)
            return "job-123"

        def job_status(self, uuid, job_request):
            assert uuid == "job-123"
            assert isinstance(job_request, FakeCircuitJobRequest)
            return FakeJobStatus.COMPLETED

        def wait_for_job_result(self, uuid, job_request):
            assert uuid == "job-123"
            assert isinstance(job_request, FakeCircuitJobRequest)
            return FakeResult({"results": {"counts": {"|1,0>": 2}}})

        def cancel_job(self, uuid, job_request):
            self.cancelled.append((uuid, job_request))

    fake_mqss.CircuitJobRequest = FakeCircuitJobRequest
    fake_mqss.JobStatus = FakeJobStatus
    fake_mqss.MQSSClient = FakeMQSSClient

    fake_perceval = types.ModuleType("perceval")
    fake_perceval.ISession = type("ISession", (), {})
    fake_perceval.PROVIDER_LIST = {}

    class FakeRemoteProcessor:
        def __init__(self, rpc_handler):
            self.rpc_handler = rpc_handler

    fake_perceval.RemoteProcessor = FakeRemoteProcessor

    fake_remote_processor = types.ModuleType("perceval.runtime.remote_processor")
    fake_remote_processor.PERFS_KEY = "perfs"

    fake_serialization = types.ModuleType("perceval.serialization")
    fake_serialization.serialize = lambda obj: obj

    fake_logging = types.ModuleType("perceval.utils.logging")
    fake_logging.channel = types.SimpleNamespace(general="general")
    fake_logging.get_logger = lambda: types.SimpleNamespace(info=lambda *args, **kwargs: None)

    old_modules = {}
    for name, module in {
        "mqss_client": fake_mqss,
        "perceval": fake_perceval,
        "perceval.runtime.remote_processor": fake_remote_processor,
        "perceval.serialization": fake_serialization,
        "perceval.utils.logging": fake_logging,
    }.items():
        old_modules[name] = sys.modules.get(name)
        sys.modules[name] = module

    try:
        spec = importlib.util.spec_from_file_location(module_name, module_path)
        module = importlib.util.module_from_spec(spec)
        assert spec.loader is not None
        spec.loader.exec_module(module)
        return module, FakeMQSSClient
    finally:
        for name, module in old_modules.items():
            if module is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = module


def test_mqss_rpc_handler_translates_jobs_and_results():
    module, fake_client_cls = _load_mqss_session_module()
    handler = module.RPCHandler("sim:mqss", "token", "https://mqss.example")

    platform_details = handler.fetch_platform_details()
    assert platform_details["status"] == "available"
    assert platform_details["type"] == "simulator"
    assert platform_details["perfs"] == {"waiting_jobs": 4}
    assert platform_details["specs"]["mqss"]["qubits"] == 12

    job_id = handler.create_job({"payload": {"command": "sample_count", "max_shots": 256}})
    assert job_id == "job-123"

    client = fake_client_cls.instances[-1]
    submitted = client.submitted[0]
    assert submitted.resource_name == "sim:mqss"
    assert submitted.circuit_format == "perceval"
    assert submitted.shots == 256
    assert json.loads(submitted.circuits) == [json.dumps({"command": "sample_count", "max_shots": 256})]

    assert handler.get_job_status(job_id) == {"status": "completed"}
    assert json.loads(handler.get_job_results(job_id)["results"]) == {"results": {"counts": {"|1,0>": 2}}}


def test_mqss_rpc_handler_can_resume_unknown_job_id():
    module, fake_client_cls = _load_mqss_session_module()
    handler = module.RPCHandler("sim:mqss", "token", "https://mqss.example")

    assert handler.get_job_status("job-123") == {"status": "completed"}
    assert json.loads(handler.get_job_results("job-123")["results"]) == {"results": {"counts": {"|1,0>": 2}}}

    client = fake_client_cls.instances[-1]
    assert client.cancelled == []
    handler.cancel_job("job-123")
    assert client.cancelled[0][0] == "job-123"
