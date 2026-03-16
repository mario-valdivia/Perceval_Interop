# MIT License
#
# Copyright (c) 2025 Quandela
#
# Permission is hereby granted, free of charge, to any person obtaining a copy
# of this software and associated documentation files (the "Software"), to deal
# in the Software without restriction, including without limitation the rights
# to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
# copies of the Software, and to permit persons to whom the Software is
# furnished to do so, subject to the following conditions:
#
# The above copyright notice and this permission notice shall be included in all
# copies or substantial portions of the Software.
#
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
# IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
# FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
# AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
# LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
# OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
# SOFTWARE.

from __future__ import annotations

import json
import os
from typing import Any

from mqss_client import CircuitJobRequest, JobStatus as MQSSJobStatus, MQSSClient

from perceval import ISession, PROVIDER_LIST, RemoteProcessor
from perceval.runtime.remote_processor import PERFS_KEY
from perceval.serialization import serialize
from perceval.utils.logging import channel, get_logger


class RPCHandler:
    def __init__(
        self,
        platform_name: str,
        token: str,
        base_url: str | None = None,
        *,
        hpcqc: bool | None = None,
        circuit_format: str = "perceval",
        available_commands: list[str] | None = None,
        platform_type: str = "simulator",
        queued: bool = False,
        no_modify: bool = True,
    ):
        is_hpcqc_env = os.getenv("MQSS_HPCQC_ENV", "False").lower() in ("true", "1", "t")
        self.name = platform_name
        self.proxies = None
        self.url = base_url
        self.token = token
        self._circuit_format = circuit_format
        self._available_commands = available_commands or ["probs", "sample_count", "samples"]
        self._platform_type = platform_type
        self._queued = queued
        self._no_modify = no_modify
        self._client = MQSSClient(
            token=token,
            base_url=base_url,
            is_hpc=hpcqc if hpcqc is not None else is_hpcqc_env,
        )
        self._job_requests: dict[str, CircuitJobRequest] = {}

    def fetch_platform_details(self) -> dict[str, Any]:
        resource = self._client.get_resource_info(self.name)
        waiting_jobs = self._client.get_num_pending_jobs(self.name)

        specs = {
            "name": self.name,
            "available_commands": self._available_commands,
            "mqss": {
                "resource_name": self.name,
                "online": None if resource is None else resource.online,
                "qubits": None if resource is None else resource.qubits,
                "connectivity": None if resource is None else resource.connectivity,
                "instructions": None if resource is None else resource.instructions,
            },
        }

        return {
            "specs": specs,
            PERFS_KEY: {"waiting_jobs": waiting_jobs},
            "status": "available" if resource is None or resource.online else "unavailable",
            "type": self._platform_type,
        }

    def create_job(self, payload: dict[str, Any]) -> str:
        job_payload = payload["payload"] if "payload" in payload else payload
        job_request = CircuitJobRequest(
            circuits=json.dumps([json.dumps(job_payload)]),
            circuit_format=self._circuit_format,
            resource_name=self.name,
            shots=self._extract_shots(job_payload),
            no_modify=self._no_modify,
            queued=self._queued,
        )
        job_id = self._client.submit_job(job_request)
        self._job_requests[job_id] = job_request
        return job_id

    def get_job_results(self, job_id: str) -> dict[str, str]:
        result = self._client.wait_for_job_result(job_id, self._get_job_request(job_id))
        payload = self._normalize_result_payload(result.counts if result is not None else None)
        return {"results": json.dumps(serialize(payload))}

    def get_job_status(self, job_id: str) -> dict[str, str]:
        mqss_status = self._client.job_status(job_id, self._get_job_request(job_id))
        return {"status": self._map_status(mqss_status)}

    def rerun_job(self, job_id: str) -> str:
        raise NotImplementedError("rerun_job is not implemented for MQSS Remote Processors")

    def cancel_job(self, job_id: str) -> None:
        self._client.cancel_job(job_id, self._get_job_request(job_id))

    def _extract_shots(self, payload: dict[str, Any]) -> int:
        for key in ("max_shots", "shots", "count"):
            value = payload.get(key)
            if isinstance(value, int) and value > 0:
                return value
        max_samples = payload.get("max_samples")
        if isinstance(max_samples, int) and max_samples > 0:
            return max_samples
        return 1024

    def _get_job_request(self, job_id: str) -> CircuitJobRequest:
        if job_id not in self._job_requests:
            # MQSS only uses the request type to route status/result/cancel calls.
            # Rebuild a minimal circuit request so persisted RemoteJob.resume() can work.
            self._job_requests[job_id] = CircuitJobRequest(
                circuits="[]",
                circuit_format=self._circuit_format,
                resource_name=self.name,
                shots=0,
                no_modify=self._no_modify,
                queued=self._queued,
            )
        return self._job_requests[job_id]

    @staticmethod
    def _map_status(status: MQSSJobStatus) -> str:
        if status in (MQSSJobStatus.PENDING, MQSSJobStatus.WAITING):
            return "waiting"
        if status == MQSSJobStatus.COMPLETED:
            return "completed"
        if status == MQSSJobStatus.CANCELLED:
            return "canceled"
        if status == MQSSJobStatus.FAILED:
            return "error"
        return "unknown"

    @staticmethod
    def _normalize_result_payload(result_payload: Any) -> dict[str, Any]:
        if isinstance(result_payload, str):
            result_payload = json.loads(result_payload)

        if isinstance(result_payload, dict) and (
            "results" in result_payload or "results_list" in result_payload or "job_context" in result_payload
        ):
            return result_payload

        return {"results": result_payload}


class MQSSSession(ISession):
    """
    Perceval session using ``mqss-client`` as transport instead of Perceval's HTTP RPC layer.

    This assumes the selected MQSS resource accepts serialized Perceval payloads through a
    ``CircuitJobRequest`` with ``circuit_format="perceval"`` and returns serialized Perceval
    results in its job result payload.
    """

    def __init__(
        self,
        platform_name: str,
        token: str,
        base_url: str | None = None,
        *,
        hpcqc: bool | None = None,
        circuit_format: str = "perceval",
        available_commands: list[str] | None = None,
        platform_type: str = "simulator",
        queued: bool = False,
        no_modify: bool = True,
    ):
        self._rpc_handler = RPCHandler(
            platform_name,
            token,
            base_url,
            hpcqc=hpcqc,
            circuit_format=circuit_format,
            available_commands=available_commands,
            platform_type=platform_type,
            queued=queued,
            no_modify=no_modify,
        )
        get_logger().info(f"Creating MQSS Session to {base_url}", channel.general)

    def build_remote_processor(self) -> RemoteProcessor:
        return RemoteProcessor(rpc_handler=self._rpc_handler)


PROVIDER_LIST["MQSS"] = MQSSSession
