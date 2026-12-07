from __future__ import annotations

import argparse
import multiprocessing as mp
import os
import queue
import signal
import threading
import time
import traceback
from pathlib import Path
from typing import Any

from .config import PipelineConfig, WorkerSpec, load_config
from .logging_utils import configure_logging
from .protocol import PROTOCOL_VERSION, failure, recv_message, send_message, success
from .scheduler import FairScheduler
from .schemas import infer_outputs
from .security import ensure_auth_key
from .transport import cleanup_transport, connect, prepare_listener
from .worker import worker_main


class PipelineServer:
    def __init__(self, config: PipelineConfig) -> None:
        self.config = config
        if config.protocol_version != PROTOCOL_VERSION:
            raise ValueError(
                f"Configured protocol_version {config.protocol_version} does not match implementation {PROTOCOL_VERSION}"
            )
        self.logger = configure_logging(config.log_file)
        self.authkey = ensure_auth_key(config.auth_key_file)
        self.context = mp.get_context("spawn")
        self.worker_queues = {spec.worker_id: self.context.Queue() for spec in config.workers}
        self.worker_result_queues = {spec.worker_id: self.context.Queue() for spec in config.workers}
        self.scheduler = FairScheduler(
            self.worker_queues,
            config.max_pending_per_worker,
            config.max_total_pending,
        )
        self.processes: dict[str, mp.Process] = {}
        self.restart_counts = {spec.worker_id: 0 for spec in config.workers}
        self.specs = {spec.worker_id: spec for spec in config.workers}
        self.started_at = time.time()
        self.stop_event = threading.Event()
        self.listener = None
        self.monitor_thread = threading.Thread(target=self._monitor_workers, name="pipeline-monitor", daemon=True)
        self.bridge_threads: list[threading.Thread] = []
        for worker_id, result_queue in self.worker_result_queues.items():
            self._start_result_bridge(worker_id, result_queue)

    def _worker_config(self) -> dict[str, Any]:
        return {
            "cuda_memory_fraction": self.config.cuda_memory_fraction,
            "cuda_warmup": self.config.cuda_warmup,
            "checksum_algorithm": self.config.checksum_algorithm,
        }

    def _start_result_bridge(self, worker_id: str, result_queue) -> None:
        thread = threading.Thread(
            target=self._bridge_results,
            args=(worker_id, result_queue),
            name=f"pipeline-result-bridge-{worker_id}",
            daemon=True,
        )
        thread.start()
        self.bridge_threads.append(thread)

    def _bridge_results(self, worker_id: str, result_queue) -> None:
        while not self.stop_event.is_set():
            try:
                message = result_queue.get(timeout=0.5)
            except queue.Empty:
                continue
            except (EOFError, OSError, ValueError):
                return
            if message is None:
                return
            if str(message.get("worker_id", "")) != worker_id:
                continue
            self.scheduler.publish_result(message)

    @staticmethod
    def _close_queue_safely(value, is_writer: bool) -> None:
        try:
            if is_writer:
                value.cancel_join_thread()
        except Exception:
            pass
        try:
            value.close()
        except Exception:
            pass

    def _replace_worker_channels(self, worker_id: str) -> None:
        old_job = self.worker_queues[worker_id]
        old_result = self.worker_result_queues[worker_id]
        self._close_queue_safely(old_job, is_writer=True)
        self._close_queue_safely(old_result, is_writer=False)
        new_job = self.context.Queue()
        new_result = self.context.Queue()
        self.worker_queues[worker_id] = new_job
        self.worker_result_queues[worker_id] = new_result
        self.scheduler.replace_worker_queue(worker_id, new_job)
        self._start_result_bridge(worker_id, new_result)

    def _start_worker(self, spec: WorkerSpec) -> None:
        log_path = self.config.log_file.parent / f"worker_{spec.worker_id}.log"
        process = self.context.Process(
            target=worker_main,
            name=f"pipeline-{spec.worker_id}",
            args=(
                spec.worker_id,
                spec.backend,
                spec.device_index,
                self.worker_queues[spec.worker_id],
                self.worker_result_queues[spec.worker_id],
                self._worker_config(),
                str(log_path),
            ),
        )
        process.start()
        self.processes[spec.worker_id] = process
        self.logger.info("Started worker %s pid=%s", spec.worker_id, process.pid)

    def start_workers(self) -> None:
        for spec in self.config.workers:
            self._start_worker(spec)
        self.monitor_thread.start()

    def _monitor_workers(self) -> None:
        while not self.stop_event.wait(1.0):
            for worker_id, process in list(self.processes.items()):
                if process.is_alive():
                    continue
                try:
                    process.join(timeout=0.1)
                except Exception:
                    pass
                exitcode = process.exitcode
                self.scheduler.fail_worker_jobs(worker_id, f"Worker {worker_id} exited with code {exitcode}")
                if self.restart_counts[worker_id] >= self.config.worker_restart_limit:
                    self.logger.error("Worker %s restart limit reached", worker_id)
                    continue
                self.restart_counts[worker_id] += 1
                self.scheduler.mark_restart(worker_id)
                self._replace_worker_channels(worker_id)
                self.logger.warning(
                    "Restarting worker %s (%s/%s)",
                    worker_id,
                    self.restart_counts[worker_id],
                    self.config.worker_restart_limit,
                )
                self._start_worker(self.specs[worker_id])

    def _validate_request(self, message: dict[str, Any]) -> tuple[str, str]:
        req_id = str(message.get("request_id", ""))
        action = str(message.get("action", ""))
        if int(message.get("protocol", -1)) != PROTOCOL_VERSION:
            raise ValueError(f"Protocol mismatch: expected {PROTOCOL_VERSION}")
        if not req_id:
            raise ValueError("request_id is required")
        if not action:
            raise ValueError("action is required")
        return req_id, action

    def _handle_message(self, message: dict[str, Any]) -> dict[str, Any]:
        req_id, action = self._validate_request(message)
        if action == "ping":
            return success(req_id, service=self.config.service_name, uptime_seconds=time.time() - self.started_at)
        if action == "status":
            return success(
                req_id,
                service=self.config.service_name,
                pid=os.getpid(),
                uptime_seconds=time.time() - self.started_at,
                scheduler=self.scheduler.status(),
            )
        if action == "shutdown":
            self.stop_event.set()
            threading.Thread(target=self._wake_listener, name="pipeline-shutdown-wakeup", daemon=True).start()
            return success(req_id, stopping=True)
        if action != "execute":
            return failure(req_id, "unsupported_action", f"Unsupported action: {action}")

        inputs = list(message.get("inputs") or [])
        outputs = list(message.get("outputs") or [])
        if not inputs or not outputs:
            return failure(req_id, "invalid_request", "execute requires input and output descriptors")
        estimated_bytes = sum(int(item.get("nbytes", 0)) for item in inputs + outputs) * 2
        if estimated_bytes <= 0 or estimated_bytes > self.config.max_job_bytes:
            return failure(
                req_id,
                "job_too_large",
                f"Estimated job size {estimated_bytes} exceeds limit {self.config.max_job_bytes}",
            )

        operation = str(message.get("operation", ""))
        options = dict(message.get("options") or {})
        try:
            expected_outputs = infer_outputs(operation, inputs, options)
        except Exception as exc:
            return failure(req_id, "invalid_operation", str(exc))
        if len(expected_outputs) != len(outputs):
            return failure(req_id, "invalid_outputs", "Output descriptor count does not match operation schema")
        for expected, actual in zip(expected_outputs, outputs):
            actual_shape = [int(x) for x in actual.get("shape", [])]
            actual_dtype = str(actual.get("dtype", ""))
            if actual_shape != list(expected["shape"]) or actual_dtype != str(expected["dtype"]):
                return failure(
                    req_id,
                    "invalid_outputs",
                    f"Output descriptor {actual_shape}/{actual_dtype} does not match "
                    f"expected {expected['shape']}/{expected['dtype']}",
                )

        timeout = float(message.get("timeout_seconds", self.config.default_timeout_seconds))
        if not 0.1 <= timeout <= 86400.0:
            return failure(req_id, "invalid_timeout", "timeout_seconds must be between 0.1 and 86400")
        job = {
            "job_id": req_id,
            "operation": operation,
            "inputs": inputs,
            "outputs": outputs,
            "options": options,
            "estimated_bytes": estimated_bytes,
        }
        requested_worker = message.get("worker_id")
        try:
            result = self.scheduler.submit(
                job,
                client_id=str(message.get("client_id") or "anonymous"),
                requested_worker=str(requested_worker) if requested_worker else None,
                timeout=timeout,
            )
        except TimeoutError as exc:
            return failure(req_id, "timeout", str(exc))
        except Exception as exc:
            return failure(req_id, "queue_error", str(exc))

        if not result.get("ok"):
            return failure(
                req_id,
                "worker_error",
                str(result.get("error", "Worker failed")),
                worker_id=result.get("worker_id"),
            )
        return success(
            req_id,
            worker_id=result.get("worker_id"),
            runtime_seconds=result.get("runtime_seconds"),
            output_checksums=result.get("output_checksums"),
            memory=result.get("memory"),
        )

    def _wake_listener(self) -> None:
        try:
            wake = connect(self.config, self.authkey)
            wake.close()
        except Exception:
            pass

    def _serve_connection(self, conn) -> None:
        try:
            message = recv_message(conn, self.config.max_message_bytes)
            try:
                response = self._handle_message(message)
            except Exception as exc:
                req_id = str(message.get("request_id", "unknown"))
                self.logger.error("Request failed: %s\n%s", exc, traceback.format_exc())
                response = failure(req_id, "internal_error", f"{type(exc).__name__}: {exc}")
            send_message(conn, response)
        except Exception as exc:
            self.logger.warning("Connection failed: %s", exc)
        finally:
            try:
                conn.close()
            except Exception:
                pass

    def serve(self) -> int:
        self.config.pid_file.parent.mkdir(parents=True, exist_ok=True)
        self.config.pid_file.write_text(str(os.getpid()), encoding="ascii")
        self.start_workers()
        self.listener = prepare_listener(self.config, self.authkey)
        self.logger.info("Service listening")
        try:
            while not self.stop_event.is_set():
                try:
                    conn = self.listener.accept()
                except (OSError, EOFError):
                    if self.stop_event.is_set():
                        break
                    raise
                threading.Thread(target=self._serve_connection, args=(conn,), daemon=True).start()
        finally:
            self.shutdown()
        return 0

    def shutdown(self) -> None:
        self.stop_event.set()
        try:
            if self.listener is not None:
                self.listener.close()
        except Exception:
            pass
        for q in self.worker_queues.values():
            try:
                q.put_nowait(None)
            except Exception:
                pass
        for process in self.processes.values():
            process.join(timeout=5.0)
            if process.is_alive():
                process.terminate()
                process.join(timeout=2.0)
        self.scheduler.stop()
        for q in self.worker_queues.values():
            self._close_queue_safely(q, is_writer=True)
        for q in self.worker_result_queues.values():
            self._close_queue_safely(q, is_writer=False)
        try:
            self.config.pid_file.unlink()
        except FileNotFoundError:
            pass
        cleanup_transport(self.config)
        self.logger.info("Service stopped")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Neutral Compute Pipeline background service")
    parser.add_argument("--config", default="config.json")
    args = parser.parse_args(argv)
    config = load_config(args.config)
    server = PipelineServer(config)

    def stop_handler(*_args):
        server.stop_event.set()
        try:
            if server.listener is not None:
                server.listener.close()
        except Exception:
            pass

    signal.signal(signal.SIGTERM, stop_handler)
    if hasattr(signal, "SIGINT"):
        signal.signal(signal.SIGINT, stop_handler)
    return server.serve()


if __name__ == "__main__":
    raise SystemExit(main())
