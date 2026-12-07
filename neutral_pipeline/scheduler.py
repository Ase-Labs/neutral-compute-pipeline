from __future__ import annotations

import collections
import queue
import threading
import time
from dataclasses import dataclass, field
from multiprocessing.queues import Queue as MPQueue
from typing import Any


@dataclass
class PendingJob:
    job: dict[str, Any]
    client_id: str
    requested_worker: str | None
    event: threading.Event = field(default_factory=threading.Event)
    result: dict[str, Any] | None = None
    cancelled: bool = False


class FairScheduler:
    def __init__(
        self,
        worker_queues: dict[str, MPQueue],
        max_pending_per_worker: int,
        max_total_pending: int,
    ) -> None:
        self.worker_queues = dict(worker_queues)
        self.max_pending_per_worker = max_pending_per_worker
        self.max_total_pending = max_total_pending
        self._condition = threading.Condition()
        self._clients: collections.OrderedDict[str, collections.deque[PendingJob]] = collections.OrderedDict()
        self._pending_by_id: dict[str, PendingJob] = {}
        self._worker_pending = {worker_id: 0 for worker_id in worker_queues}
        self._worker_jobs = {worker_id: set() for worker_id in worker_queues}
        self._worker_state: dict[str, dict[str, Any]] = {
            worker_id: {"ready": False, "failed": False, "restarts": 0}
            for worker_id in worker_queues
        }
        self._result_inbox: queue.Queue[dict[str, Any]] = queue.Queue()
        self._stop = False
        self._dispatcher = threading.Thread(target=self._dispatch_loop, name="pipeline-dispatcher", daemon=True)
        self._collector = threading.Thread(target=self._result_loop, name="pipeline-results", daemon=True)
        self._dispatcher.start()
        self._collector.start()

    def publish_result(self, message: dict[str, Any]) -> None:
        if not self._stop:
            self._result_inbox.put(message)

    def replace_worker_queue(self, worker_id: str, worker_queue: MPQueue) -> None:
        with self._condition:
            self.worker_queues[worker_id] = worker_queue
            self._worker_pending.setdefault(worker_id, 0)
            self._worker_jobs.setdefault(worker_id, set())
            self._worker_state.setdefault(worker_id, {"ready": False, "failed": False, "restarts": 0})
            self._condition.notify_all()

    def mark_restart(self, worker_id: str) -> None:
        with self._condition:
            state = self._worker_state[worker_id]
            state.update({"ready": False, "failed": False, "restarts": int(state.get("restarts", 0)) + 1})
            self._condition.notify_all()

    def fail_worker_jobs(self, worker_id: str, message: str) -> None:
        with self._condition:
            self._worker_state[worker_id].update({"ready": False, "failed": True, "error": message})
            job_ids = list(self._worker_jobs[worker_id])
            self._worker_jobs[worker_id].clear()
            self._worker_pending[worker_id] = 0
            for job_id in job_ids:
                pending = self._pending_by_id.pop(job_id, None)
                if pending is not None:
                    pending.result = {"ok": False, "error": message, "worker_id": worker_id}
                    pending.event.set()
            self._condition.notify_all()

    def submit(self, job: dict[str, Any], client_id: str, requested_worker: str | None, timeout: float) -> dict[str, Any]:
        pending = PendingJob(job=job, client_id=client_id, requested_worker=requested_worker)
        with self._condition:
            if len(self._pending_by_id) >= self.max_total_pending:
                raise RuntimeError("Global pipeline queue is full")
            if requested_worker is not None and requested_worker not in self.worker_queues:
                raise RuntimeError(f"Unknown worker: {requested_worker}")
            self._pending_by_id[job["job_id"]] = pending
            self._clients.setdefault(client_id, collections.deque()).append(pending)
            self._condition.notify_all()
        if not pending.event.wait(timeout):
            with self._condition:
                pending.cancelled = True
                self._pending_by_id.pop(job["job_id"], None)
                self._condition.notify_all()
            raise TimeoutError(f"Job {job['job_id']} exceeded {timeout:.1f} seconds")
        assert pending.result is not None
        return pending.result

    def status(self) -> dict[str, Any]:
        with self._condition:
            return {
                "queued_total": sum(len(items) for items in self._clients.values()),
                "pending_total": len(self._pending_by_id),
                "workers": {
                    worker_id: {
                        **state,
                        "queue_depth": self._worker_pending[worker_id],
                    }
                    for worker_id, state in self._worker_state.items()
                },
            }

    def _choose_worker(self, requested: str | None) -> str | None:
        candidates = [requested] if requested else list(self.worker_queues)
        available = [
            worker_id
            for worker_id in candidates
            if worker_id is not None
            and self._worker_state[worker_id].get("ready")
            and self._worker_pending[worker_id] < self.max_pending_per_worker
        ]
        if not available:
            return None
        return min(available, key=lambda wid: (self._worker_pending[wid], wid))

    def _next_pending(self) -> tuple[str, PendingJob] | None:
        for client_id in list(self._clients.keys()):
            items = self._clients[client_id]
            if not items:
                del self._clients[client_id]
                continue
            pending = items[0]
            if pending.cancelled or pending.job["job_id"] not in self._pending_by_id:
                items.popleft()
                if not items:
                    del self._clients[client_id]
                continue
            worker_id = self._choose_worker(pending.requested_worker)
            if worker_id is None:
                continue
            items.popleft()
            self._clients.move_to_end(client_id)
            if not items:
                del self._clients[client_id]
            return worker_id, pending
        return None

    def _dispatch_loop(self) -> None:
        while True:
            with self._condition:
                while not self._stop:
                    chosen = self._next_pending()
                    if chosen is not None:
                        break
                    self._condition.wait(timeout=0.25)
                if self._stop:
                    return
                worker_id, pending = chosen
                job_id = pending.job["job_id"]
                self._worker_pending[worker_id] += 1
                self._worker_jobs[worker_id].add(job_id)
                worker_queue = self.worker_queues[worker_id]
            try:
                worker_queue.put(pending.job)
            except Exception as exc:
                self.fail_worker_jobs(worker_id, f"Could not dispatch to {worker_id}: {exc}")

    def _result_loop(self) -> None:
        while not self._stop:
            try:
                message = self._result_inbox.get(timeout=0.25)
            except queue.Empty:
                continue
            kind = message.get("kind")
            worker_id = str(message.get("worker_id", ""))
            with self._condition:
                if worker_id not in self._worker_state:
                    continue
                if kind == "worker_ready":
                    self._worker_state[worker_id].update(message)
                    self._worker_state[worker_id].update({"ready": True, "failed": False})
                elif kind == "worker_failed":
                    self._worker_state[worker_id].update(message)
                    self._worker_state[worker_id].update({"ready": False, "failed": True})
                elif kind == "job_result":
                    job_id = str(message.get("job_id", ""))
                    self._worker_pending[worker_id] = max(0, self._worker_pending[worker_id] - 1)
                    self._worker_jobs[worker_id].discard(job_id)
                    pending = self._pending_by_id.pop(job_id, None)
                    self._worker_state[worker_id].update(
                        {
                            "last_runtime_seconds": message.get("runtime_seconds"),
                            "last_job_ok": message.get("ok"),
                            "memory": message.get("memory"),
                        }
                    )
                    if pending is not None:
                        pending.result = message
                        pending.event.set()
                self._condition.notify_all()

    def stop(self) -> None:
        with self._condition:
            self._stop = True
            for pending in self._pending_by_id.values():
                pending.result = {"ok": False, "error": "Pipeline is stopping"}
                pending.event.set()
            self._pending_by_id.clear()
            self._condition.notify_all()
        self._dispatcher.join(timeout=2.0)
        self._collector.join(timeout=2.0)
