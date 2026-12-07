import multiprocessing as mp
import queue
import threading
import time

from neutral_pipeline.scheduler import FairScheduler


def test_timed_out_queued_job_is_not_dispatched_later():
    ctx = mp.get_context("spawn")
    worker_queue = ctx.Queue()
    result_queue = ctx.Queue()
    scheduler = FairScheduler({"cpu0": worker_queue}, 2, 8)
    job = {"job_id": "timeout-job"}
    error = []

    def submit():
        try:
            scheduler.submit(job, "client", None, 0.05)
        except Exception as exc:
            error.append(exc)

    thread = threading.Thread(target=submit)
    thread.start()
    thread.join(timeout=2)
    assert error and isinstance(error[0], TimeoutError)

    scheduler.publish_result({"kind": "worker_ready", "worker_id": "cpu0"})
    time.sleep(0.2)
    try:
        worker_queue.get_nowait()
        dispatched = True
    except queue.Empty:
        dispatched = False
    scheduler.stop()
    assert dispatched is False
