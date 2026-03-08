import time
import traceback
import pickle
from concurrent.futures import ProcessPoolExecutor
from functools import wraps
from typing import TYPE_CHECKING, Optional, Any

from job_hive.core import Status
from job_hive.job import Job
from job_hive.logger import LiveLogger
from job_hive.utils import get_now
from job_hive.pipeline import Pipeline

if TYPE_CHECKING:
    from job_hive.queue import RedisQueue
    from job_hive import Group


class HiveWork:
    def __init__(self, queue: 'RedisQueue'):
        self.logger: Optional[LiveLogger] = None
        self._queue = queue
        self._process_pool: Optional[ProcessPoolExecutor] = None

    def push(self, func, *args, **kwargs) -> str:
        job = Job(func, *args, **kwargs)
        self._queue.enqueue(job)
        return job.job_id

    def pop(self) -> Optional['Job']:
        return self._queue.dequeue()

    def work(self, prefetching: int = 1, waiting: int = 3, concurrent: int = 1, result_ttl: int = 24 * 60 * 60):
        self.logger = LiveLogger()
        self.logger.info(r"""
   $$$$$\  $$$$$$\  $$$$$$$\          $$\   $$\ $$$$$$\ $$\    $$\ $$$$$$$$\
   \__$$ |$$  __$$\ $$  __$$\         $$ |  $$ |\_$$  _|$$ |   $$ |$$  _____|
      $$ |$$ /  $$ |$$ |  $$ |        $$ |  $$ |  $$ |  $$ |   $$ |$$ |
      $$ |$$ |  $$ |$$$$$$$\ |$$$$$$\ $$$$$$$$ |  $$ |  \$$\  $$  |$$$$$\
$$\   $$ |$$ |  $$ |$$  __$$\ \______|$$  __$$ |  $$ |   \$$\$$  / $$  __|
$$ |  $$ |$$ |  $$ |$$ |  $$ |        $$ |  $$ |  $$ |    \$$$  /  $$ |
\$$$$$$  | $$$$$$  |$$$$$$$  |        $$ |  $$ |$$$$$$\    \$  /   $$$$$$$$\
 \______/  \______/ \_______/         \__|  \__|\______|    \_/    \________|

prefetching: {}
waiting: {}
concurrent: {}
result ttl: {}
Started work...
""".format(prefetching, waiting, concurrent, result_ttl))
        self._process_pool = ProcessPoolExecutor(max_workers=concurrent)
        try:
            run_jobs = {}
            while True:
                if len(run_jobs) >= prefetching:
                    flush_jobs = {}
                    for job_id, (future, job) in run_jobs.items():
                        if not future.done():
                            flush_jobs[job_id] = (future, job)
                            continue
                        job.query["ended_at"] = get_now()
                        try:
                            result = future.result()
                            job.query["result"] = result
                            job.query["status"] = Status.SUCCESS.value
                            self.logger.info(f"Successes job: {job.job_id}")
                            self._queue.ttl(job.job_id, result_ttl)
                            # Handle pipeline chain
                            self._handle_pipeline_chain(job, result)
                        except Exception as e:
                            job.query["error"] = "{}\n{}".format(e, traceback.format_exc())
                            job.query["status"] = Status.FAILURE.value
                            self.logger.error(f"Failures job: {job.job_id}")
                        finally:
                            self._queue.update_status(job)
                    run_jobs = flush_jobs
                else:
                    job = self.pop()
                    if job is None:
                        time.sleep(waiting)
                        continue
                    self.logger.info(f"Started job: {job.job_id}")
                    future = self._process_pool.submit(job)
                    run_jobs[job.job_id] = (future, job)
                    self._queue.update_status(job)
        finally:
            if self._process_pool:
                self._process_pool.shutdown(wait=True)

    def _handle_pipeline_chain(self, completed_job: 'Job', result: Any):
        """
        Handle the pipeline chain after a job completes.
        If the completed job is part of a pipeline, enqueue the next job
        with the current job's result as its argument.
        """
        pipeline_id = completed_job.query.get('pipeline_id')
        if not pipeline_id:
            return

        pipeline_stage = completed_job.query.get('pipeline_stage')
        pipeline_index = completed_job.query.get('pipeline_index', 0)

        # Update pipeline status in Redis
        pipeline_info = Pipeline.update_pipeline_status(
            self._queue, pipeline_id, pipeline_index, result
        )

        if pipeline_stage == 'end':
            # This was the last job in the pipeline
            self.logger.info(f"Pipeline {pipeline_id} completed with result: {result}")
            return

        # Get the next job ID from the chain
        next_job_id = Pipeline.get_next_job_id(self._queue, pipeline_id, completed_job.job_id)

        if next_job_id:
            # Get the next job from queue storage
            next_job = self._queue.get_job(next_job_id)
            if next_job:
                # Update the next job's args with the previous result
                # The result becomes the first argument
                next_job._args = (result,) + next_job._args
                # Update the job in Redis
                self._queue.update_status(next_job)
                # Enqueue the next job
                self._queue.enqueue(next_job)
                self.logger.info(f"Enqueued pipeline next job: {next_job.job_id}")

    def get_job(self, job_id: str) -> Optional['Job']:
        return self._queue.get_job(job_id)

    def wait(self, job_id: str) -> Optional['Job']:
        while True:
            job: Job = self.get_job(job_id)
            if job is None:
                return None
            if job.status in (Status.SUCCESS, Status.FAILURE):
                return job
            time.sleep(5)

    def task(self):
        def decorator(func):
            @wraps(func)
            def wrapper(*args, **kwargs) -> str:
                return self.push(func, *args, **kwargs)

            return wrapper

        return decorator

    def delay_task(self):
        def decorator(func):
            @wraps(func)
            def wrapper(*args, **kwargs) -> 'Job':
                job = Job(func, *args, **kwargs)
                return job

            return wrapper

        return decorator

    def group_commit(self, group: 'Group'):
        """
        Commit a group of jobs to the queue.
        """
        with group:
            self._queue.enqueue(*group.jobs)
        return group

    def pipeline_commit(self, pipeline: 'Pipeline', *args, **kwargs) -> 'Pipeline':
        """
        Commit a pipeline of jobs to the queue.
        The jobs will be executed sequentially, with each job's output
        passed as input to the next job.
        """
        with pipeline:
            # Store pipeline metadata in Redis
            pipeline.store_in_redis(self._queue)

            # Prepare jobs and get the first one
            pipeline_data, first_job = pipeline.prepare_for_enqueue(*args, **kwargs)

            # Store all job IDs in Redis for lookup
            for job in pipeline.jobs:
                self._queue.update_status(job)

            # Only enqueue the first job initially
            # Subsequent jobs will be enqueued by _handle_pipeline_chain
            if first_job:
                self._queue.enqueue(first_job)
                self.logger.info(f"Pipeline {pipeline.pipeline_id} started with job {first_job.job_id}")

        return pipeline

    def get_pipeline_result(self, pipeline_id: str) -> Any:
        """
        Get the final result of a pipeline.
        """
        return Pipeline.get_pipeline_result(self._queue, pipeline_id)

    def __len__(self) -> int:
        return self._queue.size

    def __exit__(self, exc_type, exc_val, exc_tb):
        if self._process_pool is None:
            return
        self._process_pool.shutdown(wait=True)

    def __enter__(self):
        return self

    def __del__(self):
        if self._process_pool is None:
            return
        self._process_pool.shutdown(wait=False)

    def __repr__(self):
        return f"<HiveWork queue={self._queue}>"
