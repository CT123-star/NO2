import uuid
import pickle
from typing import TYPE_CHECKING, Any, Optional, List, Dict

if TYPE_CHECKING:
    from job_hive import Job
    from job_hive.queue import RedisQueue


class Pipeline:
    """
    Represents a pipeline of jobs that execute sequentially in a distributed manner.
    Each job's output is passed as input to the next job.
    """

    def __init__(self, *jobs: 'Job') -> None:
        self._jobs = list(jobs)
        self._locked = False
        self._pipeline_id = str(uuid.uuid4())
        self._initial_args: tuple = ()
        self._initial_kwargs: dict = {}

    def add_task(self, job: 'Job'):
        """
        Adds a job to the pipeline.
        """
        self._jobs.append(job)

    @property
    def jobs(self) -> List['Job']:
        return self._jobs

    @property
    def pipeline_id(self) -> str:
        return self._pipeline_id

    @property
    def lock(self) -> bool:
        return self._locked

    def _build_pipeline_data(self) -> Dict[str, Any]:
        """
        Build the pipeline metadata structure.
        """
        job_ids = [job.job_id for job in self._jobs]
        job_chain = {}

        for i, job in enumerate(self._jobs):
            job.query['pipeline_id'] = self._pipeline_id
            job.query['pipeline_index'] = i
            job.query['pipeline_total'] = len(self._jobs)

            if i == 0:
                job.query['pipeline_stage'] = 'start'
            elif i == len(self._jobs) - 1:
                job.query['pipeline_stage'] = 'end'
            else:
                job.query['pipeline_stage'] = 'middle'

            # Build chain: current_job_id -> next_job_id
            if i < len(self._jobs) - 1:
                job_chain[job.job_id] = self._jobs[i + 1].job_id

        return {
            'pipeline_id': self._pipeline_id,
            'job_ids': job_ids,
            'job_chain': job_chain,
            'initial_args': self._initial_args,
            'initial_kwargs': self._initial_kwargs,
            'status': 'pending',
            'current_index': 0,
        }

    def prepare_for_enqueue(self, *args, **kwargs) -> tuple:
        """
        Prepare pipeline jobs for enqueueing.
        Sets up the chain and returns the pipeline data and first job.

        :param args: Initial arguments for the first job
        :param kwargs: Initial kwargs for the first job
        :return: Tuple of (pipeline_data, first_job)
        """
        self._initial_args = args
        self._initial_kwargs = kwargs
        pipeline_data = self._build_pipeline_data()

        # Set initial args on first job
        if self._jobs:
            first_job = self._jobs[0]
            # Store initial args in the job for execution
            first_job._args = args + first_job._args
            first_job._kwargs = {**kwargs, **first_job._kwargs}

        return pipeline_data, self._jobs[0] if self._jobs else None

    @staticmethod
    def get_next_job_id(queue: 'RedisQueue', pipeline_id: str, current_job_id: str) -> Optional[str]:
        """
        Get the next job ID in the pipeline chain.
        """
        pipeline_data = queue.conn.hget(f"hive:pipeline:{pipeline_id}", "data")
        if not pipeline_data:
            return None

        pipeline_info = pickle.loads(pipeline_data)
        job_chain = pipeline_info.get('job_chain', {})
        return job_chain.get(current_job_id)

    @staticmethod
    def update_pipeline_status(queue: 'RedisQueue', pipeline_id: str, current_index: int, result: Any):
        """
        Update pipeline status and store intermediate result.
        """
        pipeline_key = f"hive:pipeline:{pipeline_id}"
        pipeline_data = queue.conn.hget(pipeline_key, "data")
        if not pipeline_data:
            return None

        pipeline_info = pickle.loads(pipeline_data)
        pipeline_info['current_index'] = current_index + 1
        pipeline_info['last_result'] = result

        if current_index + 1 >= pipeline_info['total']:
            pipeline_info['status'] = 'completed'
        else:
            pipeline_info['status'] = 'running'

        queue.conn.hset(pipeline_key, "data", pickle.dumps(pipeline_info))
        return pipeline_info

    @staticmethod
    def get_pipeline_result(queue: 'RedisQueue', pipeline_id: str) -> Any:
        """
        Get the final result of a pipeline.
        """
        pipeline_key = f"hive:pipeline:{pipeline_id}"
        pipeline_data = queue.conn.hget(pipeline_key, "data")
        if not pipeline_data:
            return None

        pipeline_info = pickle.loads(pipeline_data)
        return pipeline_info.get('last_result')

    def store_in_redis(self, queue: 'RedisQueue'):
        """
        Store pipeline metadata in Redis.
        """
        pipeline_data = self._build_pipeline_data()
        pipeline_data['total'] = len(self._jobs)
        queue.conn.hset(
            f"hive:pipeline:{self._pipeline_id}",
            "data",
            pickle.dumps(pipeline_data)
        )

    def __enter__(self):
        if self._locked:
            raise RuntimeError("Pipeline cannot reuse commit")
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if exc_type is not None:
            raise RuntimeError("Pipeline commit failed") from exc_val
        self._locked = True

    def __len__(self) -> int:
        return len(self._jobs)

    def __repr__(self):
        return f"Pipeline(pipeline_id={self._pipeline_id}, jobs={len(self._jobs)})"
