"""
Event-driven task scheduler implementation.
"""
import threading
import time
import uuid
from typing import Callable, Optional, Dict
from enum import Enum


class TaskStatus(Enum):
    """Task execution status."""
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    CANCELLED = "cancelled"
    FAILED = "failed"


class Task:
    """Represents a scheduled task."""
    
    def __init__(self, task_id: str, func: Callable, delay: float, args: tuple = (), kwargs: dict = None):
        self.task_id = task_id
        self.func = func
        self.delay = delay
        self.args = args
        self.kwargs = kwargs or {}
        self.status = TaskStatus.PENDING
        self.scheduled_time = None
        self.execution_time = None
        self.result = None
        self.exception = None
        self._lock = threading.Lock()
        self._cancelled = False
    
    def cancel(self):
        """Cancel the task if not yet completed."""
        with self._lock:
            if self.status in (TaskStatus.PENDING, TaskStatus.RUNNING):
                self._cancelled = True
                self.status = TaskStatus.CANCELLED
                return True
            return False
    
    def is_cancelled(self):
        """Check if task is cancelled."""
        with self._lock:
            return self._cancelled


class TaskScheduler:
    """Event-driven task scheduler."""
    
    def __init__(self):
        self._tasks: Dict[str, Task] = {}
        self._lock = threading.Lock()
        self._running = False
        self._scheduler_thread: Optional[threading.Thread] = None
        self._worker_threads: list = []
        self._max_workers = 10
    
    def schedule(self, func: Callable, delay: float, args: tuple = (), kwargs: dict = None) -> str:
        """
        Schedule a task to execute after a delay.
        
        Args:
            func: Function to execute
            delay: Delay in seconds (must be >= 0)
            args: Positional arguments for func
            kwargs: Keyword arguments for func
            
        Returns:
            Task ID
            
        Raises:
            ValueError: If delay is negative
        """
        if delay < 0:
            raise ValueError("Delay must be non-negative")
        
        task_id = str(uuid.uuid4())
        task = Task(task_id, func, delay, args, kwargs)
        task.scheduled_time = time.time()
        
        with self._lock:
            self._tasks[task_id] = task
        
        return task_id
    
    def schedule_at(self, func: Callable, execution_time: float, args: tuple = (), kwargs: dict = None) -> str:
        """
        Schedule a task to execute at a specific time.
        
        Args:
            func: Function to execute
            execution_time: Unix timestamp for execution
            args: Positional arguments for func
            kwargs: Keyword arguments for func
            
        Returns:
            Task ID
            
        Raises:
            ValueError: If execution_time is in the past
        """
        current_time = time.time()
        if execution_time < current_time:
            raise ValueError("Execution time cannot be in the past")
        
        delay = execution_time - current_time
        return self.schedule(func, delay, args, kwargs)
    
    def cancel(self, task_id: str) -> bool:
        """
        Cancel a scheduled task.
        
        Args:
            task_id: ID of task to cancel
            
        Returns:
            True if task was cancelled, False otherwise
        """
        with self._lock:
            task = self._tasks.get(task_id)
            if task:
                return task.cancel()
            return False
    
    def get_task_status(self, task_id: str) -> Optional[TaskStatus]:
        """Get the status of a task."""
        with self._lock:
            task = self._tasks.get(task_id)
            return task.status if task else None
    
    def get_task_result(self, task_id: str):
        """Get the result of a completed task."""
        with self._lock:
            task = self._tasks.get(task_id)
            if task and task.status == TaskStatus.COMPLETED:
                return task.result
            return None
    
    def start(self):
        """Start the scheduler."""
        if self._running:
            return
        
        self._running = True
        self._scheduler_thread = threading.Thread(target=self._scheduler_loop, daemon=True)
        self._scheduler_thread.start()
    
    def stop(self):
        """Stop the scheduler."""
        self._running = False
        if self._scheduler_thread:
            self._scheduler_thread.join(timeout=5.0)
    
    def _scheduler_loop(self):
        """Main scheduler loop that dispatches tasks."""
        while self._running:
            current_time = time.time()
            ready_tasks = []
            
            with self._lock:
                for task in self._tasks.values():
                    if task.status == TaskStatus.PENDING and not task.is_cancelled():
                        elapsed = current_time - task.scheduled_time
                        if elapsed >= task.delay:
                            ready_tasks.append(task)
            
            for task in ready_tasks:
                if not task.is_cancelled():
                    self._execute_task(task)
            
            time.sleep(0.01)  # Small sleep to prevent busy waiting
    
    def _execute_task(self, task: Task):
        """Execute a task in a worker thread."""
        if len(self._worker_threads) >= self._max_workers:
            # Wait for a worker to become available
            self._worker_threads = [t for t in self._worker_threads if t.is_alive()]
            if len(self._worker_threads) >= self._max_workers:
                return
        
        def worker():
            with task._lock:
                if task.is_cancelled():
                    return
                task.status = TaskStatus.RUNNING
            
            try:
                if not task.is_cancelled():
                    task.execution_time = time.time()
                    task.result = task.func(*task.args, **task.kwargs)
                    with task._lock:
                        if not task.is_cancelled():
                            task.status = TaskStatus.COMPLETED
                        else:
                            task.status = TaskStatus.CANCELLED
                else:
                    with task._lock:
                        task.status = TaskStatus.CANCELLED
            except Exception as e:
                with task._lock:
                    if not task.is_cancelled():
                        task.status = TaskStatus.FAILED
                        task.exception = e
        
        worker_thread = threading.Thread(target=worker, daemon=True)
        worker_thread.start()
        self._worker_threads.append(worker_thread)
    
    def wait_for_task(self, task_id: str, timeout: float = None) -> bool:
        """Wait for a task to complete."""
        start_time = time.time()
        while True:
            status = self.get_task_status(task_id)
            if status in (TaskStatus.COMPLETED, TaskStatus.FAILED, TaskStatus.CANCELLED):
                return True
            
            if timeout and (time.time() - start_time) >= timeout:
                return False
            
            time.sleep(0.01)