import anyio
from anyio import TASK_STATUS_IGNORED
from anyio.abc import TaskStatus


class Task:
    """A task with a managed lifecycle, running inside its own task group.

    The lifecycle is implemented once, here:

    - ``__call__`` creates a task group, runs the subclass' ``body`` hook,
      then waits until the task is stopped (``stop()`` cancels the task
      group, so structured concurrency takes care of the subtasks).
    - ``cleanup`` runs on the way out — on stop(), on cancellation and on
      errors. Wrap it in ``CancelScope(shield=True)`` if it must not be
      interrupted.
    - Running state is always accurate: ``is_running`` is cleared when
      the task exits, however it exits.

    Subclasses implement hooks instead of rewriting the lifecycle:

    - ``body(task_group, task_status)``: start subtasks, wire resources,
      then call ``self._mark_started(task_status)`` at the point the task
      should be considered started (anyio's convention: the callee
      controls when ``started()`` fires) and return.
    - ``cleanup()``: undo what ``body`` did. Default: nothing.

    A task can be restarted after it stopped: fresh events are created on
    every ``__call__``.
    """

    def __init__(self):
        self._task_group = None
        self._running = anyio.Event()
        self._stop = anyio.Event()

    @property
    def is_running(self):
        return self._running.is_set()

    @property
    def running(self):
        return self._running.wait()

    def __await__(self):
        return self._running.wait().__await__()

    def _mark_started(self, task_status: TaskStatus[None]):
        """Report the task as started (to task_group.start()) and running."""
        task_status.started()
        self._running.set()

    async def body(self, task_group, task_status: TaskStatus[None]):
        """Subclass hook: set up the task, then call _mark_started()."""
        raise NotImplementedError()

    async def cleanup(self):
        """Subclass hook: runs on shutdown, also after cancellation."""

    def stop(self):
        """Stop the task by cancelling its task group.

        The running state is cleared synchronously: callers check
        is_running to decide whether to (re)start the task, and cannot
        wait for the cancellation to propagate.
        """
        if self._task_group is not None:
            self._task_group.cancel_scope.cancel()
        self._running = anyio.Event()

    async def __call__(self, task_status: TaskStatus[None] = TASK_STATUS_IGNORED):
        # Fresh events: anyio events are single-use and the task may be
        # restarted after it stopped.
        self._running = anyio.Event()
        self._stop = anyio.Event()
        try:
            async with anyio.create_task_group() as tg:
                self._task_group = tg
                try:
                    await self.body(tg, task_status)
                    # Wait until told otherwise.
                    await self._stop.wait()
                finally:
                    await self.cleanup()
        finally:
            self._task_group = None
            # Clear the running state: the task has exited.
            self._running = anyio.Event()
