import anyio
import anyio.lowlevel
import pytest

from chopf.tasks import Task


class DummyTask(Task):
    """A task that records its lifecycle."""

    def __init__(self):
        super().__init__()
        self.cleaned_up = False

    async def body(self, task_group, task_status):
        self._mark_started(task_status)

    async def cleanup(self):
        self.cleaned_up = True


@pytest.mark.anyio
async def test_task_requires_body_override() -> None:
    with pytest.raises(NotImplementedError):
        await Task().body(None, None)


@pytest.mark.anyio
async def test_task_lifecycle() -> None:
    task = DummyTask()
    assert not task.is_running

    async with anyio.create_task_group() as tg:
        await tg.start(task)
        assert task.is_running

        task.stop()
        # stop() clears the running state synchronously.
        assert not task.is_running

    # The task exited and cleaned up after itself.
    assert task.cleaned_up
    assert not task.is_running


@pytest.mark.anyio
async def test_task_is_running_after_external_cancellation() -> None:
    """Regression test: a cancelled task must not report itself running."""
    task = DummyTask()

    async with anyio.create_task_group() as tg:
        await tg.start(task)
        assert task.is_running
        tg.cancel_scope.cancel()

    assert task.cleaned_up
    assert not task.is_running


@pytest.mark.anyio
async def test_task_can_be_restarted() -> None:
    task = DummyTask()

    async with anyio.create_task_group() as tg:
        await tg.start(task)
        assert task.is_running
        task.stop()
        assert not task.is_running
        await anyio.lowlevel.checkpoint()

        await tg.start(task)
        assert task.is_running
        task.stop()
