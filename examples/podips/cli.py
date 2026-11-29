import logging
import pathlib
import signal
import sys

from typing import List, Optional
from typing_extensions import Annotated

import anyio
from anyio import open_signal_receiver
from anyio.abc import CancelScope

import typer.core
typer.core.rich = None

import typer

import app
from app import app as fastapi_app


cli = typer.Typer(add_completion=False)



async def signal_handler(scope: CancelScope):
    with open_signal_receiver(signal.SIGINT, signal.SIGTERM) as signals:
        async for signum in signals:
            if signum == signal.SIGINT:
                print('Ctrl+C pressed!')
            else:
                print('Terminated!')

            scope.cancel()
            return


@cli.callback()
def main(
    ctx: typer.Context,
    verbose: Annotated[bool, typer.Option("--verbose", "-v")] = False,
    debug: Annotated[bool, typer.Option("--debug", "-d")] = False,
) -> None:
    """
    Chopf Example
    """
    setattr(ctx, 'obj', {})

    logging.basicConfig(level=logging.ERROR, format='%(levelname)s: %(module)s: %(message)s', stream=sys.stderr)
    log = logging.getLogger('chopf')
    log_level = logging.ERROR
    if verbose:
        log_level = logging.INFO
    elif debug:
        log_level = logging.DEBUG
    log.setLevel(log_level)
    ctx.obj['log_level'] = log_level
    ctx.obj['log'] = log


@cli.command(name='run', short_help='run')
def run(
    ctx: typer.Context,
    namespaces: Annotated[List[str], typer.Option('--namespace', help='Only watch the given namespaces instead of all. Can be given multiple times.')] = None,
) -> None:
    log = ctx.obj['log']

    anyio.run(_main, namespaces)


async def run_api():
    import uvicorn
    config = uvicorn.Config(fastapi_app, port=5000, log_level="info")
    server = uvicorn.Server(config)
    await server.serve()


async def run_controller(namespaces):
    #from .. import controller
    from chopf import manager
    await manager(namespaces=namespaces)


async def _main(namespaces):
    async with anyio.create_task_group() as tg:
        #tg.start_soon(signal_handler, tg.cancel_scope)
        tg.start_soon(run_api)
        tg.start_soon(run_controller, namespaces)


if __name__ == '__main__':
    cli()

