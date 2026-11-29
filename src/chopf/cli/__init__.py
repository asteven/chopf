import logging
import os
import pathlib
import sys
from typing import Annotated

import typer.core

typer.core.rich = None

import typer

from .. import exceptions
from . import loaders

app = typer.Typer(add_completion=False)


#    config_file: Annotated[str, typer.Option('--config', envvar='CNS_CONFIG_FILE')] = None
@app.callback()
def main(
    ctx: typer.Context,
    verbose: Annotated[bool, typer.Option('--verbose', '-v')] = False,
    debug: Annotated[bool, typer.Option('--debug', '-d')] = False,
) -> None:
    """
    Chopf.
    """
    ctx.obj = {}

    logging.basicConfig(
        level=logging.ERROR,
        format='%(levelname)s: %(module)s: %(message)s',
        stream=sys.stderr,
    )
    log = logging.getLogger('chopf')
    log_level = logging.ERROR
    if verbose:
        log_level = logging.INFO
    elif debug:
        log_level = logging.DEBUG
    log.setLevel(log_level)
    ctx.obj['debug'] = debug
    ctx.obj['log_level'] = log_level
    ctx.obj['log'] = log


#    paths: Annotated[Optional[List[str]], typer.Argument(default_factory=list)],
#    paths: Annotated[List[pathlib.Path], typer.Argument(default_factory=list)],
@app.command(name='run', short_help='run')
def _run(
    ctx: typer.Context,
    modules: Annotated[list[str] | None, typer.Option()] = None,
    paths: Annotated[list[pathlib.Path] | None, typer.Argument()] = None,
    all_namespaces: Annotated[
        bool, typer.Option('--all-namespaces', help='Watch all namespaces.')
    ] = False,
    namespaces: Annotated[
        list[str] | None,
        typer.Option(
            '--namespace',
            help='Watch the given namespaces instead of the default. Can be given multiple times.',
        ),
    ] = None,
    leader_election_id: Annotated[
        str | None,
        typer.Option(
            '--leader-election-id',
            envvar='CHOPF_LEADER_ELECTION_ID',
            help='Enable leader election with the given election ID: run any '
            'number of replicas, only one reconciles. The ID identifies the '
            'operator — all its replicas must use the same one.',
        ),
    ] = None,
) -> None:
    debug = ctx.obj['debug']

    sys.path.insert(0, os.getcwd())
    paths = paths or []
    modules = modules or []
    loaders.preload(
        paths=paths,
        modules=modules,
    )
    from chopf import manager

    if leader_election_id is not None:
        manager.enable_leader_election(leader_election_id)

    try:
        manager.run(
            all_namespaces=all_namespaces,
            namespaces=namespaces,
            debug=debug,
        )
    except exceptions.FatalError as e:
        print(e)
        sys.exit(1)


#    paths: Annotated[Optional[List[str]], typer.Argument(default_factory=list)],
#    paths: Annotated[List[pathlib.Path], typer.Argument(default_factory=list)],
#    paths: Annotated[List[pathlib.Path], typer.Argument()] = None,
@app.command(
    name='crd', short_help='Generate CRDs from the resources in the given modules'
)
def _crd(
    ctx: typer.Context,
    modules: Annotated[list[str] | None, typer.Option()] = None,
    paths: Annotated[list[pathlib.Path] | None, typer.Argument()] = None,
) -> None:

    sys.path.insert(0, os.getcwd())
    modules = modules or []
    paths = paths or []
    loaders.preload(
        paths=paths,
        modules=modules,
    )

    from chopf import resources

    crds = resources.custom_resource_registry.all_crds()
    crds_yaml = resources.resources_to_yaml(*crds)
    print(crds_yaml)


@app.command(name='rbac', short_help='Generate RBAC definitions from the given modules')
def _rbac(
    ctx: typer.Context,
    modules: Annotated[list[str] | None, typer.Option()] = None,
    paths: Annotated[list[pathlib.Path] | None, typer.Argument()] = None,
) -> None:

    sys.path.insert(0, os.getcwd())
    modules = modules or []
    paths = paths or []
    loaders.preload(
        paths=paths,
        modules=modules,
    )

    from chopf.builder._rbac import print_rbac

    print_rbac()


if __name__ == '__main__':
    app()
