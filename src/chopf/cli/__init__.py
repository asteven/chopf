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


# The name anchors every generated resource name; resolution order:
# this flag, [tool.chopf] name, [project] name (see chopf.config).
_name_option = typer.Option(
    '--name',
    help='Operator name anchoring the generated resource names. '
    'Defaults to `[tool.chopf] name`, then `[project] name` in '
    'pyproject.toml (sanitized to a valid Kubernetes name).',
)


@app.command(
    name='manifests',
    short_help='Generate the flat ./config manifest tree (CRDs, RBAC, service account, deployment)',
)
def _manifests(
    ctx: typer.Context,
    name: Annotated[str | None, _name_option] = None,
    image: Annotated[
        str | None,
        typer.Option(
            '--image',
            help='Container image for the deployment. Defaults to '
            '`[tool.chopf] image`, then the repository URL in '
            'pyproject.toml, then `<name>:latest`; override at deploy '
            'time via kustomize.',
        ),
    ] = None,
    output_dir: Annotated[
        pathlib.Path,
        typer.Option('--output-dir', help='Directory to write the manifest tree into.'),
    ] = pathlib.Path('config'),
    modules: Annotated[list[str] | None, typer.Option()] = None,
    paths: Annotated[list[pathlib.Path] | None, typer.Argument()] = None,
) -> None:
    from .. import config
    from ..builder import _manifests
    from ..builder import _rbac as rbac_builder
    from ..resources import custom_resource_registry

    try:
        operator_name = config.resolve_name(name)
    except exceptions.FatalError as e:
        print(e)
        raise SystemExit(1)
    cfg = config.load_config()
    # Roles are named at serialization time — chopf's own controllers
    # already declared their rules when this CLI was imported.
    rbac_builder.set_operator_name(operator_name)

    sys.path.insert(0, os.getcwd())
    modules = modules or []
    paths = paths or []
    loaders.preload(
        paths=paths,
        modules=modules,
    )

    try:
        written = _manifests.write_manifests(
            output_dir,
            name=operator_name,
            image=config.resolve_image(image, name=operator_name),
            modules=modules,
            paths=paths,
            leader_election=cfg.leader_election,
        )
    except custom_resource_registry.InvalidCrdError as e:
        print(e)
        raise SystemExit(1)
    for path in written:
        print(path)


if __name__ == '__main__':
    app()
