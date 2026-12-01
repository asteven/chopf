"""Operator configuration for manifest generation.

Everything chopf generates (RBAC role names, bindings, service account,
deployment) is anchored on a single operator name. Resolution order:

1. Explicit `--name` CLI flag.
2. `[tool.chopf] name` in `./pyproject.toml`.
3. `[project] name` in `./pyproject.toml`, sanitized — PEP 508 project
   names allow characters that are invalid in Kubernetes (DNS-1123)
   resource names, e.g. `my_operator` becomes `my-operator`.

The deployment image follows the same pattern:

1. Explicit `--image` CLI flag.
2. `[tool.chopf] image` in `./pyproject.toml`.
3. Derived from `[project.urls] Repository` for the common forges
   (github.com -> ghcr.io/<owner>/<repo>, gitlab.com ->
   registry.gitlab.com/<group>/<project>).
4. `<name>:latest` — a placeholder to override via kustomize.

`[tool.chopf]` also carries feature switches for generation, e.g.
`leader-election = false` to drop the Lease rules from the generated
RBAC when the operator does not use leader election.
"""

import dataclasses
import pathlib
import re
import tomllib

from . import exceptions

# Forge host -> OCI registry host, for deriving the image from the
# repository URL. Registry paths are lowercased: ghcr.io and
# registry.gitlab.com do not allow uppercase.
_FORGE_REGISTRIES = {
    'github.com': 'ghcr.io',
    'gitlab.com': 'registry.gitlab.com',
}


@dataclasses.dataclass
class Config:
    name: str | None = None
    image: str | None = None
    leader_election: bool = True


def sanitize_name(name: str) -> str:
    """Make an arbitrary string a valid DNS-1123 subdomain segment."""
    slug = re.sub(r'[^a-z0-9.-]+', '-', name.lower())
    slug = slug.strip('-.')
    if not slug:
        raise exceptions.FatalError(
            f'{name!r} does not yield a valid Kubernetes resource name'
        )
    return slug


def load_config(cwd: pathlib.Path | None = None) -> Config:
    """Read `[tool.chopf]` (falling back to `[project].name`) from
    `pyproject.toml` in the given directory. Returns defaults when no
    pyproject.toml exists."""
    cwd = cwd or pathlib.Path.cwd()
    pyproject = cwd / 'pyproject.toml'
    if not pyproject.is_file():
        return Config()
    with pyproject.open('rb') as f:
        data = tomllib.load(f)
    tool = data.get('tool', {}).get('chopf', {})
    name = tool.get('name') or data.get('project', {}).get('name')
    image = tool.get('image') or image_from_repository(
        data.get('project', {}).get('urls', {}).get('Repository')
    )
    return Config(
        name=sanitize_name(name) if name else None,
        image=image,
        leader_election=tool.get('leader-election', True),
    )


def image_from_repository(url: str | None) -> str | None:
    """Derive the conventional OCI image reference from a repository
    URL on a known forge; None for anything we don't recognize."""
    if not url:
        return None
    match = re.match(r'(?:https?://)?([^/]+)/(.+?)/?$', url)
    if not match:
        return None
    host, path = match.groups()
    registry = _FORGE_REGISTRIES.get(host.lower())
    if registry is None:
        return None
    return f'{registry}/{path.removesuffix(".git").lower()}'


def resolve_name(explicit: str | None = None, cwd: pathlib.Path | None = None) -> str:
    """Resolve the operator name for the generation commands. Fails
    loudly with guidance when no name source is available — silently
    emitting a generic name produces manifests that don't match the
    operator's deployment."""
    if explicit is not None:
        return sanitize_name(explicit)
    name = load_config(cwd).name
    if name is None:
        raise exceptions.FatalError(
            'Could not determine the operator name. Pass --name, set '
            '`name` in the `[tool.chopf]` section of pyproject.toml, or '
            'run from a directory whose pyproject.toml has `[project] name`.'
        )
    return name


def resolve_image(
    explicit: str | None = None,
    cwd: pathlib.Path | None = None,
    name: str | None = None,
) -> str:
    """Resolve the deployment image. Unlike the operator name there is
    always a usable fallback: `<name>:latest`, meant to be overridden
    via kustomize at deploy time."""
    if explicit is not None:
        return explicit
    config = load_config(cwd)
    if config.image is not None:
        return config.image
    return f'{name or resolve_name(cwd=cwd)}:latest'
