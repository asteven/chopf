"""Tests for chopf.config — operator name resolution anchoring the
generated manifests.

Resolution order: explicit --name > [tool.chopf] name > [project] name
(sanitized to DNS-1123). No source is a hard error: silently emitting a
generic name produces manifests that don't match the deployment.
"""

import pytest

from chopf import exceptions
from chopf.config import (
    image_from_repository,
    load_config,
    resolve_image,
    resolve_name,
    sanitize_name,
)


def test_sanitize_name_keeps_valid_names():
    assert sanitize_name('my-operator') == 'my-operator'


def test_sanitize_name_fixes_pep508_names():
    # PEP 508 allows underscores and uppercase, DNS-1123 does not.
    assert sanitize_name('My_Operator') == 'my-operator'


def test_sanitize_name_rejects_unusable_names():
    with pytest.raises(exceptions.FatalError):
        sanitize_name('---')


def test_load_config_defaults_without_pyproject(tmp_path):
    cfg = load_config(tmp_path)

    assert cfg.name is None
    assert cfg.leader_election is True


def test_load_config_from_project_name(tmp_path):
    (tmp_path / 'pyproject.toml').write_text('[project]\nname = "my_operator"\n')

    cfg = load_config(tmp_path)

    assert cfg.name == 'my-operator'


def test_load_config_tool_chopf_wins_over_project(tmp_path):
    (tmp_path / 'pyproject.toml').write_text(
        '[project]\nname = "my-operator"\n'
        '\n[tool.chopf]\nname = "other-name"\nleader-election = false\n'
    )

    cfg = load_config(tmp_path)

    assert cfg.name == 'other-name'
    assert cfg.leader_election is False


def test_resolve_name_explicit_wins(tmp_path):
    (tmp_path / 'pyproject.toml').write_text('[project]\nname = "my-operator"\n')

    assert resolve_name('explicit', tmp_path) == 'explicit'


def test_resolve_name_fails_loudly_without_any_source(tmp_path):
    with pytest.raises(exceptions.FatalError, match='--name'):
        resolve_name(cwd=tmp_path)


def test_image_from_repository_known_forges():
    assert (
        image_from_repository('https://github.com/MyOrg/My-Operator.git')
        == 'ghcr.io/myorg/my-operator'
    )
    assert (
        image_from_repository('https://gitlab.com/my-group/my-operator')
        == 'registry.gitlab.com/my-group/my-operator'
    )


def test_image_from_repository_unknown_sources():
    assert image_from_repository('https://codeberg.org/org/repo') is None
    assert image_from_repository(None) is None


def test_load_config_image_from_tool_chopf(tmp_path):
    (tmp_path / 'pyproject.toml').write_text(
        '[project]\nname = "my-operator"\n'
        '[project.urls]\nRepository = "https://github.com/org/my-operator"\n'
        '\n[tool.chopf]\nimage = "registry.example.com/custom/my-operator:v2"\n'
    )

    cfg = load_config(tmp_path)

    assert cfg.image == 'registry.example.com/custom/my-operator:v2'


def test_load_config_image_derived_from_repository_url(tmp_path):
    (tmp_path / 'pyproject.toml').write_text(
        '[project]\nname = "my-operator"\n'
        '[project.urls]\nRepository = "https://github.com/org/my-operator"\n'
    )

    cfg = load_config(tmp_path)

    assert cfg.image == 'ghcr.io/org/my-operator'


def test_resolve_image_precedence(tmp_path):
    (tmp_path / 'pyproject.toml').write_text(
        '[project]\nname = "my-operator"\n'
        '[project.urls]\nRepository = "https://github.com/org/my-operator"\n'
    )

    assert resolve_image('explicit:v1', cwd=tmp_path) == 'explicit:v1'
    assert resolve_image(cwd=tmp_path) == 'ghcr.io/org/my-operator'


def test_resolve_image_falls_back_to_name_placeholder(tmp_path):
    assert resolve_image(cwd=tmp_path, name='my-operator') == 'my-operator:latest'
