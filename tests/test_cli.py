"""Tests for the chopf CLI.

Seam under test: `chopf run --leader-election-id` (or the
CHOPF_LEADER_ELECTION_ID env var) enables leader election on the
manager singleton — the deployment-layer switch for HA, next to
`replicas:` in the manifest.
"""

import pytest
from typer.testing import CliRunner

from chopf.cli import app

runner = CliRunner()


@pytest.fixture
def manager(monkeypatch):
    """The manager singleton with run() stubbed out; the leader
    election attributes are restored after the test."""
    import chopf

    calls = {}
    monkeypatch.setattr(
        chopf.manager, 'run', lambda **kwargs: calls.update(kwargs) or None
    )
    monkeypatch.setattr(chopf.manager, 'leader_election_id', None)
    return chopf.manager


def test_run_without_leader_election(manager):
    result = runner.invoke(app, ['run'])

    assert result.exit_code == 0, result.output
    assert manager.leader_election is False
    assert manager.leader_election_id is None


def test_run_with_leader_election_id_flag(manager):
    result = runner.invoke(app, ['run', '--leader-election-id', 'my-operator'])

    assert result.exit_code == 0, result.output
    assert manager.leader_election is True
    assert manager.leader_election_id == 'my-operator'


def test_run_with_leader_election_id_env_var(manager):
    result = runner.invoke(
        app, ['run'], env={'CHOPF_LEADER_ELECTION_ID': 'my-operator'}
    )

    assert result.exit_code == 0, result.output
    assert manager.leader_election is True
    assert manager.leader_election_id == 'my-operator'
