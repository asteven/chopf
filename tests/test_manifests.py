"""Tests for chopf.builder._manifests — the flat ./config tree.

Everything in the tree is pure-generated from the operator name plus
the code registries, so files are overwritten on every run. The only
exception is kustomization.yaml: scaffolded once, then owned by the
user.
"""

import yaml
from typer.testing import CliRunner

from chopf.builder import _manifests, _rbac
from chopf.cli import app

runner = CliRunner()


def test_build_cluster_role_binding():
    binding = _manifests.build_cluster_role_binding('my-operator')

    assert binding.metadata.name == 'my-operator-manager-rolebinding'
    assert binding.roleRef.kind == 'ClusterRole'
    assert binding.roleRef.name == 'my-operator-manager-role'
    (subject,) = binding.subjects
    assert subject.kind == 'ServiceAccount'
    assert subject.name == 'my-operator'
    # No namespace: set by the user via kustomize at deploy time.
    assert subject.namespace is None


def test_build_service_account():
    assert (
        _manifests.build_service_account('my-operator').metadata.name == 'my-operator'
    )


def test_build_deployment():
    deployment = _manifests.build_deployment(
        'my-operator', 'my-operator:latest', ['chopf', 'run', 'src/main.py']
    )

    assert deployment.metadata.name == 'my-operator'
    pod_spec = deployment.spec.template.spec
    assert pod_spec.serviceAccountName == 'my-operator'
    (container,) = pod_spec.containers
    assert container.image == 'my-operator:latest'
    assert container.args == ['chopf', 'run', 'src/main.py']


def test_run_args_with_leader_election():
    args = _manifests.run_args('my-operator', modules=['my.operator'])

    assert args == [
        'chopf',
        'run',
        '--leader-election-id',
        'my-operator',
        '--modules',
        'my.operator',
    ]


def test_run_args_without_leader_election():
    args = _manifests.run_args(
        'my-operator', paths=['src/main.py'], leader_election=False
    )

    assert args == ['chopf', 'run', 'src/main.py']


def test_write_manifests_creates_the_full_tree(tmp_path):
    written = _manifests.write_manifests(tmp_path, name='my-operator')

    expected = {
        'crd.yaml',
        'deployment.yaml',
        'kustomization.yaml',
        'rbac/role.yaml',
        'rbac/role_binding.yaml',
        'rbac/service_account.yaml',
    }
    assert {p.relative_to(tmp_path).as_posix() for p in written} == expected
    for path in written:
        content = path.read_text()
        if path.name != 'kustomization.yaml':
            assert content.startswith(_manifests.HEADER)
            # Every generated file must be parseable YAML.
            list(yaml.safe_load_all(content))
    kustomization = (tmp_path / 'kustomization.yaml').read_text()
    assert sorted(yaml.safe_load(kustomization)['resources']) == sorted(
        [
            'crd.yaml',
            'deployment.yaml',
            'rbac/role.yaml',
            'rbac/role_binding.yaml',
            'rbac/service_account.yaml',
        ]
    )


def test_write_manifests_never_overwrites_kustomization(tmp_path):
    _manifests.write_manifests(tmp_path, name='my-operator')
    kustomization = tmp_path / 'kustomization.yaml'
    kustomization.write_text('# user edited\nnamespace: operators\n')

    written = _manifests.write_manifests(tmp_path, name='my-operator')

    assert kustomization not in written
    assert kustomization.read_text() == '# user edited\nnamespace: operators\n'


def test_cli_manifests_command(tmp_path):
    result = runner.invoke(
        app,
        ['manifests', '--name', 'my-operator', '--output-dir', str(tmp_path)],
    )

    assert result.exit_code == 0, result.output
    deployment = yaml.safe_load((tmp_path / 'deployment.yaml').read_text())
    (container,) = deployment['spec']['template']['spec']['containers']
    assert container['args'] == ['chopf', 'run', '--leader-election-id', 'my-operator']


def test_cli_manifests_takes_name_and_image_from_pyproject(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / 'pyproject.toml').write_text(
        '[project]\nname = "my_operator"\n'
        '[project.urls]\nRepository = "https://github.com/Org/My_Operator"\n'
    )

    result = runner.invoke(app, ['manifests', '--output-dir', 'config'])

    assert result.exit_code == 0, result.output
    deployment = yaml.safe_load((tmp_path / 'config/deployment.yaml').read_text())
    (container,) = deployment['spec']['template']['spec']['containers']
    assert container['image'] == 'ghcr.io/org/my_operator'
    binding = yaml.safe_load((tmp_path / 'config/rbac/role_binding.yaml').read_text())
    assert binding['metadata']['name'] == 'my-operator-manager-rolebinding'


def test_cli_manifests_command_requires_a_name(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)

    result = runner.invoke(app, ['manifests', '--output-dir', str(tmp_path / 'config')])

    assert result.exit_code == 1
    assert '--name' in result.output


def test_cli_manifests_names_roles_after_the_operator(tmp_path, monkeypatch):
    # The default registry is process-global; give the command a fresh
    # one so the roles are (re)created under the resolved operator name.
    monkeypatch.setattr(_rbac, '_default_registry', _rbac.RbacRegistry())
    # A script is loaded fresh on every invocation (unlike an already
    # imported module), so this is independent of test ordering.
    script = tmp_path / 'operator.py'
    script.write_text(
        'import chopf\n'
        "chopf.rbac(groups=[''], resources=['configmaps'], verbs='get;list')\n"
    )

    output_dir = tmp_path / 'config'
    result = runner.invoke(
        app,
        [
            'manifests',
            '--name',
            'my-operator',
            '--output-dir',
            str(output_dir),
            str(script),
        ],
    )

    assert result.exit_code == 0, result.output
    role = (output_dir / 'rbac/role.yaml').read_text()
    assert 'my-operator-manager-role' in role
    assert 'chopf-manager-role' not in role
