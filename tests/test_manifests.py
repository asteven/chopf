"""Tests for chopf.builder._manifests — the flat ./config tree.

Everything in the tree is pure-generated from the operator name plus
the code registries, so files are overwritten on every run. The only
exception is kustomization.yaml: scaffolded once, then owned by the
user.
"""

import yaml
from lightkube.models.meta_v1 import ObjectMeta
from typer.testing import CliRunner

from chopf import crd
from chopf.builder import _manifests, _rbac
from chopf.cli import app

runner = CliRunner()

# A kind with two versions and declared conversions: makes
# write_manifests generate the conversion webhook wiring.


@crd.model
class HookySpec:
    color: str = 'red'


@crd.model
class HookySpecV1:
    colour: str = 'red'


@crd.resource(
    group='manifests.test.chopf',
    version='v1',
    kind='Hooky',
    scope='Namespaced',
    storage=True,
)
class HookyV1:
    metadata: ObjectMeta
    spec: HookySpecV1


@crd.resource(
    group='manifests.test.chopf',
    version='v1alpha1',
    kind='Hooky',
    scope='Namespaced',
    storage=False,
)
class HookyV1alpha1:
    metadata: ObjectMeta
    spec: HookySpec

    def convert_to(self):
        return HookyV1(metadata=self.metadata, spec=HookySpecV1(colour=self.spec.color))

    @classmethod
    def convert_from(cls, hub):
        return cls(metadata=hub.metadata, spec=HookySpec(color=hub.spec.colour))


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
        'webhook.yaml',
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
            'webhook.yaml',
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


def _load_all(path):
    return [doc for doc in yaml.safe_load_all(path.read_text()) if doc is not None]


def test_write_manifests_with_conversions(tmp_path):
    _manifests.write_manifests(tmp_path, name='my-operator')

    # The CRD points at the webhook; cainjector fills the caBundle.
    crds = _load_all(tmp_path / 'crd.yaml')
    hooky = next(c for c in crds if c['spec']['names']['kind'] == 'Hooky')
    assert (
        hooky['metadata']['annotations']['cert-manager.io/inject-ca-from']
        == 'my-operator-system/my-operator-serving-cert'
    )
    conversion = hooky['spec']['conversion']
    assert conversion['strategy'] == 'Webhook'
    service = conversion['webhook']['clientConfig']['service']
    assert service['name'] == 'my-operator-webhook-service'
    assert service['namespace'] == 'my-operator-system'
    assert service['path'] == '/convert'
    assert conversion['webhook']['conversionReviewVersions'] == ['v1']

    # The webhook manifests: Service + cert-manager Issuer/Certificate.
    docs = _load_all(tmp_path / 'webhook.yaml')
    by_kind = {doc['kind']: doc for doc in docs}
    assert set(by_kind) == {'Service', 'Issuer', 'Certificate'}
    assert by_kind['Service']['metadata']['name'] == 'my-operator-webhook-service'
    assert by_kind['Certificate']['spec']['secretName'] == 'my-operator-webhook-cert'
    assert (
        'my-operator-webhook-service.my-operator-system.svc'
        in (by_kind['Certificate']['spec']['dnsNames'])
    )

    # The deployment serves the webhook port and mounts the certs.
    (deployment,) = _load_all(tmp_path / 'deployment.yaml')
    (container,) = deployment['spec']['template']['spec']['containers']
    assert container['ports'] == [{'name': 'webhook-server', 'containerPort': 9443}]
    (mount,) = container['volumeMounts']
    assert mount['name'] == 'webhook-certs'
    (volume,) = deployment['spec']['template']['spec']['volumes']
    assert volume['secret']['secretName'] == 'my-operator-webhook-cert'

    # The scaffolded kustomization carries the replacements keeping the
    # webhook wiring in sync with the user's namespace setting.
    kustomization = yaml.safe_load((tmp_path / 'kustomization.yaml').read_text())
    assert kustomization['namespace'] == 'my-operator-system'
    replacements = kustomization['replacements']
    targets = [t for r in replacements for t in r['targets']]
    crd_paths = [
        path
        for t in targets
        if t['select']['kind'] == 'CustomResourceDefinition'
        and t['select'].get('name') == 'hookys.manifests.test.chopf'
        for path in t['fieldPaths']
    ]
    assert crd_paths == [
        'spec.conversion.webhook.clientConfig.service.namespace',
        'metadata.annotations.[cert-manager.io/inject-ca-from]',
    ]
    cert_paths = [
        path
        for t in targets
        if t['select']['kind'] == 'Certificate'
        for path in t['fieldPaths']
    ]
    assert cert_paths == ['spec.dnsNames.0', 'spec.dnsNames.1']
    for replacement in replacements:
        assert replacement['source']['kind'] == 'Service'
        assert replacement['source']['name'] == 'my-operator-webhook-service'
        assert replacement['source']['fieldPath'] == 'metadata.namespace'


def test_write_manifests_warns_on_stale_kustomization(tmp_path, capsys):
    _manifests.write_manifests(tmp_path, name='my-operator')
    kustomization = tmp_path / 'kustomization.yaml'
    kustomization.write_text('# user edited\nresources: [crd.yaml]\n')

    _manifests.write_manifests(tmp_path, name='my-operator')

    out = capsys.readouterr().out
    assert 'webhook.yaml' in out
    # The warning includes the replacements block to add.
    assert 'replacements:' in out
    assert 'hookys.manifests.test.chopf' in out
