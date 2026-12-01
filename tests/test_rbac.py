"""Tests for chopf.builder._rbac.RbacRegistry.

The registry collects rbac()/resource_rbac() declarations (import-time
side effects) into one ClusterRole plus one Role per namespace, all
named after the operator — the anchor every other generated manifest
references.
"""

import yaml

from chopf.builder._rbac import RbacRegistry, manager_role_name


def test_manager_role_name():
    assert manager_role_name('my-operator') == 'my-operator-manager-role'
    assert (
        manager_role_name('my-operator', 'team-a') == 'my-operator-manager-role-team-a'
    )


def test_cluster_role_is_named_after_the_operator():
    registry = RbacRegistry('my-operator')
    registry.rbac(groups=[''], resources=['configmaps'], verbs=['get', 'list'])

    (role,) = registry.roles()

    assert role.kind == 'ClusterRole'
    assert role.metadata.name == 'my-operator-manager-role'
    (rule,) = role.rules
    assert rule.resources == ['configmaps']
    assert rule.verbs == ['get', 'list']


def test_namespaced_rules_get_a_role_per_namespace():
    registry = RbacRegistry('my-operator')
    registry.rbac(groups=[''], resources=['secrets'], verbs=['get'], namespace='team-a')

    (role,) = registry.roles()

    assert role.kind == 'Role'
    assert role.metadata.name == 'my-operator-manager-role-team-a'
    assert role.metadata.namespace == 'team-a'


def test_string_arguments_are_split():
    registry = RbacRegistry('my-operator')
    registry.rbac(groups='apps;batch', resources=['deployments'], verbs='get,list')

    (rule,) = registry.role().rules

    assert rule.apiGroups == ['apps', 'batch']
    assert rule.verbs == ['get', 'list']


def test_identical_rules_are_collected_only_once():
    registry = RbacRegistry('my-operator')
    registry.rbac(groups=[''], resources=['configmaps'], verbs=['get'])
    registry.rbac(groups=[''], resources=['configmaps'], verbs=['get'])

    assert len(registry.role().rules) == 1


def test_operator_name_can_be_set_after_declarations():
    # chopf's own controllers declare their rules when the CLI package
    # is imported — before the CLI can resolve the operator name.
    registry = RbacRegistry()
    registry.rbac(groups=[''], resources=['configmaps'], verbs=['get'])

    registry.operator_name = 'my-operator'

    assert registry.role().metadata.name == 'my-operator-manager-role'


def test_roles_yaml_is_parseable():
    registry = RbacRegistry('my-operator')
    registry.rbac(groups=[''], resources=['configmaps'], verbs=['get'])

    (doc,) = list(yaml.safe_load_all(registry.roles_yaml()))

    assert doc['kind'] == 'ClusterRole'
    assert doc['metadata']['name'] == 'my-operator-manager-role'
