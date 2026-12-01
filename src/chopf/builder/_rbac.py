"""RBAC declarations, collected at import time.

Operators declare permissions with rbac()/resource_rbac() next to
their controllers — the import-time side effects land in the default
registry as frozen rules. The CLI generation commands set the
registry's operator name, then serialize: roles are materialized and
named only at output time, so declarations that already ran (chopf's
own controllers are imported when the CLI starts) are named correctly
too.

The declaration style mirrors kubebuilder's +kubebuilder:rbac markers:
https://book.kubebuilder.io/reference/markers/rbac.html
"""

import re

from lightkube.models.meta_v1 import ObjectMeta
from lightkube.models.rbac_v1 import PolicyRule
from lightkube.resources.rbac_authorization_v1 import ClusterRole, Role

from ..resources import identity, resources_to_yaml


def manager_role_name(operator_name, namespace=None):
    """The name of the operator's role — one ClusterRole, plus one Role
    per namespace for rules declared with an explicit namespace."""
    if namespace is None:
        return f'{operator_name}-manager-role'
    return f'{operator_name}-manager-role-{namespace}'


def _split(value):
    """Accept comma/semicolon separated strings as well as lists."""
    if isinstance(value, str):
        return re.split('[,;]', value)
    return value


def _rule_key(rule):
    return (
        rule.verbs,
        rule.apiGroups,
        rule.nonResourceURLs,
        rule.resourceNames,
        rule.resources,
    )


class RbacRegistry:
    """Collects rbac()/resource_rbac() declarations as rules per
    namespace. Roles are materialized — and named after the operator —
    only when serialized, so the operator name can be set any time
    before output, regardless of when the declarations ran."""

    def __init__(self, operator_name='chopf'):
        self.operator_name = operator_name
        self._rules = {}

    def role(self, namespace=None):
        metadata = ObjectMeta(
            name=manager_role_name(self.operator_name, namespace),
            namespace=namespace,
        )
        rules = self._rules.get(namespace, [])
        if namespace is None:
            return ClusterRole(metadata=metadata, rules=rules)
        return Role(metadata=metadata, rules=rules)

    def roles(self):
        """The roles collected so far: the ClusterRole first, then one
        Role per namespace that has namespaced rules."""
        return [self.role(namespace) for namespace in self._rules]

    def roles_yaml(self):
        # TODO: possible optimization: merge rules which grant the same
        #       access, e.g all rules that have the same 'verbs'.
        return resources_to_yaml(*self.roles())

    def rbac(
        self,
        resources=None,
        groups=None,
        verbs=None,
        resource_names=None,
        namespace=None,
        urls=None,
    ):
        rules = self._rules.setdefault(namespace, [])
        rule = PolicyRule(
            verbs=_split(verbs),
            apiGroups=_split(groups),
            nonResourceURLs=_split(urls),
            resourceNames=_split(resource_names),
            resources=_split(resources),
        )
        # Declarations are import-time side effects and may repeat the
        # same rule; only collect it once.
        if not any(_rule_key(existing) == _rule_key(rule) for existing in rules):
            rules.append(rule)

    def resource_rbac(
        self,
        resource,
        subresources=None,
        verbs=None,
        resource_names=None,
        namespace=None,
        urls=None,
    ):
        """Declare rules for a resource class, deriving group and plural
        from the class instead of spelling them out."""
        info = identity.api_info(resource)
        if subresources:
            resources = [f'{info.plural}/{s}' for s in _split(subresources)]
        else:
            resources = [info.plural]
        self.rbac(
            resources=resources,
            groups=[info.resource.group],
            verbs=verbs,
            resource_names=resource_names,
            namespace=namespace,
            urls=urls,
        )


# The default registry collects declarations made through the public
# module-level API (chopf.rbac / chopf.resource_rbac).
_default_registry = RbacRegistry()


def set_operator_name(name):
    """Set the operator name anchoring the generated role names.

    Roles are named at serialization time, so this may be called at any
    point before output — declarations that already ran (e.g. chopf's
    own controllers, imported when the CLI starts) are covered too.
    """
    _default_registry.operator_name = name


def rbac(*args, **kwargs):
    return _default_registry.rbac(*args, **kwargs)


def resource_rbac(*args, **kwargs):
    return _default_registry.resource_rbac(*args, **kwargs)


def roles():
    return _default_registry.roles()


def roles_yaml():
    return _default_registry.roles_yaml()
