"""Smoke test for examples/chaospod, the reference implementation.

Loads the example the same way the CLI does (chopf run/manifest
--modules examples.chaospod) and verifies that the user-facing flow
works end to end: decorators register on the manager singleton and CRD
generation produces valid, parseable YAML.

Note: loading the example registers into the process-wide chopf manager
singleton and resource registry — that is exactly what the CLI relies
on, and no other test reads that singleton.
"""

import sys
from pathlib import Path

import yaml

# The example is loaded as the `examples.chaospod` package from the
# repository root, like `chopf run --modules examples.chaospod` does.
sys.path.insert(0, str(Path(__file__).parent.parent))

from chopf.cli import loaders


def test_chaospod_example_loads_via_the_cli_loader():
    loaders.preload(modules=['examples.chaospod'])

    import chopf
    from examples.chaospod.resource import ChaosPod

    # The controller decorator registered a builder for ChaosPod.
    builders = chopf.manager._builders['controller']
    assert any(builder.resource is ChaosPod for builder in builders.values())

    # And the resource registered for membership.
    assert ChaosPod in chopf.manager.resources


def test_chaospod_crd_generation_produces_valid_yaml():
    loaders.preload(modules=['examples.chaospod'])

    from chopf.resources import all_crds, resources_to_yaml

    # The registry is process-wide; other tests may have registered
    # their own resources.
    crds = [crd for crd in all_crds() if crd.spec.names.kind == 'ChaosPod']
    assert len(crds) == 1

    documents = list(yaml.safe_load_all(resources_to_yaml(*crds)))
    assert [doc['kind'] for doc in documents] == ['CustomResourceDefinition']
    assert documents[0]['spec']['group'] == 'examples.chopf'
