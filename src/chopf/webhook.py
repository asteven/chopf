"""HTTPS server for the conversion webhook.

The API server calls this endpoint synchronously for every read, write,
list and watch of a CRD that serves multiple versions — it is on the
critical path, which is why we serve it with uvicorn rather than a
hand-rolled HTTP loop.

TLS is mandatory. The certificates are provisioned by cert-manager
(the generated manifests carry a Certificate and the CRD gets its
caBundle injected by cainjector) and land in the pod as a mounted
secret — the same layout controller-runtime uses.

TODO: cert-manager rotates the secret without restarting the pod;
the server currently picks up new certificates only on restart.
"""

import contextlib
import logging
import pathlib

import uvicorn

from . import exceptions

__all__ = [
    'WebhookServer',
]

log = logging.getLogger(__name__)

#: Defaults match the generated manifests (see builder/_manifests.py).
DEFAULT_PORT = 9443
DEFAULT_CERT_DIR = '/tmp/k8s-webhook-server/serving-certs'


class WebhookError(exceptions.Error):
    pass


class _Server(uvicorn.Server):
    """Uvicorn server that leaves signal handling to the manager.

    uvicorn's serve() captures SIGINT/SIGTERM and re-raises them after
    shutdown; the manager has its own signal handling driving the task
    group's cancel scope, which would double-handle.
    """

    @contextlib.contextmanager
    def capture_signals(self):
        yield


class WebhookServer:
    """Serves the conversion webhook over HTTPS as a managed task."""

    def __init__(
        self, app, host='0.0.0.0', port=DEFAULT_PORT, cert_dir=DEFAULT_CERT_DIR
    ):
        cert_dir = pathlib.Path(cert_dir)
        self.cert_file = cert_dir / 'tls.crt'
        self.key_file = cert_dir / 'tls.key'
        config = uvicorn.Config(
            app,
            host=host,
            port=port,
            ssl_certfile=str(self.cert_file),
            ssl_keyfile=str(self.key_file),
            log_level='warning',
        )
        self.server = _Server(config)

    async def serve(self):
        if not self.cert_file.exists() or not self.key_file.exists():
            raise WebhookError(
                'conversion webhook needs TLS certificates at '
                f'{self.cert_file.parent} — the generated manifests '
                'provision them via cert-manager'
            )
        log.info('serving conversion webhook on %s', self.server.config.port)
        await self.server.serve()

    def stop(self):
        self.server.should_exit = True
