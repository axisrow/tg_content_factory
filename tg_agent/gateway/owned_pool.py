"""Every operation, an ephemeral lease included, borrows the gateway's persistent connection."""

from tg_agent.telegram.client_pool import ClientPool


class GatewayClientPool(ClientPool):
    async def _acquire_from_lease(self, account_lease, *, force_native=False, **options):
        # Legacy callers may request an isolated ephemeral lease (``force_native`` —
        # the name predates #2285). In shared mode connection ownership stays with
        # the gateway for every operation.
        return await super()._acquire_from_lease(account_lease, force_native=False, **options)
