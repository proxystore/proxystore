"""Tests of the iroh behavior which the peer manager depends on.

The bindings of iroh only expose some errors as strings. These tests use
real iroh endpoints so an upgrade of iroh which changes this behavior fails
here with a message which says what to update.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator

import iroh
import pytest

from proxystore.endpoint.identity import EndpointId
from proxystore.endpoint.p2p.manager import _closed_with
from proxystore.endpoint.p2p.manager import _unsupported_protocol
from proxystore.endpoint.p2p.manager import CloseCode
from proxystore.endpoint.p2p.manager import PeerManager
from proxystore.endpoint.protocol import alpn
from proxystore.endpoint.protocol import Message
from proxystore.endpoint.protocol import Op
from proxystore.endpoint.protocol import PROTOCOL_VERSION
from proxystore.endpoint.protocol import Request
from proxystore.endpoint.protocol import Status
from testing.p2p import connect_peers
from testing.p2p import local_peer_manager
from testing.utils import wait_until


async def _ok(peer: EndpointId, request: Message) -> Message:
    return Message(Status.OK, b'')


@pytest.fixture
async def peers() -> AsyncGenerator[tuple[PeerManager, PeerManager], None]:
    manager1 = local_peer_manager()
    manager2 = local_peer_manager()
    await manager1.start(_ok)
    await manager2.start(_ok)
    connect_peers(manager1, manager2)
    yield manager1, manager2
    await manager1.close()
    await manager2.close()


async def test_unsupported_protocol_error(peers) -> None:
    manager1, manager2 = peers
    # The protocol (ALPN) of a newer version which the peer does not accept.
    with pytest.raises(iroh.IrohError) as exc_info:
        await manager1.endpoint.connect(
            manager2.addr(),
            alpn(PROTOCOL_VERSION + 1),
        )

    error = exc_info.value
    assert error.is_kind(iroh.IrohErrorKind.CONNECT)
    assert _unsupported_protocol(error), (
        'iroh changed the error raised when a peer does not accept the '
        f'protocol to {error.message()!r}. Update _unsupported_protocol() in '
        'proxystore/endpoint/p2p/manager.py.'
    )


@pytest.mark.parametrize('code', list(CloseCode))
async def test_close_reason_format(peers, code: CloseCode) -> None:
    manager1, manager2 = peers
    request = Message(Op.PING, Request(key=None).encode())
    await manager1.request(manager2.id, request)
    connection = manager1._preferred[manager2.id].connection

    # Closing the connection on one side gives the other side the code.
    manager2._close_peer(manager1.id, code, b'reason')
    await wait_until(lambda: connection.close_reason() is not None)

    reason = connection.close_reason()
    assert reason is not None
    others = [other for other in CloseCode if other != code]
    assert _closed_with(reason, code), (
        f'iroh changed the format of close reasons to {reason!r}. Update '
        '_closed_with() in proxystore/endpoint/p2p/manager.py.'
    )
    assert not any(_closed_with(reason, other) for other in others)
