# License: MIT
# Copyright © 2024 Frequenz Energy-as-a-Service GmbH

"""Tests for the BaseApiClient class."""

from collections.abc import Callable
from dataclasses import dataclass
from unittest import mock

import grpc.aio
import pytest
import pytest_mock

from frequenz.client.base.channel import ChannelOptions, SslOptions
from frequenz.client.base.client import (
    BaseApiClient,
    StubT,
    call_stub_method,
)
from frequenz.client.base.exception import ClientNotConnected, UnknownError


def _auto_connect_name(auto_connect: bool) -> str:
    return f"{auto_connect=}"


def _assert_is_disconnected(client: BaseApiClient[StubT]) -> None:
    """Assert that the client is disconnected."""
    assert not client.is_connected

    with pytest.raises(ClientNotConnected) as exc_info:
        _ = client.channel
    exc = exc_info.value
    assert exc.server_url == _DEFAULT_SERVER_URL
    assert exc.operation == "channel"

    with pytest.raises(ClientNotConnected) as exc_info:
        _ = client.channel
    exc = exc_info.value
    assert exc.server_url == _DEFAULT_SERVER_URL
    assert exc.operation == "channel"


@dataclass(kw_only=True, frozen=True)
class _ClientMocks:
    stub: mock.MagicMock
    create_stub: mock.MagicMock
    channel: mock.MagicMock
    parse_grpc_uri: mock.MagicMock


_DEFAULT_SERVER_URL = "grpc://localhost"


def create_client_with_mocks(  # pylint: disable=too-many-arguments
    mocker: pytest_mock.MockFixture,
    *,
    auto_connect: bool = True,
    server_url: str = _DEFAULT_SERVER_URL,
    channel_defaults: ChannelOptions | None = None,
    auth_key: str | None = None,
    sign_secret: str | None = None,
) -> tuple[BaseApiClient[mock.MagicMock], _ClientMocks]:
    """Create a BaseApiClient instance with mocks."""
    mock_stub = mock.MagicMock(name="stub")
    mock_create_stub = mock.MagicMock(name="create_stub", return_value=mock_stub)
    mock_channel = mock.MagicMock(name="channel", spec=grpc.aio.Channel)
    mock_parse_grpc_uri = mocker.patch(
        "frequenz.client.base.client.parse_grpc_uri", return_value=mock_channel
    )
    kwargs = {}
    if channel_defaults is not None:
        kwargs["channel_defaults"] = channel_defaults
    client = BaseApiClient(
        server_url=server_url,
        create_stub=mock_create_stub,
        connect=auto_connect,
        auth_key=auth_key,
        sign_secret=sign_secret,
        **kwargs,
    )
    return client, _ClientMocks(
        stub=mock_stub,
        create_stub=mock_create_stub,
        channel=mock_channel,
        parse_grpc_uri=mock_parse_grpc_uri,
    )


@pytest.mark.parametrize("auto_connect", [True, False], ids=_auto_connect_name)
def test_base_api_client_init(
    auto_connect: bool,
    mocker: pytest_mock.MockFixture,
) -> None:
    """Test initializing the BaseApiClient."""
    client, mocks = create_client_with_mocks(mocker, auto_connect=auto_connect)
    assert client.server_url == _DEFAULT_SERVER_URL
    if auto_connect:
        mocks.parse_grpc_uri.assert_called_once_with(
            client.server_url,
            [],
            defaults=ChannelOptions(),
        )
        assert client.channel is mocks.channel
        assert client._stub is mocks.stub  # pylint: disable=protected-access
        assert client.is_connected
        mocks.create_stub.assert_called_once_with(mocks.channel)
    else:
        _assert_is_disconnected(client)
        mocks.parse_grpc_uri.assert_not_called()
        mocks.create_stub.assert_not_called()


def test_base_api_client_init_with_channel_defaults(
    mocker: pytest_mock.MockFixture,
) -> None:
    """Test initializing the BaseApiClient with channel defaults."""
    channel_defaults = ChannelOptions(ssl=SslOptions(enabled=False))
    client, mocks = create_client_with_mocks(mocker, channel_defaults=channel_defaults)
    assert client.server_url == _DEFAULT_SERVER_URL
    mocks.parse_grpc_uri.assert_called_once_with(
        client.server_url,
        [],
        defaults=channel_defaults,
    )
    assert client.channel is mocks.channel
    assert client._stub is mocks.stub  # pylint: disable=protected-access
    assert client.is_connected
    mocks.create_stub.assert_called_once_with(mocks.channel)


@pytest.mark.parametrize(
    "new_server_url", [None, _DEFAULT_SERVER_URL, "grpc://localhost:50051"]
)
@pytest.mark.parametrize("auto_connect", [True, False], ids=_auto_connect_name)
def test_base_api_client_connect(
    new_server_url: str | None,
    auto_connect: bool,
    mocker: pytest_mock.MockFixture,
) -> None:
    """Test connecting the BaseApiClient."""
    client, mocks = create_client_with_mocks(mocker, auto_connect=auto_connect)
    # We want to check only what happens when we call connect, so we reset the mocks
    # that were called during initialization
    mocks.parse_grpc_uri.reset_mock()
    mocks.create_stub.reset_mock()

    same_url = new_server_url is None or new_server_url == _DEFAULT_SERVER_URL
    if auto_connect and not same_url:
        with pytest.raises(RuntimeError, match=r"await disconnect\(\)"):
            client.connect(new_server_url)
    else:
        client.connect(new_server_url)

    assert client.channel is mocks.channel
    assert client._stub is mocks.stub  # pylint: disable=protected-access
    assert client.is_connected

    if auto_connect or same_url:
        assert client.server_url == _DEFAULT_SERVER_URL
    else:
        assert client.server_url == new_server_url

    if auto_connect:
        mocks.parse_grpc_uri.assert_not_called()
        mocks.create_stub.assert_not_called()
        mocks.channel.close.assert_not_awaited()
    else:
        mocks.parse_grpc_uri.assert_called_once_with(
            client.server_url,
            [],
            defaults=ChannelOptions(),
        )
        mocks.create_stub.assert_called_once_with(mocks.channel)


@pytest.mark.parametrize("credential", ["auth_key", "sign_secret"])
@pytest.mark.parametrize("new_value", ["new", None])
def test_connect_rejects_credential_changes(
    credential: str, new_value: str | None, mocker: pytest_mock.MockFixture
) -> None:
    """Keep the current connection and credentials after a rejected change."""
    client, mocks = create_client_with_mocks(
        mocker, auth_key="original", sign_secret="original"
    )

    with pytest.raises(RuntimeError, match=r"await disconnect\(\)"):
        client.connect(**{credential: new_value})

    client.connect(auth_key="original", sign_secret="original")
    client.connect()
    assert client.channel is mocks.channel
    mocks.channel.close.assert_not_awaited()
    assert mocks.parse_grpc_uri.call_count == 1
    assert mocks.create_stub.call_count == 1


async def test_connect_applies_new_settings_after_disconnect(
    mocker: pytest_mock.MockFixture,
) -> None:
    """Create a new channel with new settings after closing the previous one."""
    client, mocks = create_client_with_mocks(
        mocker, auth_key="original", sign_secret="original"
    )
    next_channel = mock.MagicMock(spec=grpc.aio.Channel)
    mocks.parse_grpc_uri.return_value = next_channel

    await client.disconnect()
    client.connect("grpc://localhost:50051", auth_key=None, sign_secret=None)

    mocks.channel.close.assert_awaited_once_with(grace=None)
    assert client.server_url == "grpc://localhost:50051"
    assert client.channel is next_channel
    mocks.parse_grpc_uri.assert_called_with(
        client.server_url, [], defaults=ChannelOptions()
    )
    mocks.create_stub.assert_called_with(next_channel)


@pytest.mark.parametrize("fail_at", ["parse_grpc_uri", "create_stub"])
def test_connect_keeps_settings_after_failure(
    fail_at: str, mocker: pytest_mock.MockFixture
) -> None:
    """Retain the last settings if the new channel or stub cannot be created."""
    client, mocks = create_client_with_mocks(mocker, auto_connect=False)
    failing_mock = getattr(mocks, fail_at)
    failing_mock.side_effect = ValueError("cannot connect")

    with pytest.raises(ValueError, match="cannot connect"):
        client.connect("grpc://localhost:50051", auth_key="new", sign_secret="new")

    _assert_is_disconnected(client)
    failing_mock.side_effect = None
    client.connect()
    mocks.parse_grpc_uri.assert_called_with(
        _DEFAULT_SERVER_URL, [], defaults=ChannelOptions()
    )


async def test_base_api_client_disconnect(mocker: pytest_mock.MockFixture) -> None:
    """Test disconnecting the BaseApiClient."""
    client, mocks = create_client_with_mocks(mocker, auto_connect=True)

    await client.disconnect()

    # A second disconnect should be a no-op.
    await client.disconnect()
    mocks.channel.close.assert_awaited_once_with(grace=None)
    assert client.server_url == _DEFAULT_SERVER_URL
    _assert_is_disconnected(client)


@pytest.mark.parametrize("auto_connect", [True, False], ids=_auto_connect_name)
async def test_base_api_client_async_context_manager(
    auto_connect: bool,
    mocker: pytest_mock.MockFixture,
) -> None:
    """Test using the BaseApiClient as an async context manager."""
    client, mocks = create_client_with_mocks(mocker, auto_connect=auto_connect)
    # We want to check only what happens when we enter the context manager, so we reset
    # the mocks that were called during initialization
    mocks.parse_grpc_uri.reset_mock()
    mocks.create_stub.reset_mock()

    async with client:
        assert client.channel is mocks.channel
        assert client._stub is mocks.stub  # pylint: disable=protected-access
        assert client.is_connected
        mocks.channel.close.assert_not_awaited()
        # If we were previously connected, the client should not reconnect when entering
        # the context manager
        if auto_connect:
            mocks.parse_grpc_uri.assert_not_called()
            mocks.create_stub.assert_not_called()
        else:
            mocks.parse_grpc_uri.assert_called_once_with(
                client.server_url,
                [],
                defaults=ChannelOptions(),
            )
            mocks.create_stub.assert_called_once_with(mocks.channel)

    mocks.channel.close.assert_awaited_once_with(grace=None)
    assert client.server_url == _DEFAULT_SERVER_URL
    _assert_is_disconnected(client)


async def test_disconnect_override(mocker: pytest_mock.MockFixture) -> None:
    """Run subclass cleanup for explicit disconnect and exceptional context exit."""
    calls: list[bool] = []

    class Client(BaseApiClient[object]):
        """Record each call to the cleanup override."""

        async def disconnect(self) -> None:
            calls.append(self.is_connected)
            await super().disconnect()

    channel = mocker.patch("frequenz.client.base.client.parse_grpc_uri").return_value
    channel.close = mock.AsyncMock()
    client = Client(_DEFAULT_SERVER_URL, create_stub=lambda _: object())
    client.connect()
    await client.disconnect()
    with pytest.raises(ValueError, match="body failed"):
        async with client:
            raise ValueError("body failed")

    assert calls == [True, True]
    assert channel.close.await_count == 2
    _assert_is_disconnected(client)


def _transform_name(transform: bool) -> str:
    return "transform" if transform else "no_transform"


@pytest.fixture
def mock_transform() -> mock.MagicMock:
    """Return a mock transform function."""
    return mock.MagicMock(name="transform", spec=Callable[[int], int], return_value=2)


@pytest.mark.parametrize(
    "method_name",
    [None, "method"],
)
@pytest.mark.parametrize(
    "transform",
    [True, False],
    ids=_transform_name,
)
async def test_call_stub_method_not_connected(
    method_name: str, transform: bool, mock_transform: mock.MagicMock | None
) -> None:
    """Test calling a stub method when the client is not connected."""
    mock_client = mock.MagicMock(name="client", spec=BaseApiClient)
    mock_client.is_connected = False
    mock_client.server_url = "server_url"
    mock_stub_method = mock.AsyncMock(name="stub_method")
    if not transform:
        mock_transform = None

    with pytest.raises(ClientNotConnected) as exc_info:
        _ = await call_stub_method(
            mock_client,
            mock_stub_method,
            transform=mock_transform,
            method_name=method_name,
        )
    mock_stub_method.assert_not_called()
    assert exc_info.value.server_url == "server_url"
    assert exc_info.value.operation == (
        method_name or "test_call_stub_method_not_connected"
    )
    if mock_transform:
        mock_transform.assert_not_called()


@pytest.mark.parametrize(
    "method_name",
    [None, "method"],
)
@pytest.mark.parametrize(
    "transform",
    [True, False],
    ids=_transform_name,
)
async def test_call_stub_method_exception(
    method_name: str,
    transform: bool,
    mock_transform: mock.MagicMock | None,
) -> None:
    """Test calling a stub method that raises an exception."""
    mock_client = mock.MagicMock(name="client", spec=BaseApiClient)
    mock_client.is_connected = True
    mock_client.server_url = "server_url"
    exception = grpc.aio.AioRpcError(
        grpc.StatusCode.UNKNOWN,
        mock.MagicMock(name="initial_metadata"),
        mock.MagicMock(name="trailing_metadata"),
        "details",
        "debug_error_string",
    )
    mock_stub_method = mock.MagicMock(name="stub_method", side_effect=exception)
    if not transform:
        mock_transform = None

    with pytest.raises(UnknownError) as exc_info:
        _ = await call_stub_method(
            mock_client,
            mock_stub_method,
            transform=mock_transform,
            method_name=method_name,
        )
    mock_stub_method.assert_called_once_with()
    assert exc_info.value.server_url == "server_url"
    assert exc_info.value.operation == (
        method_name or "test_call_stub_method_exception"
    )
    assert exc_info.value.__cause__ is exception
    assert exc_info.value.grpc_error is exception
    if mock_transform:
        mock_transform.assert_not_called()


@pytest.mark.parametrize(
    "method_name",
    [None, "method"],
)
@pytest.mark.parametrize(
    "transform",
    [True, False],
    ids=_transform_name,
)
async def test_call_stub_method_success(
    method_name: str,
    transform: bool,
    mock_transform: mock.MagicMock | None,
) -> None:
    """Test calling a stub method that succeeds."""
    mock_client = mock.MagicMock(name="client", spec=BaseApiClient)
    mock_client.is_connected = True
    mock_client.server_url = "server_url"
    mock_stub_method = mock.AsyncMock(name="stub_method", return_value=1)
    if not transform:
        mock_transform = None

    response = await call_stub_method(
        mock_client,
        mock_stub_method,
        transform=mock_transform,
        method_name=method_name,
    )

    mock_stub_method.assert_called_once_with()
    assert response == (2 if transform else 1)
    if mock_transform:
        mock_transform.assert_called_once_with(1)


async def test_create_interceptors(mocker: pytest_mock.MockFixture) -> None:
    """Test that the client constructor creates the interceptors as expected."""
    url = "grpc://localhost:2355?keep_alive=0"
    _, mocks = create_client_with_mocks(
        mocker,
        auto_connect=True,
        server_url=url,
        auth_key="hunter2",
        sign_secret="password1245",
    )

    mocks.parse_grpc_uri.assert_called_once_with(
        url, [mock.ANY, mock.ANY, mock.ANY, mock.ANY], defaults=ChannelOptions()
    )
    args, _ = mocks.parse_grpc_uri.call_args
    interceptors = args[1]
    for interceptor in interceptors:
        assert isinstance(interceptor, grpc.aio.ClientInterceptor)
