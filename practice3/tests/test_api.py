from __future__ import annotations

import asyncio

import httpx
import pytest
from httpx import ASGITransport, AsyncClient

from app.main import Settings, create_app, get_warehouse_client


async def make_api_client(warehouse_client: AsyncClient, timeout: float = 2.0):
    app = create_app(
        Settings(
            warehouse_base_url="http://warehouse.test",
            warehouse_timeout_seconds=timeout,
        )
    )
    app.dependency_overrides[get_warehouse_client] = lambda: warehouse_client
    client = AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://service.test",
    )
    return client


@pytest.mark.asyncio
async def test_available_parts():
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/v1/parts/P-42/availability"
        assert request.url.params["quantity"] == "3"
        return httpx.Response(
            200,
            json={"sku": "P-42", "quantity": 3, "available": True},
        )

    warehouse = AsyncClient(transport=httpx.MockTransport(handler), base_url="http://warehouse.test")
    api = await make_api_client(warehouse)
    try:
        response = await api.get("/api/parts/P-42/availability?quantity=3")
        assert response.status_code == 200
        assert response.json()["state"] == "available"
        assert response.json()["available"] is True
    finally:
        await api.aclose()
        await warehouse.aclose()


@pytest.mark.asyncio
async def test_insufficient_parts():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={"sku": "P-42", "quantity": 3, "available": False},
        )

    warehouse = AsyncClient(transport=httpx.MockTransport(handler), base_url="http://warehouse.test")
    api = await make_api_client(warehouse)
    try:
        response = await api.get("/api/parts/P-42/availability?quantity=3")
        assert response.status_code == 200
        assert response.json()["state"] == "insufficient"
        assert response.json()["available"] is False
    finally:
        await api.aclose()
        await warehouse.aclose()


@pytest.mark.asyncio
async def test_warehouse_503_means_unknown_availability():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(503)

    warehouse = AsyncClient(transport=httpx.MockTransport(handler), base_url="http://warehouse.test")
    api = await make_api_client(warehouse)
    try:
        response = await api.get("/api/parts/P-42/availability?quantity=3")
        assert response.status_code == 503
        assert response.json()["state"] == "unknown"
        assert response.json()["available"] is None
    finally:
        await api.aclose()
        await warehouse.aclose()


@pytest.mark.asyncio
async def test_warehouse_timeout_returns_unknown_and_504():
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("warehouse did not answer")

    warehouse = AsyncClient(transport=httpx.MockTransport(handler), base_url="http://warehouse.test")
    api = await make_api_client(warehouse)
    try:
        response = await api.get("/api/parts/P-42/availability?quantity=3")
        assert response.status_code == 504
        assert response.json()["state"] == "unknown"
        assert response.json()["available"] is None
        assert response.json()["wait_limit_seconds"] == 2.0
    finally:
        await api.aclose()
        await warehouse.aclose()


@pytest.mark.asyncio
async def test_request_view_is_available_while_warehouse_call_is_pending():
    warehouse_response_ready = asyncio.Event()

    class SlowWarehouseTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            await warehouse_response_ready.wait()
            return httpx.Response(
                200,
                json={"sku": "P-42", "quantity": 3, "available": True},
            )

    warehouse = AsyncClient(
        transport=SlowWarehouseTransport(),
        base_url="http://warehouse.test",
    )
    api = await make_api_client(warehouse)
    try:
        availability_task = asyncio.create_task(
            api.get("/api/parts/P-42/availability?quantity=3")
        )
        await asyncio.sleep(0)

        request_response = await api.get("/api/requests/REQ-1001")
        assert request_response.status_code == 200
        assert request_response.json()["number"] == "REQ-1001"
        assert not availability_task.done(), "warehouse call unexpectedly finished early"

        warehouse_response_ready.set()
        availability_response = await availability_task
        assert availability_response.status_code == 200
    finally:
        warehouse_response_ready.set()
        await api.aclose()
        await warehouse.aclose()


@pytest.mark.parametrize(("warehouse_status", "expected_status"), [(400, 400), (404, 404)])
@pytest.mark.asyncio
async def test_warehouse_client_errors_are_reported_to_user(warehouse_status, expected_status):
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(warehouse_status)

    warehouse = AsyncClient(
        transport=httpx.MockTransport(handler),
        base_url="http://warehouse.test",
    )
    api = await make_api_client(warehouse)
    try:
        response = await api.get("/api/parts/P-42/availability?quantity=3")
        assert response.status_code == expected_status
        assert response.json()["detail"]
    finally:
        await api.aclose()
        await warehouse.aclose()


@pytest.mark.asyncio
async def test_total_deadline_cancels_a_slow_warehouse_call():
    class DelayedTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            await asyncio.sleep(0.2)
            return httpx.Response(200, json={"sku": "P-42", "quantity": 3, "available": True})

    warehouse = AsyncClient(transport=DelayedTransport(), base_url="http://warehouse.test")
    api = await make_api_client(warehouse, timeout=0.02)
    try:
        response = await api.get("/api/parts/P-42/availability?quantity=3")
        assert response.status_code == 504
        assert response.json()["state"] == "unknown"
        assert response.json()["wait_limit_seconds"] == 0.02
    finally:
        await api.aclose()
        await warehouse.aclose()


@pytest.mark.asyncio
async def test_request_not_found():
    warehouse = AsyncClient(transport=httpx.MockTransport(lambda request: httpx.Response(200)), base_url="http://warehouse.test")
    api = await make_api_client(warehouse)
    try:
        response = await api.get("/api/requests/REQ-404")
        assert response.status_code == 404
    finally:
        await api.aclose()
        await warehouse.aclose()
