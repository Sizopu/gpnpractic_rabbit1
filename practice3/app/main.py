from __future__ import annotations

import asyncio
import os
from contextlib import asynccontextmanager
from dataclasses import dataclass
from time import perf_counter
from typing import Literal
from urllib.parse import quote

import httpx
from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, ValidationError


@dataclass(frozen=True)
class Settings:
    warehouse_base_url: str = "http://localhost:8090"
    warehouse_timeout_seconds: float = 2.0

    @classmethod
    def from_environment(cls) -> "Settings":
        base_url = os.getenv("WAREHOUSE_BASE_URL", cls.warehouse_base_url).rstrip("/")
        try:
            timeout = float(os.getenv("WAREHOUSE_TIMEOUT_SECONDS", "2.0"))
        except ValueError as exc:
            raise RuntimeError("WAREHOUSE_TIMEOUT_SECONDS must be a number") from exc
        if timeout <= 0:
            raise RuntimeError("WAREHOUSE_TIMEOUT_SECONDS must be greater than zero")
        return cls(
            warehouse_base_url=base_url,
            warehouse_timeout_seconds=timeout,
        )


class WarehouseAvailability(BaseModel):
    model_config = ConfigDict(extra="ignore")

    sku: str
    quantity: int = Field(ge=1)
    available: bool


class AvailabilityResult(BaseModel):
    sku: str
    quantity: int
    state: Literal["available", "insufficient", "unknown"]
    available: bool | None
    message: str
    warehouse_status: int | None
    response_time_ms: float
    wait_limit_seconds: float


IN_MEMORY_REQUESTS: dict[str, dict] = {
    "REQ-1001": {
        "number": "REQ-1001",
        "status": "Создана",
        "description": "Демонстрационная заявка на ремонт оборудования.",
        "items": [
            {"sku": "P-42", "quantity": 3},
        ],
    }
}


async def get_warehouse_client(request: Request) -> httpx.AsyncClient:
    return request.app.state.warehouse_client


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings.from_environment()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        timeout = httpx.Timeout(settings.warehouse_timeout_seconds)
        limits = httpx.Limits(max_connections=30, max_keepalive_connections=10)
        app.state.warehouse_client = httpx.AsyncClient(
            base_url=settings.warehouse_base_url,
            timeout=timeout,
            limits=limits,
        )
        try:
            yield
        finally:
            await app.state.warehouse_client.aclose()

    app = FastAPI(
        title="Сервис заявок на ремонт",
        description=(
            "Демонстрационный сервис: проверяет наличие запчастей на внешнем складе "
            "и позволяет получить заранее подготовленную заявку."
        ),
        version="1.0.0",
        lifespan=lifespan,
    )

    @app.get("/", tags=["Сервис"])
    async def root() -> dict[str, str]:
        return {
            "service": "Сервис заявок на ремонт",
            "docs": "/docs",
            "availability_endpoint": "/api/parts/{sku}/availability?quantity=3",
            "request_endpoint": "/api/requests/REQ-1001",
        }

    @app.get("/health", tags=["Сервис"])
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get(
        "/api/requests/{request_number}",
        tags=["Заявки"],
        summary="Просмотр заявки по номеру",
    )
    async def get_request(request_number: str) -> dict:
        """Return a prepared request without calling the warehouse."""
        prepared_request = IN_MEMORY_REQUESTS.get(request_number)
        if prepared_request is None:
            raise HTTPException(
                status_code=404,
                detail=f"Заявка с номером {request_number} не найдена.",
            )
        return prepared_request

    @app.get(
        "/api/parts/{sku}/availability",
        response_model=AvailabilityResult,
        responses={
            400: {"description": "Склад отклонил некорректный запрос."},
            404: {"description": "Артикул неизвестен складу."},
            502: {"description": "Склад вернул неожиданный или некорректный ответ."},
            503: {"description": "Склад временно недоступен; наличие неизвестно."},
            504: {"description": "Склад не ответил в установленный срок."},
        },
        tags=["Запчасти"],
        summary="Проверка наличия запчастей",
    )
    async def check_availability(
        sku: str,
        quantity: int = Query(ge=1, description="Требуемое количество запчастей"),
        warehouse_client: httpx.AsyncClient = Depends(get_warehouse_client),
    ):
        started_at = perf_counter()
        encoded_sku = quote(sku, safe="")
        warehouse_path = f"/v1/parts/{encoded_sku}/availability"

        try:
            # asyncio.timeout enforces a wall-clock deadline for the whole call;
            # HTTPX timeout additionally limits individual network operations.
            async with asyncio.timeout(settings.warehouse_timeout_seconds):
                response = await warehouse_client.get(
                    warehouse_path,
                    params={"quantity": quantity},
                )
        except (httpx.TimeoutException, TimeoutError):
            elapsed = round((perf_counter() - started_at) * 1000, 2)
            return JSONResponse(
                status_code=504,
                content=AvailabilityResult(
                    sku=sku,
                    quantity=quantity,
                    state="unknown",
                    available=None,
                    message=(
                        "Склад не ответил за отведённое время. "
                        "Наличие запчастей определить не удалось."
                    ),
                    warehouse_status=None,
                    response_time_ms=elapsed,
                    wait_limit_seconds=settings.warehouse_timeout_seconds,
                ).model_dump(),
            )
        except httpx.RequestError:
            elapsed = round((perf_counter() - started_at) * 1000, 2)
            return JSONResponse(
                status_code=503,
                content=AvailabilityResult(
                    sku=sku,
                    quantity=quantity,
                    state="unknown",
                    available=None,
                    message=(
                        "Склад временно недоступен. "
                        "Наличие запчастей остаётся неизвестным."
                    ),
                    warehouse_status=None,
                    response_time_ms=elapsed,
                    wait_limit_seconds=settings.warehouse_timeout_seconds,
                ).model_dump(),
            )

        elapsed = round((perf_counter() - started_at) * 1000, 2)

        if response.status_code == 200:
            try:
                warehouse_result = WarehouseAvailability.model_validate(response.json())
            except (ValueError, ValidationError):
                raise HTTPException(
                    status_code=502,
                    detail="Склад вернул ответ, не соответствующий ожидаемому формату.",
                )

            if warehouse_result.sku != sku or warehouse_result.quantity != quantity:
                raise HTTPException(
                    status_code=502,
                    detail="Склад вернул данные для другого артикула или количества.",
                )

            available = warehouse_result.available
            return AvailabilityResult(
                sku=sku,
                quantity=quantity,
                state="available" if available else "insufficient",
                available=available,
                message=(
                    "Запчастей достаточно."
                    if available
                    else "Запчастей недостаточно для выполнения заявки."
                ),
                warehouse_status=200,
                response_time_ms=elapsed,
                wait_limit_seconds=settings.warehouse_timeout_seconds,
            )

        if response.status_code == 400:
            raise HTTPException(
                status_code=400,
                detail="Склад отклонил запрос: проверьте артикул и количество.",
            )

        if response.status_code == 404:
            raise HTTPException(
                status_code=404,
                detail=f"Артикул {sku} не найден на складе.",
            )

        if response.status_code == 503:
            return JSONResponse(
                status_code=503,
                content=AvailabilityResult(
                    sku=sku,
                    quantity=quantity,
                    state="unknown",
                    available=None,
                    message=(
                        "Склад временно недоступен. "
                        "Наличие запчастей остаётся неизвестным."
                    ),
                    warehouse_status=503,
                    response_time_ms=elapsed,
                    wait_limit_seconds=settings.warehouse_timeout_seconds,
                ).model_dump(),
            )

        raise HTTPException(
            status_code=502,
            detail=f"Склад вернул неожиданный HTTP-код {response.status_code}.",
        )

    return app


app = create_app()
