"""Certification routes."""

from __future__ import annotations

from fastapi import Request

from skifer.services.container import ServiceContainer


_MAX_OBSERVATION_BYTES = 64 * 1024


def build(container: ServiceContainer):
    from fastapi import APIRouter, Depends
    from starlette.concurrency import run_in_threadpool
    from skifer.api.security import Scope
    from skifer.services import RequestContext, SCOPE_CONTRACTS_READ, SCOPE_CONTROL_TOTALS_READ
    from skifer.services.governance import ObservationTooLarge, parse_observed_counts

    router = APIRouter(tags=["certifications"])
    svc = container.governance

    @router.get("/certifications/{dataset}/history")
    def history(
        dataset: str,
        limit: int = 50,
        ctx: RequestContext = Depends(Scope(SCOPE_CONTRACTS_READ)),
    ) -> list[dict]:
        return svc.list_certification_history(ctx, dataset, limit=limit)

    @router.get("/certifications/{dataset}")
    def certification(
        dataset: str,
        ctx: RequestContext = Depends(Scope(SCOPE_CONTRACTS_READ)),
    ) -> dict:
        return svc.get_certification(ctx, dataset).to_dict()

    @router.get("/certifications/{dataset}/totals")
    def totals(dataset: str, ctx: RequestContext = Depends(Scope(SCOPE_CONTROL_TOTALS_READ))) -> dict[str, int]:
        return svc.get_control_totals(ctx, dataset)

    @router.post("/certifications/{dataset}/verify", openapi_extra={"requestBody": {
        "required": True, "content": {"application/json": {"schema": {
            "type": "object", "additionalProperties": {"type": "integer", "minimum": 0},
        }}},
    }})
    async def verify(dataset: str, request: Request,
                     ctx: RequestContext = Depends(Scope(SCOPE_CONTRACTS_READ))) -> dict:
        body = bytearray()
        async for chunk in request.stream():
            if len(body) + len(chunk) > _MAX_OBSERVATION_BYTES:
                raise ObservationTooLarge("Observation body too large.")
            body.extend(chunk)
        observed = parse_observed_counts(body)
        return await run_in_threadpool(svc.verify_control_totals, ctx, dataset, observed)

    return router
