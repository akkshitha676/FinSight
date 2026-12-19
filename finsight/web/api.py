"""FinSight read-only portfolio service. Bind only to loopback."""
from datetime import date
from typing import Literal
from uuid import uuid4

from fastapi import Depends, FastAPI, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel, Field, StrictInt
from starlette.exceptions import HTTPException

from . import evidence
from .security import authorize, mask, recent, record, role_hashes
from .store import Missing, Store


class Page(BaseModel):
    limit: int = Field(default=25, ge=1, le=100)
    offset: int = Field(default=0, ge=0, le=100000)

    def result(self, rows):
        return {"items": rows[:self.limit], "limit": self.limit, "offset": self.offset,
                "has_more": len(rows) > self.limit and self.offset+self.limit <= 100000}


class Summary(BaseModel):
    business_date: date
    batch_id: str
    transactions: StrictInt
    approvals: StrictInt
    settlements: StrictInt
    transaction_paise: StrictInt
    approved_paise: StrictInt
    posted_paise: StrictInt
    net_paise: StrictInt


class Problem(BaseModel):
    status: int
    message: str
    request_id: str


viewer = Depends(authorize())
analyst = Depends(authorize("analyst"))
admin = Depends(authorize("administrator"))
EXCEPTIONS = Literal["MISSING_SETTLEMENT", "DUPLICATE_POSTING", "AMOUNT_MISMATCH",
                     "ORPHAN_SETTLEMENT", "UNEXPECTED_SETTLEMENT"]


def create_app(store=None, keys=None):
    service = FastAPI(title="FinSight Operations", version="7.0", description=(
        "Synthetic portfolio data. Supply a local Bearer token. Monetary fields ending in "
        "_paise are integers. Collections support limit and offset."),
        responses={n: {"model": Problem} for n in [401, 403, 404, 422, 503]})
    service.state.roles = role_hashes(keys)
    store = store or Store()
    log = store.root / "api-audit.jsonl"

    def error(req, code, msg):
        return JSONResponse(Problem(status=code, message=msg, request_id=req.state.rid).model_dump(),
                            status_code=code, headers={"WWW-Authenticate": "Bearer"} if code == 401 else {})

    @service.middleware("http")
    async def audit(req: Request, call_next):
        req.state.rid = uuid4().hex
        try:
            response = await call_next(req)
        except Exception:
            response = error(req, 503, "Data service unavailable. Check the configured source.")
        try:
            record(log, req, response.status_code)
        except Exception:
            response = error(req, 503, "Audit storage unavailable")
        response.headers.update({"X-Request-ID": req.state.rid, "Cache-Control": "no-store",
                                 "X-Content-Type-Options": "nosniff"})
        return response

    @service.exception_handler(Missing)
    async def absent(req, exc):
        return error(req, 404, "No matching verified data. Choose another business date.")

    @service.exception_handler(RequestValidationError)
    async def invalid(req, exc):
        return error(req, 422, "Invalid date, filter or pagination parameters")

    @service.exception_handler(HTTPException)
    async def http_error(req, exc):
        return error(req, exc.status_code, {401: "Invalid or missing session token",
                     403: "Insufficient permissions", 404: "Route not found",
                     405: "Read-only service"}.get(exc.status_code, "Request rejected"))

    @service.get("/health")
    def health():
        return {"status": "ok"}

    @service.get("/me")
    def me(role: str = viewer):
        return {"role": role, "source": store.backend}

    @service.get("/dates")
    def dates(role: str = viewer):
        return {"dates": store.dates()}

    @service.get("/summary", response_model=Summary)
    def summary(day: date, role: str = viewer):
        return store.summary(day)

    @service.get("/trend", response_model=list[Summary])
    def trend(day: date, role: str = viewer):
        return [store.summary(d) for d in sorted(map(date.fromisoformat, store.dates()))
                if 0 <= (day-d).days <= 6]

    @service.get("/transactions")
    def transactions(day: date, q: str = Query("", pattern="^[a-zA-Z0-9-]{0,64}$"),
                     status: Literal["APPROVED", "DECLINED"] | None = None,
                     merchant: str = Query("", pattern="^[A-Za-z0-9_-]{0,64}$"),
                     min_paise: int = Query(0, ge=0, le=10**18), page: Page = Depends(), role: str = analyst):
        rows = store.transactions(day, page.limit, page.offset, q, status, merchant, min_paise)
        for row in rows:
            row["account_id"] = mask(row["account_id"])
        return page.result(rows)

    @service.get("/merchants")
    def merchants(day: date, page: Page = Depends(), role: str = viewer):
        return page.result(store.merchants(day, page.limit, page.offset))

    @service.get("/accounts/rolling")
    def accounts(day: date, page: Page = Depends(), role: str = analyst):
        if day < date(2000,1,1):
            raise HTTPException(422)
        rows = store.rolling(day, page.limit, page.offset)
        for row in rows:
            row["account_id"] = mask(row["account_id"])
        return page.result(rows)

    @service.get("/reconciliation")
    def reconciliation(day: date, role: str = viewer):
        return store.reconciliation(day, aggregate=True)

    @service.get("/exceptions")
    def exceptions(day: date, outcome: EXCEPTIONS | None = None, page: Page = Depends(), role: str = analyst):
        return page.result(store.reconciliation(day, page.limit, page.offset, outcome))

    @service.get("/quality")
    def quality(day: date, role: str = viewer):
        return store.quality(day)

    @service.get("/anomalies")
    def anomalies(day: date, method: Literal["rules", "isolation_forest"] = "rules", flagged: bool = True,
                  page: Page = Depends(), role: str = analyst):
        return page.result(evidence.scores(store, day, page.limit, page.offset, method, flagged))

    @service.get("/reports")
    def report(day: date, role: str = analyst):
        return evidence.packet(store, day)[0]

    @service.get("/reports/download")
    def download(day: date, format: Literal["csv", "json"], role: str = analyst):
        import json
        packet, csv_text = evidence.packet(store, day)
        body = csv_text if format == "csv" else json.dumps(packet, indent=2)
        return Response(body, media_type="text/csv" if format == "csv" else "application/json",
                        headers={"Content-Disposition": f'attachment; filename="finsight-{day}.{format}"'})

    @service.get("/batches")
    def history(page: Page = Depends(), role: str = viewer):
        return page.result(store.history(page.limit, page.offset))

    @service.get("/audit")
    def events(page: Page = Depends(), role: str = admin):
        return page.result(recent(log)[page.offset:page.offset+page.limit+1])

    @service.get("/benchmarks/{name}")
    def benchmarks(name: Literal["models", "spark", "postgres", "airflow", "sandbox"], role: str = viewer):
        return evidence.benchmark(name)

    return service


app = create_app()
