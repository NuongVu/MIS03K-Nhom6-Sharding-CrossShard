#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Dịch vụ HTTP FastAPI bọc quanh tầng định tuyến ShardRouter (POST /api/v1/transfers)
kèm endpoint kích hoạt tiến trình phục hồi giao dịch treo (POST /api/v1/recover).
"""

from __future__ import annotations

import threading
from decimal import Decimal

from fastapi import FastAPI
from pydantic import BaseModel, Field

from router.router import ShardRouter

app = FastAPI(
    title="MIS03K Nhóm 6 – Cross-Shard Transfer Router & Coordinator",
    version="1.0.0",
)

_tls = threading.local()


def get_thread_router() -> ShardRouter:
    router = getattr(_tls, "router", None)
    if router is None:
        router = ShardRouter(lock_timeout_ms=2000, saga_max_retries=3, saga_base_backoff_s=0.1, saga_jitter=True)
        _tls.router = router
    return router


class TransferRequest(BaseModel):
    from_account_id: int
    to_account_id: int
    amount: Decimal = Field(..., gt=0)
    idempotency_key: str = Field(..., min_length=1, max_length=128)
    strategy: str = Field(default="SAGA", pattern="^(2PC|SAGA|LOCAL)$")


@app.post("/api/v1/transfers")
def create_transfer(req: TransferRequest):
    router = get_thread_router()
    res = router.transfer(
        from_account_id=req.from_account_id,
        to_account_id=req.to_account_id,
        amount=req.amount,
        idempotency_key=req.idempotency_key,
        strategy=req.strategy,
    )
    return {
        "status": res.status,
        "transfer_id": res.transfer_id,
        "tx_strategy": res.tx_strategy,
        "is_cross_shard": res.is_cross_shard,
        "retries": res.retries,
        "reason": res.reason,
    }


@app.post("/api/v1/recover")
def trigger_recovery():
    router = get_thread_router()
    two_pc_actions = router.recover_in_doubt_2pc()
    saga_actions = router.recover_stuck_sagas(older_than_seconds=5)
    return {"2pc_recovered": two_pc_actions, "saga_recovered": saga_actions}
