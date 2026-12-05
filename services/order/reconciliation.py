"""Cross-service Saga reconciliation, dangling-reservation audit & pending-settlement redrive.

Strictly obeys database isolation: reads ONLY order_db locally and queries inventory-api
via signed internal HTTPX RPCs (zero cross-DB SQL). NEVER silently deletes or alters stock;
sagas exceeding the recovery budget are escalated to BLOCKED with alerting metrics.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any
from uuid import UUID

from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from bt_common.http_client import InternalClientError, InternalHTTPClient, TimeoutProfile
from bt_common.telemetry import emit

from .config import get_settings
from .models import (
    Order,
    OrderItem,
    OrderOutboxEvent,
    OrderPayment,
    OrderStatus,
    SagaOperation,
    SagaStatus,
    SagaStep,
    SettlementState,
)
from .service import _enqueue_commit_command, _enqueue_release_command, reservation_id_for_order


async def redrive_stuck_settlements(
    sessions: async_sessionmaker[AsyncSession],
    inventory_client: InternalHTTPClient,
    *,
    min_age_seconds: int = 15,
    max_batch: int = 20,
) -> dict[str, int]:
    """Heal sagas stuck in PENDING_COMMIT / PENDING_RELEASE when Outbox failed or reply was lost."""
    s = get_settings()
    cutoff = func.clock_timestamp() - timedelta(seconds=min_age_seconds)
    healed = 0
    redriven = 0
    blocked = 0

    async with sessions() as session:
        candidates = (
            await session.execute(
                select(SagaOperation.saga_id)
                .where(
                    SagaOperation.settlement_state.in_(
                        [SettlementState.PENDING_COMMIT, SettlementState.PENDING_RELEASE]
                    ),
                    SagaOperation.updated_at <= cutoff,
                )
                .order_by(SagaOperation.updated_at.asc(), SagaOperation.saga_id.asc())
                .limit(max_batch)
            )
        ).scalars().all()

    for saga_id in candidates:
        async with sessions() as session:
            saga = await session.get(SagaOperation, saga_id)
            if saga is None or saga.settlement_state not in (
                SettlementState.PENDING_COMMIT,
                SettlementState.PENDING_RELEASE,
            ):
                continue
            has_pending_outbox = (
                await session.execute(
                    select(OrderOutboxEvent.event_id)
                    .where(
                        OrderOutboxEvent.channel == "RABBITMQ",
                        OrderOutboxEvent.status == "PENDING",
                        OrderOutboxEvent.payload["aggregate_id"].astext == str(saga.order_uid),
                    )
                    .limit(1)
                )
            ).scalar_one_or_none()
            if has_pending_outbox is not None:
                continue
            res_id = saga.reservation_id
            order_uid = saga.order_uid
            target_settlement = saga.settlement_state

        try:
            probe = await inventory_client.get(
                f"/internal/v1/reservations/{res_id}",
                timeout=TimeoutProfile(connect=0.3, read=1.0, write=0.5, pool=0.5),
                retries=1,
            )
        except InternalClientError:
            continue

        async with sessions.begin() as session:
            saga = (
                await session.execute(select(SagaOperation).where(SagaOperation.saga_id == saga_id).with_for_update())
            ).scalar_one_or_none()
            if saga is None or saga.settlement_state != target_settlement:
                continue
            now = (await session.execute(select(func.clock_timestamp()))).scalar_one()

            if probe.status_code == 200:
                r_status = probe.json().get("status")
                if target_settlement == SettlementState.PENDING_COMMIT and r_status == "COMMITTED":
                    saga.status = SagaStatus.COMPLETED
                    saga.step = SagaStep.COMMITTED
                    saga.settlement_state = SettlementState.COMMITTED
                    saga.last_error = None
                    saga.updated_at = now
                    healed += 1
                    continue
                if target_settlement == SettlementState.PENDING_RELEASE and r_status == "RELEASED":
                    ord_exists = await session.get(Order, order_uid)
                    saga.status = SagaStatus.COMPLETED if ord_exists is not None else SagaStatus.CANCELLED
                    saga.step = SagaStep.RELEASED
                    saga.settlement_state = SettlementState.RELEASED
                    saga.last_error = None
                    saga.updated_at = now
                    healed += 1
                    continue

            saga.attempts += 1
            saga.updated_at = now
            if saga.attempts > s.SAGA_RECOVERY_MAX_ATTEMPTS:
                saga.status = SagaStatus.BLOCKED
                saga.settlement_state = SettlementState.BLOCKED
                saga.last_error = "settlement_budget_exhausted"
                blocked += 1
                emit(
                    "order.saga.settlement_blocked",
                    service="order",
                    order_id=order_uid,
                    reservation_id=res_id,
                    attempts=saga.attempts,
                )
                continue

            if target_settlement == SettlementState.PENDING_COMMIT:
                payment = (
                    await session.execute(select(OrderPayment).where(OrderPayment.order_uid == order_uid))
                ).scalar_one_or_none()
                order = await session.get(Order, order_uid)
                if payment is None or order is None:
                    saga.status = SagaStatus.BLOCKED
                    saga.settlement_state = SettlementState.BLOCKED
                    saga.last_error = "missing_payment_for_commit"
                    blocked += 1
                    continue
                _enqueue_commit_command(
                    session,
                    reservation_id=res_id,
                    order_uid=order_uid,
                    txn_id=payment.txn_id,
                    listing_uid=saga.listing_uid,
                    quantity=saga.quantity,
                    flash_activity_uid=order.flash_activity_uid,
                )
                redriven += 1
            else:
                order = await session.get(Order, order_uid)
                _enqueue_release_command(
                    session,
                    reservation_id=res_id,
                    order_uid=order_uid,
                    buyer_uid=saga.buyer_uid,
                    listing_uid=saga.listing_uid,
                    quantity=saga.quantity,
                    flash_activity_uid=order.flash_activity_uid if order is not None else None,
                    reason="settlement_redrive",
                )
                redriven += 1

    return {"healed": healed, "redriven": redriven, "blocked": blocked}


async def reconcile_sagas_and_inventory(
    sessions: async_sessionmaker[AsyncSession],
    inventory_client: InternalHTTPClient,
    *,
    stale_threshold_seconds: int = 1200,
    max_order_audit: int = 500,
) -> dict[str, Any]:
    """Cross-service read-only reconciliation between Order (order_db) and Inventory (inventory-api)."""
    inv_rec_resp = await inventory_client.get(
        "/internal/v1/reconciliation",
        params={"stale_threshold_seconds": stale_threshold_seconds},
        timeout=TimeoutProfile(connect=0.5, read=3.0, write=0.5, pool=0.5),
        retries=1,
    )
    if inv_rec_resp.status_code != 200:
        return {"ok": False, "error": f"inventory_reconciliation_http_{inv_rec_resp.status_code}"}
    inv_rec = inv_rec_resp.json()

    stale_resp = await inventory_client.get(
        "/internal/v1/reservations/stale",
        params={"older_than_seconds": stale_threshold_seconds, "limit": 200},
        timeout=TimeoutProfile(connect=0.5, read=3.0, write=0.5, pool=0.5),
        retries=1,
    )
    stale_items = stale_resp.json().get("items", []) if stale_resp.status_code == 200 else []

    discrepancies: list[str] = []
    if not inv_rec.get("ok"):
        discrepancies.append(f"inventory_conservation_failed: {inv_rec}")

    async with sessions() as session:
        missing_items = int(
            (
                await session.execute(
                    text("SELECT count(*) FROM orders o LEFT JOIN order_items i ON i.order_uid = o.uid WHERE i.order_uid IS NULL")
                )
            ).scalar_one()
        )
        paid_payment_mismatches = int(
            (
                await session.execute(
                    text(
                        "SELECT count(*) FROM orders o "
                        "JOIN order_items i ON i.order_uid = o.uid "
                        "LEFT JOIN order_payments p ON p.order_uid = o.uid "
                        "WHERE o.status = 'PAID' AND (p.order_uid IS NULL OR p.amount_cents <> i.total_cents)"
                    )
                )
            ).scalar_one()
        )
        non_paid_with_payment = int(
            (
                await session.execute(
                    text(
                        "SELECT count(*) FROM order_payments p "
                        "JOIN orders o ON o.uid = p.order_uid WHERE o.status <> 'PAID'"
                    )
                )
            ).scalar_one()
        )
        blocked_sagas = int(
            (
                await session.execute(
                    select(func.count()).select_from(SagaOperation).where(SagaOperation.status == SagaStatus.BLOCKED)
                )
            ).scalar_one()
        )
        inflight_sagas = int(
            (
                await session.execute(
                    select(func.count()).select_from(SagaOperation).where(SagaOperation.status == SagaStatus.IN_FLIGHT)
                )
            ).scalar_one()
        )
        pending_settlements = int(
            (
                await session.execute(
                    select(func.count())
                    .select_from(SagaOperation)
                    .where(
                        SagaOperation.settlement_state.in_(
                            [SettlementState.PENDING_COMMIT, SettlementState.PENDING_RELEASE]
                        )
                    )
                )
            ).scalar_one()
        )
        orders_rows = (
            await session.execute(
                select(Order.uid, Order.status, OrderItem.quantity)
                .join(OrderItem, OrderItem.order_uid == Order.uid)
                .order_by(Order.created_at.desc(), Order.uid.desc())
                .limit(max_order_audit)
            )
        ).all()
        sagas_map = {
            row.order_uid: row
            for row in (await session.execute(select(SagaOperation))).scalars().all()
        }

    if missing_items:
        discrepancies.append(f"orders_missing_items={missing_items}")
    if paid_payment_mismatches:
        discrepancies.append(f"paid_payment_mismatches={paid_payment_mismatches}")
    if non_paid_with_payment:
        discrepancies.append(f"non_paid_with_payment={non_paid_with_payment}")
    if blocked_sagas:
        discrepancies.append(f"blocked_sagas={blocked_sagas}")

    # Cross-service 1:1 parity check for official orders via signed Inventory GET /internal/v1/reservations/{rid}.
    parity_mismatches: list[str] = []
    for ouid, ostatus, oqty in orders_rows:
        saga = sagas_map.get(ouid)
        rid = saga.reservation_id if saga is not None else reservation_id_for_order(ouid)
        r = await inventory_client.get(
            f"/internal/v1/reservations/{rid}",
            timeout=TimeoutProfile(connect=0.3, read=1.0, write=0.5, pool=0.5),
            retries=1,
        )
        if r.status_code != 200:
            parity_mismatches.append(f"order {ouid} ({ostatus}) missing reservation {rid} (http {r.status_code})")
            continue
        snap = r.json()
        rstatus = snap["status"]
        if int(snap["quantity"]) != int(oqty):
            parity_mismatches.append(f"order {ouid} qty={oqty} != reservation qty={snap['quantity']}")
            continue
        if ostatus == OrderStatus.PENDING_PAYMENT and rstatus != "RESERVED":
            parity_mismatches.append(f"PENDING_PAYMENT order {ouid} has reservation status {rstatus}")
        elif ostatus == OrderStatus.PAID and saga is not None and saga.settlement_state == SettlementState.COMMITTED and rstatus != "COMMITTED":
            parity_mismatches.append(f"PAID+COMMITTED order {ouid} has reservation status {rstatus}")
        elif ostatus == OrderStatus.CANCELLED and saga is not None and saga.settlement_state == SettlementState.RELEASED and rstatus != "RELEASED":
            parity_mismatches.append(f"CANCELLED+RELEASED order {ouid} has reservation status {rstatus}")

    # Dangling / orphan stale RESERVED audit (Inventory holds RESERVED with no live order/inflight saga in Order).
    dangling_reservations: list[dict[str, Any]] = []
    async with sessions() as session:
        for item in stale_items:
            ouid = UUID(item["order_uid"])
            ord_row = await session.get(Order, ouid)
            saga_row = (
                await session.execute(select(SagaOperation).where(SagaOperation.order_uid == ouid))
            ).scalar_one_or_none()
            if ord_row is not None and ord_row.status == OrderStatus.PENDING_PAYMENT:
                continue
            if saga_row is not None and saga_row.status == SagaStatus.IN_FLIGHT:
                continue
            dangling_reservations.append(
                {
                    **item,
                    "order_status": ord_row.status if ord_row is not None else None,
                    "saga_status": saga_row.status if saga_row is not None else None,
                    "settlement_state": saga_row.settlement_state if saga_row is not None else None,
                }
            )

    if parity_mismatches:
        discrepancies.extend(parity_mismatches[:20])
    if dangling_reservations:
        discrepancies.append(f"dangling_stale_reservations={len(dangling_reservations)}")

    ok = len(discrepancies) == 0
    return {
        "ok": ok,
        "inventory": inv_rec,
        "order": {
            "audited_orders": len(orders_rows),
            "missing_items": missing_items,
            "paid_payment_mismatches": paid_payment_mismatches,
            "non_paid_with_payment": non_paid_with_payment,
            "inflight_sagas": inflight_sagas,
            "pending_settlements": pending_settlements,
            "blocked_sagas": blocked_sagas,
        },
        "dangling_reservations_count": len(dangling_reservations),
        "dangling_reservations_sample": dangling_reservations[:10],
        "discrepancy_count": len(discrepancies),
        "discrepancies": discrepancies[:20],
    }
