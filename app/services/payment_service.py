from uuid import UUID

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.constants import OutboxStatus, PaymentStatus
from app.models.outbox import OutboxEvent
from app.models.payment import Payment
from app.schemas.payment import PaymentCreateRequest

AGGREGATE_TYPE = "payment"
EVENT_TYPE = "payment.created"


class PaymentService:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_idempotency_key(self, key: str) -> Payment | None:
        result = await self._session.execute(
            select(Payment).where(Payment.idempotency_key == key)
        )
        return result.scalar_one_or_none()

    async def get_by_id(self, payment_id: UUID) -> Payment | None:
        return await self._session.get(Payment, payment_id)

    async def create(
        self, data: PaymentCreateRequest, idempotency_key: str
    ) -> tuple[Payment, bool]:
        """Create a payment and its outbox event atomically.

        Returns (payment, created). ``created`` is False when an existing
        payment for the same idempotency key is returned instead.
        """
        existing = await self.get_by_idempotency_key(idempotency_key)
        if existing is not None:
            return existing, False

        payment = Payment(
            amount=data.amount,
            currency=data.currency.value,
            description=data.description,
            payment_metadata=data.metadata,
            status=PaymentStatus.PENDING,
            idempotency_key=idempotency_key,
            webhook_url=str(data.webhook_url) if data.webhook_url else None,
        )
        self._session.add(payment)
        # Flush to populate payment.id/created_at before building the event.
        await self._session.flush()

        event = OutboxEvent(
            aggregate_type=AGGREGATE_TYPE,
            aggregate_id=str(payment.id),
            event_type=EVENT_TYPE,
            payload={
                "payment_id": str(payment.id),
                "amount": str(payment.amount),
                "currency": payment.currency,
                "webhook_url": payment.webhook_url,
                "metadata": payment.payment_metadata,
            },
            status=OutboxStatus.PENDING,
        )
        self._session.add(event)

        try:
            # Single transaction: payment + outbox event committed together.
            await self._session.commit()
        except IntegrityError:
            # A concurrent request with the same idempotency key won the race.
            await self._session.rollback()
            existing = await self.get_by_idempotency_key(idempotency_key)
            if existing is not None:
                return existing, False
            raise

        await self._session.refresh(payment)
        return payment, True
