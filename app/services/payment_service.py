from uuid import UUID

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.constants import OutboxStatus, PaymentStatus
from app.models.outbox import OutboxEvent
from app.models.payment import Payment
from app.schemas.payment import PaymentCreateRequest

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
        """Создать платёж и событие в outbox одной транзакцией.

        Возвращает (payment, created); created=False, если платёж с таким
        idempotency-ключом уже был — тогда отдаём существующий.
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
        await self._session.flush()  # нужен payment.id для события

        self._session.add(
            OutboxEvent(
                aggregate_type="payment",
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
        )

        try:
            await self._session.commit()
        except IntegrityError:
            # Гонка: параллельный запрос с тем же ключом успел закоммититься первым.
            await self._session.rollback()
            existing = await self.get_by_idempotency_key(idempotency_key)
            if existing is not None:
                return existing, False
            raise

        return payment, True
