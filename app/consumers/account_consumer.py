import json
import structlog
from confluent_kafka import Consumer, KafkaError
from app.models.account import AccountTransaction
from app.notifications.email_sender import send_transaction_notification
from app.utils.account_utils import mask_account_number

log = structlog.get_logger()


class AccountConsumer:
    """Consumes account transaction events from Kafka."""

    def __init__(self, bootstrap_servers: str, group_id: str = "notifications-accounts"):
        self.consumer = Consumer({
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
        })
        self.consumer.subscribe(["account.transactions"])
        self.running = False

    def start(self) -> None:
        """Start consuming messages."""
        self.running = True
        log.info("account_consumer_started", topic="account.transactions")

        while self.running:
            msg = self.consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                log.error("consumer_error", error=str(msg.error()))
                continue

            try:
                payload = json.loads(msg.value().decode("utf-8"))
                transaction = AccountTransaction(**payload)

                send_transaction_notification(
                    account_number=transaction.account_number,
                    amount=transaction.amount,
                    status=transaction.status,
                )

                log.info(
                    "transaction_processed",
                    transaction_id=transaction.transaction_id,
                    account_number=mask_account_number(transaction.account_number),
                )
            except Exception as exc:
                log.error("processing_error", error=str(exc))

    def stop(self) -> None:
        """Stop consuming messages."""
        self.running = False
        self.consumer.close()
        log.info("account_consumer_stopped")
