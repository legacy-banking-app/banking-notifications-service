import json
import structlog
from confluent_kafka import Consumer, KafkaError
from app.notifications.email_sender import send_transaction_notification
from app.utils.account_utils import mask_account_number

log = structlog.get_logger()


class LoanConsumer:
    """Consumes loan application events from Kafka."""

    def __init__(self, bootstrap_servers: str, group_id: str = "notifications-loans"):
        self.consumer = Consumer({
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
        })
        self.consumer.subscribe(["loan.applications"])
        self.running = False
        self.log = log

    def _validate_loan_event(self, event: dict) -> bool:
        account_number = event.get('accountNumber', '')
        if len(account_number) != 10:
            self.log.warning(
                'invalid_account_number_length',
                account_number=account_number,
                expected=10,
                actual=len(account_number)
            )
            return False
        return True

    def start(self) -> None:
        """Start consuming messages."""
        self.running = True
        log.info("loan_consumer_started", topic="loan.applications")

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

                if not self._validate_loan_event(payload):
                    continue

                account_number = payload.get("accountNumber", "")
                principal = payload.get("principalAmount", 0.0)

                send_transaction_notification(
                    account_number=account_number,
                    amount=principal,
                    status="LOAN_APPLICATION",
                )

                log.info(
                    "loan_event_processed",
                    loan_id=payload.get("loanId"),
                    account_number=mask_account_number(account_number),
                )
            except Exception as exc:
                log.error("loan_processing_error", error=str(exc))

    def stop(self) -> None:
        """Stop consuming messages."""
        self.running = False
        self.consumer.close()
        log.info("loan_consumer_stopped")
