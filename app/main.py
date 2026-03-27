import threading
import structlog

from app.config import settings
from app.consumers.account_consumer import AccountConsumer
from app.consumers.loan_consumer import LoanConsumer

log = structlog.get_logger()


def main() -> None:
    """Entry point — start Kafka consumers in separate threads."""
    log.info(
        "starting_notification_service",
        kafka=settings.kafka_bootstrap_servers,
    )

    account_consumer = AccountConsumer(settings.kafka_bootstrap_servers)
    loan_consumer = LoanConsumer(settings.kafka_bootstrap_servers)

    shutdown_event = threading.Event()

    account_thread = threading.Thread(
        target=account_consumer.start, name="account-consumer", daemon=True
    )
    loan_thread = threading.Thread(
        target=loan_consumer.start, name="loan-consumer", daemon=True
    )

    account_thread.start()
    loan_thread.start()

    try:
        shutdown_event.wait()
    except KeyboardInterrupt:
        log.info("shutdown_requested")
        account_consumer.stop()
        loan_consumer.stop()
        account_thread.join(timeout=5)
        loan_thread.join(timeout=5)
        log.info("notification_service_stopped")


if __name__ == "__main__":
    main()
