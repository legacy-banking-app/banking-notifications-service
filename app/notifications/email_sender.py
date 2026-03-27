import structlog

log = structlog.get_logger()


def send_transaction_notification(
    account_number: str, amount: float, status: str
) -> None:
    """Send an email notification for a transaction event.

    This is a stub implementation that logs the notification
    rather than sending a real email.
    """
    log.info(
        "email_notification_sent",
        account_number=account_number[-4:],
        amount=amount,
        status=status,
        channel="email",
    )
