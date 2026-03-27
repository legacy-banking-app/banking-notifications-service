import structlog

log = structlog.get_logger()


def send_sms_notification(
    account_number: str, message: str
) -> None:
    """Send an SMS notification.

    This is a stub implementation that logs the notification
    rather than sending a real SMS.
    """
    log.info(
        "sms_notification_sent",
        account_number=account_number[-4:],
        message_preview=message[:50],
        channel="sms",
    )
