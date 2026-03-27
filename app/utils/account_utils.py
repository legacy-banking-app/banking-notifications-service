# Account number length mirrors ACCOUNT-NUMBER PIC 9(10) in:
#   legacy-accounts-cobol/copybooks/ACCOUNT.CPY
# If this changes, also update:
#   app/models/account.py  validate_account_number
#   app/consumers/loan_consumer.py  _validate_loan_event
ACCOUNT_NUMBER_LENGTH = 10


def pad_account_number(account_number: str) -> str:
    """Zero-pad an account number to the standard length."""
    return account_number.zfill(ACCOUNT_NUMBER_LENGTH)


def mask_account_number(account_number: str) -> str:
    """Return masked account number for safe display, e.g. ******7890."""
    padded = pad_account_number(account_number)
    return '*' * (ACCOUNT_NUMBER_LENGTH - 4) + padded[-4:]


def is_valid_account_number(account_number: str) -> bool:
    """Validate account number format."""
    return len(account_number) == ACCOUNT_NUMBER_LENGTH and account_number.isdigit()
