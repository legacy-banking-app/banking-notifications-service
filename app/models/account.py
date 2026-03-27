from pydantic import BaseModel, field_validator


class AccountTransaction(BaseModel):
    """
    Mirrors AccountTransactionEvent Avro schema from banking-kafka-schemas.

    account_number length constraint maps to ACCOUNT-NUMBER PIC 9(10) in:
      legacy-accounts-cobol/copybooks/ACCOUNT.CPY

    If account number length changes, also update:
      app/utils/account_utils.py  ACCOUNT_NUMBER_LENGTH
      app/consumers/loan_consumer.py  _validate_loan_event
    """
    transaction_id: str
    account_number: str
    transaction_type: str
    amount: float
    currency: str = "USD"
    timestamp_epoch_ms: int
    status: str
    source_system: str

    @field_validator('account_number')
    @classmethod
    def validate_account_number(cls, v: str) -> str:
        # Length mirrors ACCOUNT-NUMBER PIC 9(10) in ACCOUNT.CPY
        if len(v) != 10:
            raise ValueError(
                f'Account number must be exactly 10 digits, got {len(v)}'
            )
        if not v.isdigit():
            raise ValueError('Account number must contain only digits')
        return v
