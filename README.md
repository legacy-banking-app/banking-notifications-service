# banking-notifications-service

Python microservice that consumes Kafka events from the banking platform and sends email/SMS notifications.

## Overview

This service subscribes to `account.transactions` and `loan.applications` Kafka topics, validates incoming events, and dispatches notifications via email and SMS.

## Running locally

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python -m app.main
```

## Field width references

The account number field is validated as exactly 10 digits, mirroring `ACCOUNT-NUMBER PIC 9(10)` in `legacy-accounts-cobol/copybooks/ACCOUNT.CPY`.

| File | Constraint | Value |
|---|---|---|
| `app/utils/account_utils.py` | `ACCOUNT_NUMBER_LENGTH = 10` | Utility constant |
| `app/models/account.py` | `len(v) != 10` | Pydantic field validator |
| `app/consumers/loan_consumer.py` | `len(account_number) != 10` | Direct validation in `_validate_loan_event` |

If the account number length changes in `ACCOUNT.CPY`, all three locations above must be updated.
