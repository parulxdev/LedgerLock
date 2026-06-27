from pydantic import BaseModel, Field, field_validator
from datetime import datetime

class TransactionRequest(BaseModel):
    """
    Strict data contract for incoming transaction requests.
    Any payload that does not match this structure will be rejected instantly.
    """
    transaction_id: str = Field(..., description="Unique identifier for the transaction request")
    account_id: str = Field(..., description="The ID of the user's account")
    amount: float = Field(..., description="The transaction amount")
    timestamp: datetime = Field(default_factory=datetime.utcnow, description="Time of the request")

    # Defensive Programming: Add custom validation logic
    @field_validator('amount')
    def check_amount_is_positive(cls, value):
        """Ensures that the requested transaction amount is strictly positive."""
        if value <= 0:
            raise ValueError("Fraud Alert: Transaction amount must be greater than zero.")
        return value

class GuardrailState(BaseModel):
    """
    This defines the 'State' that LangGraph will pass between nodes.
    It tracks the transaction and the routing decisions.
    """
    transaction: TransactionRequest
    risk_score: int = 0
    routing_decision: str = "pending" # Can be 'approve', 'mfa_required', or 'lockdown'