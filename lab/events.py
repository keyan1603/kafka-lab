"""The events the shop produces.

Every event carries:
  event_id  a stable identity (order id + event type), so a consumer can recognise a repeat
  seq       where the event sits in its customer's story (1 order, 2 payment, 3 refund request)
            so we can detect, from the outside, that something was read out of order
"""
import json

ORDER_PLACED = "order_placed"
PAYMENT_RECEIVED = "payment_received"
REFUND_REQUESTED = "refund_requested"

SEQ = {ORDER_PLACED: 1, PAYMENT_RECEIVED: 2, REFUND_REQUESTED: 3}


def customer_id(i: int) -> str:
    return f"cust-{i:03d}"


def order_id(i: int) -> str:
    return f"ord-{i:03d}"


def make_event(event_type: str, customer: str, order: str, amount: int) -> dict:
    return {
        "event_id": f"{order}:{event_type}",
        "type": event_type,
        "customer": customer,
        "order_id": order,
        "amount": amount,
        "seq": SEQ[event_type],
    }


def encode(event: dict) -> bytes:
    return json.dumps(event, sort_keys=True).encode()


def decode(raw: bytes) -> dict:
    return json.loads(raw)
