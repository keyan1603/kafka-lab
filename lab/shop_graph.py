"""The shop as a LangGraph workflow. Its only job is to produce events.

Each customer's story is a small graph:

    place_order -> take_payment -> (refund wanted?) -> request_refund -> END
                                         \\-> END

There is no model in it. The graph is just a convenient way to run many independent customer
workflows concurrently, each one emitting events step by step, the way an agent-driven shop would.
The graph never talks to Kafka. It calls a `sink` function handed in through the run config, and
the scenarios decide what the sink does (produce with a key, produce without one, and so on).
"""
import threading
from typing import Callable, TypedDict

from langgraph.graph import END, START, StateGraph

from lab.events import (ORDER_PLACED, PAYMENT_RECEIVED, REFUND_REQUESTED,
                        customer_id, make_event, order_id)

Sink = Callable[[dict], None]


class ShopState(TypedDict):
    customer: str
    order: str
    amount: int
    wants_refund: bool


def _emit(config, event_type: str, state: ShopState) -> None:
    sink: Sink = config["configurable"]["sink"]
    sink(make_event(event_type, state["customer"], state["order"], state["amount"]))


def place_order(state: ShopState, config) -> dict:
    _emit(config, ORDER_PLACED, state)
    return {}


def take_payment(state: ShopState, config) -> dict:
    _emit(config, PAYMENT_RECEIVED, state)
    return {}


def request_refund(state: ShopState, config) -> dict:
    _emit(config, REFUND_REQUESTED, state)
    return {}


def route_after_payment(state: ShopState) -> str:
    return "request_refund" if state["wants_refund"] else END


def build_graph():
    g = StateGraph(ShopState)
    g.add_node("place_order", place_order)
    g.add_node("take_payment", take_payment)
    g.add_node("request_refund", request_refund)
    g.add_edge(START, "place_order")
    g.add_edge("place_order", "take_payment")
    g.add_conditional_edges("take_payment", route_after_payment)
    g.add_edge("request_refund", END)
    return g.compile()


def run_shop(sink: Sink, customers: int, refund_every: int = 1) -> int:
    """Run `customers` independent workflows, each emitting its events through `sink`.

    Every `refund_every`-th customer asks for a refund (1 means everyone does).
    Returns how many events were emitted. Customers run concurrently; the steps of one
    customer always run in order, which is what the ordering scenario depends on.
    """
    graph = build_graph()
    inputs = [
        {"customer": customer_id(i), "order": order_id(i),
         "amount": 20 + (i * 7) % 80, "wants_refund": i % refund_every == 0}
        for i in range(customers)
    ]
    count = 0
    lock = threading.Lock()  # graph.batch runs customers on several threads

    def counting_sink(event: dict) -> None:
        nonlocal count
        with lock:
            count += 1
        sink(event)

    graph.batch(inputs, config={"configurable": {"sink": counting_sink}})
    return count
