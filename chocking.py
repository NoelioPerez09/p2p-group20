import random
import socket
import threading
from event_logger import EventLogger
from peer_state import count_pieces
from protocol_codec import encode_message
from peer_connection import send_message


def select_preferred(interested: list, rates: dict[int, float],
    k: int, full: bool) -> list:
    # Selects up to k peers (all of which have to be interested)
    candidates = list(interested)

    random.shuffle(candidates)
    if not full:
        candidates.sort(key=lambda peer_id: rates[peer_id], reverse=True)
    return candidates[:k]

def chocke_changes(ids: list, old: set, preferred: list,
                          optimistic: int | None) -> tuple:
    # Computes which neighbors should be chocked and which ones should remain unchocked
    unchocked = set(preferred)
    if optimistic is not None:
        unchocked.add(optimistic)

    to_unchocke = []
    for peer_id in ids:
        if peer_id in unchocked and peer_id not in old:
            to_unchocke.append(peer_id)

    to_chocke = []
    for peer_id in ids:
        if peer_id not in unchocked and peer_id in old:
            to_chocke.append(peer_id)
    return to_unchocke, to_chocke, unchocked


def update_preferred(state: dict, send_locks: dict, connected: dict,
                               logger: EventLogger, types: dict) -> None:
    # Sends choke/unchoke updates to preferred neighbors
    with state["choke_lock"]:
        with state["lock"]:
            if state["stop"]:
                return
            ids = list(connected.keys())
            interested = [peer_id for peer_id in ids if peer_id in state["interested"]]
            rates = dict(state["rates"])
            state["rates"] = {peer_id: 0 for peer_id in ids}
            full = (count_pieces(state["local"], state["num_pieces"]) == state["num_pieces"])
            preferred = select_preferred(interested, rates, state["k"], full)
            changed = set(preferred) != set(state["preferred"])
            state["preferred"] = list(preferred)
            to_unchocke, to_chocke, unchoked = chocke_changes(ids, state["allowed_upload"],
                                                              preferred, state["optimistic"])
            state["allowed_upload"] = unchoked

        if changed:
            logger.log_preferred(preferred)

        choke_message = encode_message(types["choke"])
        for peer_id in to_chocke:
            send_message(state, send_locks, connected, peer_id, choke_message)

        unchoke_message = encode_message(types["unchoke"])
        for peer_id in to_unchocke:
            send_message(state, send_locks, connected, peer_id, unchoke_message)


def preferred_unchoke(interval: float, state: dict, send_locks: dict,
                      connected: dict, logger: EventLogger, types: dict) -> None:
    # Runs a preferred_unchoke_iteration every interval_sec until stopped
    while not state["stop_event"].wait(interval):
        update_preferred(state, send_locks, connected, logger, types)


def update_optimistic(state: dict, send_locks: dict, connected: dict,
                                 logger: EventLogger, types: dict) -> None:
    # Selects 1 neighbor that is both choked and interested, and optimistically unchokes it
    with state["choke_lock"]:
        with state["lock"]:
            if state["stop"]:
                return

            candidates = [peer_id for peer_id in connected.keys()
                                 if peer_id in state["interested"] and peer_id not in state["allowed_upload"]]
            chosen = random.choice(candidates) if candidates else None
            state["optimistic"] = chosen
            to_unchocke, to_chocke, unchoked = chocke_changes(list(connected.keys()), state["allowed_upload"],
                                                              state["preferred"], chosen)
            state["allowed_upload"] = unchoked

        message = encode_message(types["choke"])
        for peer_id in to_chocke:
            send_message(state, send_locks, connected, peer_id, message)

        if chosen is not None:
            logger.log_optimistic(chosen)
            message = encode_message(types["unchoke"])
            for peer_id in to_unchocke:
                send_message(state, send_locks, connected, peer_id, message)


def optimistic_unchoke(interval: float, state: dict, send_locks: dict,
                       connected: dict, logger: EventLogger, types: dict) -> None:
    # Runs a optimistic_unchoke_iteration every interval_sec until stopped
    while not state["stop_event"].wait(interval):
        update_optimistic(state, send_locks, connected, logger, types)
