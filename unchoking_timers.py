import random
import socket
import threading
import time
from choking import chocke_changes, select_preferred
from event_logger import EventLogger
from peer_state import count_pieces
from protocol_codec import encode_message


def update_preferred(state: dict, send_locks: dict, connected: dict,
                               logger: EventLogger, msg_types: dict) -> None:
    # Sends choke/unchoke updates to preferred neighbors
    with state["lock"]:
        ids = list(connected.keys())
        interested_ids = [peer_id for peer_id in ids if peer_id in state["interested_in_us"]]
        rates = dict(state["interval_bytes"])
        state["interval_bytes"] = {peer_id: 0 for peer_id in ids}
        has_full_file = (count_pieces(state["local_bitfield"], state["num_pieces"]) == state["num_pieces"])
        preferred = select_preferred(interested_ids, rates, state["num_preferred"], has_full_file)
        changed = set(preferred) != set(state["preferred_neighbors"])
        state["preferred_neighbors"] = list(preferred)
        to_unchocke, to_chocke, unchoked = chocke_changes(ids, state["unchoked_by_us"], preferred, state["optimistic_neighbor"])
        state["unchoked_by_us"] = unchoked

    if changed:
        logger.log_preferred_neighbors(preferred)

    unchoke_message = encode_message(msg_types["unchoke"])
    for peer_id in to_unchocke:
        with send_locks[peer_id]:
            connected[peer_id].sendall(unchoke_message)

    choke_message = encode_message(msg_types["choke"])
    for peer_id in to_chocke:
        with send_locks[peer_id]:
            connected[peer_id].sendall(choke_message)


def preferred_unchoke(interval_sec: float, state: dict, send_locks: dict,
                      connected: dict, logger: EventLogger, msg_types: dict) -> None:
    # Runs a preferred_unchoke_iteration every interval_sec until stopped
    while True:
        time.sleep(interval_sec)
        with state["lock"]:
            if state["stop"]:
                break
        update_preferred(state, send_locks, connected, logger, msg_types)


def update_optimistic(state: dict, send_locks: dict, connected: dict,
                                 logger: EventLogger, msg_types: dict) -> None:
    # Selects 1 neighbor that is both choked and interested, and optimistically unchokes it
    with state["lock"]:
        if state["stop"]:
            return

        choked_interested = [peer_id for peer_id in connected.keys()
                             if peer_id in state["interested_in_us"] and peer_id not in state["unchoked_by_us"]]
        chosen = random.choice(choked_interested) if choked_interested else None
        state["optimistic_neighbor"] = chosen

        if chosen is not None:
            state["unchoked_by_us"].add(chosen)

    if chosen is not None:
        logger.log_optimistic_unchoke(chosen)
        message = encode_message(msg_types["unchoke"])
        with send_locks[chosen]:
            connected[chosen].sendall(message)


def optimistic_unchoke(interval_sec: float, state: dict, send_locks: dict,
                       connected: dict, logger: EventLogger, msg_types: dict) -> None:
    # Runs a optimistic_unchoke_iteration every interval_sec until stopped
    while True:
        time.sleep(interval_sec)
        with state["lock"]:
            if state["stop"]:
                break
        update_optimistic(state, send_locks, connected, logger, msg_types)