import random
import socket
import threading
import time
from event_logger import EventLogger
from peer_state import count_pieces
from protocol_codec import encode_message


def select_preferred(interested_peers: list, download_rates: dict[int, float],
    k: int, has_complete_file: bool) -> list:
    # Selects up to k peers (all of which have to be interested)
    candidates = list(interested_peers)

    random.shuffle(candidates)
    if not has_complete_file:
        candidates.sort(key=lambda peer_id: download_rates[peer_id], reverse=True)
    return candidates[:k]

def chocke_changes(neighbor_ids: list, previously_unchocked: set, preferred_neigh: list,
                          optimistic_neigh: int | None) -> tuple:
    # Computes which neighbors should be chocked and which ones should remain unchocked
    unchocked = set(preferred_neigh)
    if optimistic_neigh is not None:
        unchocked.add(optimistic_neigh)

    to_unchocke = []
    for peer_id in neighbor_ids:
        if peer_id in unchocked and peer_id not in previously_unchocked:
            to_unchocke.append(peer_id)

    to_chocke = []
    for peer_id in neighbor_ids:
        if peer_id not in unchocked and peer_id in previously_unchocked:
            to_chocke.append(peer_id)
    return to_unchocke, to_chocke, unchocked


def update_preferred(state: dict, send_locks: dict, connected: dict,
                               logger: EventLogger, msg_types: dict) -> None:
    # Sends choke/unchoke updates to preferred neighbors
    with state["choke_lock"]:
        with state["lock"]:
            if state["stop"]:
                return
            ids = list(connected.keys())
            interested_ids = [peer_id for peer_id in ids if peer_id in state["interested_in_us"]]
            rates = dict(state["interval_bytes"])
            state["interval_bytes"] = {peer_id: 0 for peer_id in ids}
            has_full_file = (count_pieces(state["local_bitfield"], state["num_pieces"]) == state["num_pieces"])
            preferred = select_preferred(interested_ids, rates, state["num_preferred"], has_full_file)
            changed = set(preferred) != set(state["preferred_neighbors"])
            state["preferred_neighbors"] = list(preferred)
            to_unchocke, to_chocke, unchoked = chocke_changes(ids, state["unchoked_by_us"], 
                                                              preferred, state["optimistic_neighbor"])
            state["unchoked_by_us"] = unchoked

        if changed:
            logger.log_preferred_neighbors(preferred)

        choke_message = encode_message(msg_types["choke"])
        for peer_id in to_chocke:
            with send_locks[peer_id]:
                connected[peer_id].sendall(choke_message)

        unchoke_message = encode_message(msg_types["unchoke"])
        for peer_id in to_unchocke:
            with send_locks[peer_id]:
                connected[peer_id].sendall(unchoke_message)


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
    with state["choke_lock"]:
        with state["lock"]:
            if state["stop"]:
                return

            choked_interested = [peer_id for peer_id in connected.keys()
                                 if peer_id in state["interested_in_us"] and peer_id not in state["unchoked_by_us"]]
            chosen = random.choice(choked_interested) if choked_interested else None
            state["optimistic_neighbor"] = chosen
            to_unchocke, to_chocke, unchoked = chocke_changes(list(connected.keys()), state["unchoked_by_us"], 
                                                              state["preferred_neighbors"], chosen)
            state["unchoked_by_us"] = unchoked

        message = encode_message(msg_types["choke"])
        for peer_id in to_chocke:
            with send_locks[peer_id]:
                connected[peer_id].sendall(message)

        if chosen is not None:
            logger.log_optimistic_unchoke(chosen)
            message = encode_message(msg_types["unchoke"])
            for peer_id in to_unchocke:
                with send_locks[peer_id]:
                    connected[peer_id].sendall(message)


def optimistic_unchoke(interval_sec: float, state: dict, send_locks: dict,
                       connected: dict, logger: EventLogger, msg_types: dict) -> None:
    # Runs a optimistic_unchoke_iteration every interval_sec until stopped
    while True:
        time.sleep(interval_sec)
        with state["lock"]:
            if state["stop"]:
                break
        update_optimistic(state, send_locks, connected, logger, msg_types)