import socket
from event_logger import EventLogger
from peer_state import count_pieces

def local_completion(state: dict, logger: EventLogger) -> None:
    # Determines if the peer should log_download_complete or not and if it should it logs it
    should_log = False
    with state["lock"]:
        if (not state["logged_complete"]
            and count_pieces(state["local_bitfield"], state["num_pieces"]) == state["num_pieces"]):
            state["logged_complete"] = True
            should_log = True

    if should_log:
        logger.log_download_complete()


def complete_file(state: dict, all_peer_ids: list) -> bool:
    # Returns True when all configured peers have the full file and false if the contrary is the case
    with state["lock"]:
        if count_pieces(state["local_bitfield"], state["num_pieces"]) != state["num_pieces"]:
            return False

        for peer_id in all_peer_ids:
            if peer_id == state["peer_id"]:
                continue
            if count_pieces(state["neigh_bitfields"][peer_id], state["num_pieces"]) != state["num_pieces"]:
                return False

    return True


def shutdown(state: dict, connected: dict,
                  threads: list) -> None:
    # Performs a proper socket shutdown for all of the connected peers
    with state["lock"]:
        state["stop"] = True

    for sock in list(connected.values()):
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass

    for thread in threads:
        thread.join(timeout=2)