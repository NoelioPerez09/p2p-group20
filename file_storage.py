import os
import socket
from event_logger import EventLogger
from peer_state import count_pieces

def piece_length(index: int, file_size: int,
                   piece_size: int) -> int:
    '''Returns how many bytes piece_index should
      have (since the last piece can be shorter)'''
    remaining = file_size - index * piece_size
    if remaining <= 0:
        return 0
    if remaining < piece_size:
        return remaining
    return piece_size

def read_piece(peer_id: int, file_name: str, index: int,
               file_size: int, piece_size: int) -> bytes:
    # Reads piece's byte from this peer's file
    expected_len = piece_length(index, file_size, piece_size)
    filepath = os.path.join(f"peer_{peer_id}", file_name)
    with open(filepath, "rb") as file:
        file.seek(index * piece_size)
        data = file.read(expected_len)

    if len(data) != expected_len:
        raise IOError("Could not read the full piece from the file")

    return data

def write_piece(peer_id: int, file_name: str, index: int,
    data: bytes, file_size: int, piece_size: int) -> None:
   # Writes the downloaded piece to the peer_[peerID]/file_name folder
    if len(data) != piece_length(index, file_size, piece_size):
        raise ValueError("Piece's size is not the expected piece size")

    filepath = os.path.join(f"peer_{peer_id}", file_name)
    with open(filepath, "r+b" if os.path.exists(filepath) else "wb") as file:
        file.seek(index * piece_size)
        file.write(data)


def check_local(state: dict, logger: EventLogger) -> None:
    # Determines if the peer should log_download_complete or not and if it should it logs it
    should_log = False
    with state["lock"]:
        if (not state["finished"]
            and count_pieces(state["local"], state["num_pieces"]) == state["num_pieces"]):
            state["finished"] = True
            should_log = True

    if should_log:
        logger.log_complete()


def all_done(state: dict, ids: list) -> bool:
    # Returns True when all configured peers have the full file and false if the contrary is the case
    with state["publish_lock"]:
        with state["lock"]:
            if count_pieces(state["local"], state["num_pieces"]) != state["num_pieces"]:
                return False

            for peer_id in ids:
                if peer_id == state["peer_id"]:
                    continue
                if peer_id not in state["remote_bits"] or count_pieces(state["remote_bits"][peer_id], state["num_pieces"]) != state["num_pieces"]:
                    return False

        return True


def shutdown(state: dict, connected: dict,
                  threads: list) -> None:
    # Performs a proper socket shutdown for all of the connected peers
    with state["lock"]:
        state["stop"] = True
        state["stop_event"].set()
        sockets = list(connected.values())

    for sock in sockets:
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass

    for thread in threads:
        thread.join()
