import socket
import struct
import random
from event_logger import EventLogger
from peer_state import has_piece, is_interested, count_pieces, set_piece, store_bitfield
from protocol_codec import encode_index, encode_message, encode_piece, recv_message
from file_storage import read_piece, write_piece, piece_length


def pick_piece(local: bytearray, remote: bytearray,
                       pending: dict, num_pieces: int) -> int | None:
    '''
    Selects a piece hat the neighbor has that we don't at random and returns its index
    '''
    candidates = []
    for i in range(num_pieces):
        if i in pending or has_piece(local, i):
            continue
        if has_piece(remote, i):
            candidates.append(i)

    if not candidates:
        return None

    return random.choice(candidates)


def send_message(state: dict, send_locks: dict, connected: dict, neighbor: int, message: bytes) -> None:
    # Sends a message or shuts down a failed connection
    with state["lock"]:
        sock = connected.get(neighbor)
        lock = send_locks.get(neighbor)
        if state["stop"] or sock is None:
            return

    try:
        with lock:
            sock.sendall(message)
    except OSError:
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass


def request_piece(state: dict, send_locks: dict,
                       connected: dict, neighbor: int, types: dict) -> None:
    # Requests one missing piece from neigh_id
    with state["lock"]:
        if state["stop"] or neighbor not in connected or neighbor not in state["allowed_download"] or neighbor in state["pending"].values():
            return

        index = pick_piece(state["local"], state["remote_bits"][neighbor],
                                            state["pending"], state["num_pieces"])
        if index is not None:
            state["pending"][index] = neighbor

    if index is not None:
        send_message(state, send_locks, connected, neighbor, encode_index(types["request"], index))


def handle_message(kind: int, payload: bytes, neighbor: int,
                             state: dict, send_locks: dict, connected: dict,
                             logger: EventLogger, types: dict) -> None:
    # Message handler for each message type
    if kind in (types["choke"], types["unchoke"], types["interested"],
                    types["not_interested"]) and payload:
        raise ValueError("Unexpected message payload")

    if kind in (types["have"], types["request"], types["piece"]):
        if kind == types["piece"]:
            if len(payload) < 4:
                raise ValueError("Missing piece index")
        elif len(payload) != 4:
            raise ValueError("Invalid piece index payload length")
        index = struct.unpack(">I", payload[:4])[0]
        if not 0 <= index < state["num_pieces"]:
            raise ValueError("Invalid piece index")
        if kind == types["piece"] and len(payload) - 4 != piece_length(index,
                                                                                 state["file_size"], state["piece_size"]):
            raise ValueError("Invalid piece length")

    if kind == types["choke"]:
        stale_pieces = []
        with state["lock"]:
            state["allowed_download"].discard(neighbor)
            for index, owner in list(state["pending"].items()):
                if owner == neighbor:
                    del state["pending"][index]
                    stale_pieces.append(index)

        logger.log_choked(neighbor)
        for i in stale_pieces:
            for id in list(connected.keys()):
                if id != neighbor:
                    request_piece(state, send_locks, connected, id, types)

    elif kind == types["unchoke"]:
        with state["lock"]:
            state["allowed_download"].add(neighbor)
        logger.log_unchoked(neighbor)
        request_piece(state, send_locks, connected, neighbor, types)

    elif kind == types["interested"]:
        with state["lock"]:
            state["interested"].add(neighbor)
        logger.log_interested(neighbor)

    elif kind == types["not_interested"]:
        with state["lock"]:
            state["interested"].discard(neighbor)
        logger.log_not_interested(neighbor)

    elif kind == types["have"]:
        with state["publish_lock"]:
            notify = False

            with state["lock"]:
                set_piece(state["remote_bits"][neighbor], index)

                if not has_piece(state["local"], index):
                    if neighbor not in state["our_interest"]:
                        state["our_interest"].add(neighbor)
                        notify = True

            logger.log_have(neighbor, index)

            if notify:
                send_message(state, send_locks, connected, neighbor, encode_message(types["interested"]))

            request_piece(state, send_locks, connected, neighbor, types)

    elif kind == types["bitfield"]:
        with state["publish_lock"]:
            with state["lock"]:
                store_bitfield(state["remote_bits"], neighbor, payload, state["num_pieces"])
                interested = is_interested(state["local"], state["remote_bits"][neighbor], state["num_pieces"])
                if interested:
                    state["our_interest"].add(neighbor)
                    interest_msg = encode_message(types["interested"])

                else:
                    state["our_interest"].discard(neighbor)
                    interest_msg = encode_message(types["not_interested"])

            send_message(state, send_locks, connected, neighbor, interest_msg)

            request_piece(state, send_locks, connected, neighbor, types)

    elif kind == types["request"]:
        with state["choke_lock"]:
            with state["lock"]:
                if neighbor not in state["allowed_upload"]:
                    return

                if not has_piece(state["local"], index):
                    return

            data = read_piece(state["peer_id"], state["file_name"], index, state["file_size"], state["piece_size"])
            send_message(state, send_locks, connected, neighbor, encode_piece(index, data))

    elif kind == types["piece"]:
        piece_data = payload[4:]

        with state["publish_lock"]:
            with state["lock"]:
                have_piece = has_piece(state["local"], index)
                state["rates"][neighbor] += len(piece_data)

            if have_piece:
                with state["lock"]:
                    if state["pending"].get(index) == neighbor:
                        del state["pending"][index]
                request_piece(state, send_locks, connected, neighbor, types)
                return

            uninterested = []

            write_piece(state["peer_id"], state["file_name"], index, piece_data, state["file_size"], state["piece_size"])
            with state["lock"]:
                set_piece(state["local"], index)
                if state["pending"].get(index) == neighbor:
                    del state["pending"][index]
                count = count_pieces(state["local"], state["num_pieces"])

                for id, bitfield in state["remote_bits"].items():
                    if id in state["our_interest"]:
                        if not is_interested(state["local"], bitfield, state["num_pieces"]):
                            state["our_interest"].discard(id)
                            uninterested.append(id)

            logger.log_piece(neighbor, index, count)

            have_msg = encode_index(types["have"], index)
            for id in list(connected.keys()):
                send_message(state, send_locks, connected, id, have_msg)

            not_msg = encode_message(types["not_interested"])
            for id in uninterested:
                send_message(state, send_locks, connected, id, not_msg)

        request_piece(state, send_locks, connected, neighbor, types)


def peer_reader(neighbor: int, sock: socket.socket, state: dict,
                send_locks: dict, connected: dict,
                logger: EventLogger, types: dict) -> None:
    # Reads messages from neigh_id until finished or disconnected
    first = True
    max_length = max(5 + state["piece_size"], 1 + (state["num_pieces"] + 7) // 8, 5)
    try:
        while True:
            with state["lock"]:
                if state["stop"]:
                    break
            kind, payload = recv_message(sock, max_length)
            if kind == types["bitfield"] and not first:
                raise ValueError("Unexpected bitfield message")
            first = False
            handle_message(kind, payload, neighbor, state, send_locks, connected, logger, types)

    except (OSError, EOFError, ValueError):
        pass

    finally:
        with state["lock"]:
            connected.pop(neighbor, None)
            send_locks.pop(neighbor, None)
            state["rates"].pop(neighbor, None)
            for peer_id, owner in list(state["pending"].items()):
                if owner == neighbor:
                    del state["pending"][peer_id]
            state["allowed_download"].discard(neighbor)
            state["allowed_upload"].discard(neighbor)
            state["interested"].discard(neighbor)
            state["our_interest"].discard(neighbor)
            if neighbor in state["preferred"]:
                state["preferred"].remove(neighbor)
            if state["optimistic"] == neighbor:
                state["optimistic"] = None
            remaining = list(connected.keys())
            incomplete = count_pieces(state["remote_bits"][neighbor], state["num_pieces"]) != state["num_pieces"]

        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        sock.close()

        for id in remaining:
            request_piece(state, send_locks, connected, id, types)

        with state["lock"]:
            if incomplete and not state["stop"]:
                state["error"] = EOFError(f"Peer {neighbor} disconnected before completing the file")
