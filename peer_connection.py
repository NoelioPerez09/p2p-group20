import socket
import struct
import random
from event_logger import EventLogger
from peer_state import has_piece, is_interested, count_pieces, set_piece, store_neigh_bitfield
from protocol_codec import encode_havereq_message, encode_message, encode_piece_message, recv_message
from file_storage import read_piece, write_piece, get_piece_size


def pick_piece(local_bitfield: bytearray, neigh_bitfield: bytearray,
                       pending_requests: dict, num_pieces: int) -> int | None:
    '''
    Selects a piece hat the neighbor has that we don't at random and returns its index
    '''
    candidates = []
    for i in range(num_pieces):
        if i in pending_requests or has_piece(local_bitfield, i):
            continue
        if has_piece(neigh_bitfield, i):
            candidates.append(i)

    if not candidates:
        return None

    return random.choice(candidates)


def send_message(state: dict, send_locks: dict, connected: dict, neigh_id: int, message: bytes) -> None:
    # Sends a message or shuts down a failed connection 
    with state["lock"]:
        sock = connected.get(neigh_id)
        lock = send_locks.get(neigh_id)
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
                       connected: dict, neigh_id: int, msg_types: dict) -> None:
    # Requests one missing piece from neigh_id
    with state["lock"]:
        if state["stop"] or neigh_id not in connected or neigh_id not in state["unchoked_by"] or neigh_id in state["pending_requests"].values():
            return

        piece_to_request = pick_piece(state["local_bitfield"], state["neigh_bitfields"][neigh_id],
                                            state["pending_requests"], state["num_pieces"])
        if piece_to_request is not None:
            state["pending_requests"][piece_to_request] = neigh_id

    if piece_to_request is not None:
        msg = encode_havereq_message(msg_types["request"], piece_to_request)
        send_message(state, send_locks, connected, neigh_id, msg)


def handle_message(msg_type: int, payload: bytes, neigh_id: int,
                             state: dict, send_locks: dict, connected: dict,
                             logger: EventLogger, msg_types: dict) -> None:
    # Message handler for each message type
    if msg_type in (msg_types["choke"], msg_types["unchoke"], msg_types["interested"], 
                    msg_types["not_interested"]) and payload:
        raise ValueError("Unexpected message payload")

    if msg_type in (msg_types["have"], msg_types["request"], msg_types["piece"]):
        if msg_type == msg_types["piece"]:
            if len(payload) < 4:
                raise ValueError("Missing piece index")
        elif len(payload) != 4:
            raise ValueError("Invalid piece index payload length")
        piece_index = struct.unpack(">I", payload[:4])[0]
        if not 0 <= piece_index < state["num_pieces"]:
            raise ValueError("Invalid piece index")
        if msg_type == msg_types["piece"] and len(payload) - 4 != get_piece_size(piece_index, 
                                                                                 state["file_size"], state["piece_size"]):
            raise ValueError("Invalid piece length")

    if msg_type == msg_types["choke"]:
        stale_pieces = []
        with state["lock"]:
            state["unchoked_by"].discard(neigh_id)
            for peer_index, owner_id in list(state["pending_requests"].items()):
                if owner_id == neigh_id:
                    del state["pending_requests"][peer_index]
                    stale_pieces.append(peer_index)

        logger.log_choked(neigh_id)
        for i in stale_pieces:
            for id in list(connected.keys()):
                if id != neigh_id:
                    request_piece(state, send_locks, connected, id, msg_types)

    elif msg_type == msg_types["unchoke"]:
        with state["lock"]:
            state["unchoked_by"].add(neigh_id)
        logger.log_unchoked(neigh_id)
        request_piece(state, send_locks, connected, neigh_id, msg_types)

    elif msg_type == msg_types["interested"]:
        with state["lock"]:
            state["interested_in_us"].add(neigh_id)
        logger.log_interested(neigh_id)

    elif msg_type == msg_types["not_interested"]:
        with state["lock"]:
            state["interested_in_us"].discard(neigh_id)
        logger.log_not_interested(neigh_id)

    elif msg_type == msg_types["have"]:
        with state["publish_lock"]:
            send_interested = False

            with state["lock"]:
                set_piece(state["neigh_bitfields"][neigh_id], piece_index)

                if not has_piece(state["local_bitfield"], piece_index):
                    if neigh_id not in state["we_are_interested_in"]:
                        state["we_are_interested_in"].add(neigh_id)
                        send_interested = True

            logger.log_have(neigh_id, piece_index)

            if send_interested:
                message = encode_message(msg_types["interested"])
                send_message(state, send_locks, connected, neigh_id, message)

            request_piece(state, send_locks, connected, neigh_id, msg_types)

    elif msg_type == msg_types["bitfield"]:
        with state["publish_lock"]:
            send_interest_request = None

            with state["lock"]:
                store_neigh_bitfield(state["neigh_bitfields"], neigh_id, payload, state["num_pieces"])
                interested = is_interested(state["local_bitfield"], state["neigh_bitfields"][neigh_id], state["num_pieces"])
                if interested:
                    state["we_are_interested_in"].add(neigh_id)
                    send_interest_request = encode_message(msg_types["interested"])

                else:
                    state["we_are_interested_in"].discard(neigh_id)
                    send_interest_request = encode_message(msg_types["not_interested"])

            if send_interest_request is not None:
                send_message(state, send_locks, connected, neigh_id, send_interest_request)

            request_piece(state, send_locks, connected, neigh_id, msg_types)

    elif msg_type == msg_types["request"]:
        with state["choke_lock"]:
            with state["lock"]:
                if neigh_id not in state["unchoked_by_us"]:
                    return

                if not has_piece(state["local_bitfield"], piece_index):
                    return

            data = read_piece(state["peer_id"], state["file_name"], piece_index, state["file_size"], state["piece_size"])
            message = encode_piece_message(piece_index, data)
            send_message(state, send_locks, connected, neigh_id, message)

    elif msg_type == msg_types["piece"]:
        piece_data = payload[4:]

        with state["publish_lock"]:
            with state["lock"]:
                have_piece = has_piece(state["local_bitfield"], piece_index)
                state["interval_bytes"][neigh_id] += len(piece_data)

            if have_piece:
                with state["lock"]:
                    if state["pending_requests"].get(piece_index) == neigh_id:
                        del state["pending_requests"][piece_index]
                request_piece(state, send_locks, connected, neigh_id, msg_types)
                return

            not_interested_peers = []

            write_piece(state["peer_id"], state["file_name"], piece_index, piece_data, state["file_size"], state["piece_size"])
            with state["lock"]:
                set_piece(state["local_bitfield"], piece_index)
                if state["pending_requests"].get(piece_index) == neigh_id:
                    del state["pending_requests"][piece_index]
                owned_count = count_pieces(state["local_bitfield"], state["num_pieces"])

                for id, bitfield in state["neigh_bitfields"].items():
                    if id in state["we_are_interested_in"]:
                        if not is_interested(state["local_bitfield"], bitfield, state["num_pieces"]):
                            state["we_are_interested_in"].discard(id)
                            not_interested_peers.append(id)

            logger.log_piece_downloaded(neigh_id, piece_index, owned_count)

            have_response = encode_havereq_message(msg_types["have"], piece_index)
            for id in list(connected.keys()):
                send_message(state, send_locks, connected, id, have_response)

            not_interested_response = encode_message(msg_types["not_interested"])
            for id in not_interested_peers:
                send_message(state, send_locks, connected, id, not_interested_response)

        request_piece(state, send_locks, connected, neigh_id, msg_types)


def peer_reader(neigh_id: int, sock: socket.socket, state: dict,
                send_locks: dict, connected: dict,
                logger: EventLogger, msg_types: dict) -> None:
    # Reads messages from neigh_id until finished or disconnected
    first_message = True
    max_length = max(5 + state["piece_size"], 1 + (state["num_pieces"] + 7) // 8, 5)
    try:
        while True:
            with state["lock"]:
                if state["stop"]:
                    break
            msg_type, payload = recv_message(sock, max_length)
            if msg_type == msg_types["bitfield"] and not first_message:
                raise ValueError("Unexpected bitfield message")
            first_message = False
            handle_message(msg_type, payload, neigh_id, state, send_locks, connected, logger, msg_types)

    except (OSError, EOFError, ValueError):
        pass

    finally:
        with state["lock"]:
            connected.pop(neigh_id, None)
            send_locks.pop(neigh_id, None)
            state["interval_bytes"].pop(neigh_id, None)
            for peer_id, owner_id in list(state["pending_requests"].items()):
                if owner_id == neigh_id:
                    del state["pending_requests"][peer_id]
            state["unchoked_by"].discard(neigh_id)
            state["unchoked_by_us"].discard(neigh_id)
            state["interested_in_us"].discard(neigh_id)
            state["we_are_interested_in"].discard(neigh_id)
            if neigh_id in state["preferred_neighbors"]:
                state["preferred_neighbors"].remove(neigh_id)
            if state["optimistic_neighbor"] == neigh_id:
                state["optimistic_neighbor"] = None
            remaining = list(connected.keys())
            incomplete = count_pieces(state["neigh_bitfields"][neigh_id], state["num_pieces"]) != state["num_pieces"]

        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        sock.close()

        for id in remaining:
            request_piece(state, send_locks, connected, id, msg_types)

        with state["lock"]:
            if incomplete and not state["stop"]:
                state["connection_error"] = EOFError(f"Peer {neigh_id} disconnected before completing the file")