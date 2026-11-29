def create_bitfield(num_pieces: int, has_file: bool) -> bytearray:
    # Creates the initial bitfield bytearray for a peer.
    num_bytes = (num_pieces + 7) // 8
    bitfield = bytearray(num_bytes)

    if has_file:
        for i in range(num_bytes):
            bitfield[i] = 0xFF
        if num_pieces % 8 != 0:
            bitfield[-1] = (0xFF << (8 - (num_pieces % 8))) & 0xFF

    return bitfield

def has_piece(bitfield: bytearray, index: int) -> bool:
    '''
    Returns True if the specific piece is set in the bitfield
    bytearray and False if the contrary is the case
    '''
    byte_index = index // 8
    target_bit_mask = 1 << (7 - index % 8)

    return (bitfield[byte_index] & target_bit_mask) != 0

def set_piece(bitfield: bytearray, index: int) -> None:
    '''
    Sets the bit of the specific piece to 1 (owned)
    in the given bitfield bytearray.
    '''
    byte_index = index // 8
    target_bit_mask = 1 << (7 - index % 8)

    bitfield[byte_index] |= target_bit_mask

def count_pieces(bitfield: bytearray, num_pieces: int) -> int:
    '''
    Calculates and returns the number of pieces currently owned
    according to the input bitfield bytearray
    '''
    count = 0
    for i in range(num_pieces):
        if has_piece(bitfield, i):
            count += 1
    return count

def store_neigh_bitfield(neigh_bitfields: dict, neigh_id: int,
                         bitfield_bytes: bytes, num_pieces: int) -> None:
    # Saves or updates the input bitfield (from a neighbor) in a dict
    num_bytes = (num_pieces + 7) // 8
    if len(bitfield_bytes) != num_bytes:
        raise ValueError("Invalid bitfield length")
    if num_pieces % 8 and bitfield_bytes[-1] & ((1 << (8 - num_pieces % 8)) - 1):
        raise ValueError("Invalid spare bitfield bits")
    neigh_bitfields[neigh_id] = bytearray(bitfield_bytes)

def is_interested(bitfield: bytearray,
                     neigh_bitfield: bytearray, num_pieces: int) -> bool:
    '''
    Returns True if this peer should be interested in a neighbor's data
    and False if the contrary is the case
    '''
    for i in range(num_pieces):
        if has_piece(neigh_bitfield, i) and not has_piece(bitfield, i):
            return True

    return False