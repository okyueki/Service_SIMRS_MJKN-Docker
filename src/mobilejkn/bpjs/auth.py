"""BPJS Mobile JKN authentication headers, HMAC signatures, and response decryption."""

from __future__ import annotations

import base64
import hashlib
import hmac
import time
from typing import Callable

from cryptography.hazmat.primitives import padding
from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes

_URI_SAFE_ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+-$"
_URI_SAFE_INDEX = {char: idx for idx, char in enumerate(_URI_SAFE_ALPHABET)}


def utc_timestamp(now: float | None = None) -> str:
    """Return UTC epoch seconds as a string."""
    return str(int(time.time() if now is None else now))


def generate_signature(cons_id: str, secret_key: str, utc: str) -> str:
    """Compute base64(HMAC-SHA256(f'{cons_id}&{utc}', secret_key))."""
    message = f"{cons_id}&{utc}".encode("utf-8")
    digest = hmac.new(secret_key.encode("utf-8"), message, hashlib.sha256).digest()
    return base64.b64encode(digest).decode("utf-8")


def build_headers(
    cons_id: str,
    secret_key: str,
    user_key: str,
    utc: str | None = None,
) -> dict[str, str]:
    """Build the 5 required BPJS Mobile JKN HTTP request headers."""
    timestamp = utc_timestamp() if utc is None else utc
    return {
        "Content-Type": "application/json",
        "x-cons-id": cons_id,
        "x-timestamp": timestamp,
        "x-signature": generate_signature(cons_id, secret_key, timestamp),
        "user_key": user_key,
    }


def _decompress(length: int, reset_value: int, get_next_value: Callable[[int], int]) -> str:
    """Port of ApiBPJSLZString._decompress for LZString bitstreams."""
    dictionary: list[str] = [chr(i) for i in range(3)]
    enlarge_in = 4
    dict_size = 4
    num_bits = 3
    result: list[str] = []

    data_val = get_next_value(0)
    data_position = reset_value
    data_index = 1

    def read_bits(bit_count: int) -> int:
        nonlocal data_val, data_position, data_index
        bits = 0
        maxpower = 1 << bit_count
        power = 1
        while power != maxpower:
            resb = data_val & data_position
            data_position >>= 1
            if data_position == 0:
                data_position = reset_value
                if data_index >= length:
                    raise ValueError("Unexpected end of LZString input")
                data_val = get_next_value(data_index)
                data_index += 1
            if resb > 0:
                bits |= power
            power <<= 1
        return bits

    next_code = read_bits(2)
    if next_code == 0:
        first_char = chr(read_bits(8))
    elif next_code == 1:
        first_char = chr(read_bits(16))
    elif next_code == 2:
        return ""
    else:
        raise ValueError(f"Invalid LZString header code: {next_code}")

    dictionary.append(first_char)
    w = first_char
    result.append(w)

    while True:
        if data_index > length:
            return ""

        cc = read_bits(num_bits)
        if cc == 0:
            dictionary.append(chr(read_bits(8)))
            cc = dict_size
            dict_size += 1
            enlarge_in -= 1
        elif cc == 1:
            dictionary.append(chr(read_bits(16)))
            cc = dict_size
            dict_size += 1
            enlarge_in -= 1
        elif cc == 2:
            return "".join(result)

        if enlarge_in == 0:
            enlarge_in = 1 << num_bits
            num_bits += 1

        if cc < len(dictionary):
            entry = dictionary[cc]
        elif cc == dict_size:
            entry = w + w[0]
        else:
            raise ValueError(f"Invalid LZString dictionary index: {cc}")

        result.append(entry)
        dictionary.append(w + entry[0])
        dict_size += 1
        enlarge_in -= 1
        w = entry

        if enlarge_in == 0:
            enlarge_in = 1 << num_bits
            num_bits += 1


def decompress_uri_encoded_lzstring(encoded: str) -> str:
    """Decompress a URI-safe LZString payload (port of ApiBPJSLZString.decompressFromEncodedURIComponent)."""
    if not encoded:
        return ""

    normalized = encoded.replace(" ", "+")

    def get_char_value(index: int) -> int:
        ch = normalized[index]
        try:
            return _URI_SAFE_INDEX[ch]
        except KeyError as exc:
            raise ValueError(f"Invalid LZString URI character at index {index}: {ch!r}") from exc

    return _decompress(len(normalized), 32, get_char_value)


def decrypt_response(encrypted_data: str, cons_id: str, secret_key: str, utc: str) -> str:
    """Decrypt an AES-256-CBC + URI-encoded LZString BPJS response string."""
    digest = hashlib.sha256(f"{cons_id}{secret_key}{utc}".encode("utf-8")).digest()
    key = digest
    iv = digest[:16]

    cipher = Cipher(algorithms.AES(key), modes.CBC(iv))
    decryptor = cipher.decryptor()
    padded_plaintext = decryptor.update(base64.b64decode(encrypted_data)) + decryptor.finalize()

    unpadder = padding.PKCS7(128).unpadder()
    plaintext = unpadder.update(padded_plaintext) + unpadder.finalize()
    return decompress_uri_encoded_lzstring(plaintext.decode("utf-8"))
