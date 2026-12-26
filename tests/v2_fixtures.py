"""Reusable synthetic media fixtures for Sightglass v2 tests."""

from __future__ import annotations

import struct
import zlib

from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes

SYNTHETIC_IMAGE_KEY = bytes.fromhex("00112233445566778899aabbccddeeff")


def _png_bytes() -> bytes:
    def chunk(kind: bytes, data: bytes) -> bytes:
        return (
            struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data))
        )

    width = 3
    height = 2
    rows = b"".join(b"\x00" + bytes((255, 80 + row * 60, 120)) * width for row in range(height))
    return (
        b"\x89PNG\r\n\x1a\n"
        + chunk(b"IHDR", struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0))
        + chunk(b"IDAT", zlib.compress(rows))
        + chunk(b"IEND", b"")
    )


def _v2_image_bytes(image: bytes) -> bytes:
    aes_size = min(32, len(image))
    padding_size = 16 - (aes_size % 16)
    padded = image[:aes_size] + bytes([padding_size]) * padding_size
    encryptor = Cipher(algorithms.AES(SYNTHETIC_IMAGE_KEY), modes.ECB()).encryptor()
    encrypted = encryptor.update(padded) + encryptor.finalize()
    xor_size = min(16, len(image) - aes_size)
    raw_end = len(image) - xor_size
    return (
        b"\x07\x08V2\x08\x07"
        + struct.pack("<II", aes_size, xor_size)
        + b"\x00"
        + encrypted
        + image[aes_size:raw_end]
        + bytes(value ^ 0x88 for value in image[raw_end:])
    )


def _pdf_bytes(pages: tuple[str, ...]) -> bytes:
    objects: list[bytes] = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"",
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
    ]
    kids: list[str] = []
    for text in pages:
        page_number = len(objects) + 1
        stream_number = page_number + 1
        kids.append(f"{page_number} 0 R")
        escaped = text.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")
        stream = f"BT /F1 13 Tf 72 720 Td ({escaped}) Tj ET\n".encode("ascii")
        objects.append(
            (
                f"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] "
                f"/Resources << /Font << /F1 3 0 R >> >> /Contents {stream_number} 0 R >>"
            ).encode("ascii")
        )
        objects.append(
            f"<< /Length {len(stream)} >>\nstream\n".encode("ascii") + stream + b"endstream"
        )
    objects[1] = f"<< /Type /Pages /Kids [{' '.join(kids)}] /Count {len(kids)} >>".encode("ascii")
    body = bytearray(b"%PDF-1.4\n%\xe2\xe3\xcf\xd3\n")
    offsets = [0]
    for number, value in enumerate(objects, start=1):
        offsets.append(len(body))
        body.extend(f"{number} 0 obj\n".encode("ascii"))
        body.extend(value)
        body.extend(b"\nendobj\n")
    xref = len(body)
    body.extend(f"xref\n0 {len(objects) + 1}\n".encode("ascii"))
    body.extend(b"0000000000 65535 f \n")
    for offset in offsets[1:]:
        body.extend(f"{offset:010d} 00000 n \n".encode("ascii"))
    body.extend(
        (f"trailer\n<< /Size {len(objects) + 1} /Root 1 0 R >>\nstartxref\n{xref}\n%%EOF\n").encode(
            "ascii"
        )
    )
    return bytes(body)
