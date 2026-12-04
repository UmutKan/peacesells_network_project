import asyncio
import json
import struct
from dataclasses import dataclass
from enum import IntEnum, IntFlag
from typing import Any, Dict, Optional

# Sabitler
MAGIC = b"CA"  # 0x43 0x41
HEADER_FORMAT = "!2sBBIIHH"  # Magic(2), MsgType(1), Flags(1), SessionID(4), SeqNum(4), PayloadLen(2), Checksum(2)
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)  # 16 Bytes
MAX_PAYLOAD_SIZE = 65535

DEFAULT_TCP_PORT = 49900
DEFAULT_UDP_PORT = 49901


class MsgType(IntEnum):
    # UDP Mesajları
    DISCOVER_REQ = 0x01
    DISCOVER_RESP = 0x02
    PRICE_TICK = 0x40

    # TCP Mesajları
    HELLO = 0x10
    HELLO_ACK = 0x11
    SYNC_REQ = 0x20
    SYNC_RESP = 0x21
    BID = 0x30
    BID_ACK = 0x31

    # Ortak (UDP / TCP)
    HEARTBEAT = 0x50

    AUCTIONEER_AUTH = 0x60  # İstemci -> Sunucu: Müzayedeci giriş isteği
    AUCTIONEER_AUTH_ACK = 0x61  # Sunucu -> İstemci: Müzayedeci giriş sonucu
    CREATE_AUCTION = 0x62  # İstemci -> Sunucu: Yeni açık artırma kuyruğa ekleme
    CREATE_AUCTION_ACK = 0x63  # Sunucu -> İstemci: Kuyruğa ekleme sonucu
    END_AUCTION = 0x64  # İstemci -> Sunucu: Aktif açık artırmayı erken bitir
    END_AUCTION_ACK = 0x65  # Sunucu -> İstemci: Erken bitirme sonucu
    REMOVE_QUEUED_AUCTION = 0x66  # İstemci -> Sunucu: Kuyruktaki açık artırmayı sil
    REMOVE_QUEUED_AUCTION_ACK = 0x67  # Sunucu -> İstemci: Kuyruktan silme sonucu


class Flags(IntFlag):
    NONE = 0x00
    ACK_REQUIRED = 0x01
    RETRY = 0x02


class ProtocolError(Exception):
    """Bozuk magic byte, geçersiz CRC veya hatalı paket yapısı."""


def crc16_ccitt(data: bytes) -> int:
    """CRC-16/CCITT-FALSE (polinom: 0x1021, başlangıç: 0xFFFF)."""
    crc = 0xFFFF
    for byte in data:
        crc ^= byte << 8  #XOR byte X 256
        for _ in range(8):
            if crc & 0x8000:
                crc = ((crc << 1) ^ 0x1021) & 0xFFFF
            else:
                crc = (crc << 1) & 0xFFFF
    return crc


@dataclass
class Packet:
    msg_type: MsgType
    session_id: int = 0
    seq_num: int = 0
    flags: Flags = Flags.NONE
    payload: Optional[Dict[str, Any]] = None

    def encode(self) -> bytes:
        """Paketi 16 byte binary başlık + JSON payload olarak serileştirir."""
        payload_bytes = (
            json.dumps(self.payload, separators=(",", ":")).encode("utf-8")
            if self.payload is not None
            else b""
        )
        payload_len = len(payload_bytes)
        if payload_len > MAX_PAYLOAD_SIZE:
            raise ProtocolError(f"Payload çok büyük: {payload_len} byte")

        # İlk 14 byte (Checksum hariç)
        header_without_crc = struct.pack(
            "!2sBBIIH",
            MAGIC,
            int(self.msg_type),
            int(self.flags),
            self.session_id,
            self.seq_num,
            payload_len,
        )
        checksum = crc16_ccitt(header_without_crc + payload_bytes)
        return header_without_crc + struct.pack("!H", checksum) + payload_bytes

    @classmethod
    def decode(cls, raw_data: bytes) -> "Packet":
        """Tam bir ham paketi (ör. UDP datagramı) çözer ve CRC doğrulaması yapar."""
        if len(raw_data) < HEADER_SIZE:
            raise ProtocolError(f"Paket 16 byte'tan kısa: {len(raw_data)}")

        header = raw_data[:HEADER_SIZE]
        magic, msg_type_val, flags_val, session_id, seq_num, payload_len, received_crc = struct.unpack(
            HEADER_FORMAT, header
        )

        if magic != MAGIC:
            raise ProtocolError(f"Geçersiz Magic byte: {magic!r}")

        payload_bytes = raw_data[HEADER_SIZE : HEADER_SIZE + payload_len]
        if len(payload_bytes) != payload_len:
            raise ProtocolError(
                f"Eksik payload: beklenen {payload_len}, gelen {len(payload_bytes)}"
            )

        expected_crc = crc16_ccitt(header[:14] + payload_bytes)
        if received_crc != expected_crc:
            raise ProtocolError(
                f"CRC uyuşmazlığı: beklenen 0x{expected_crc:04X}, gelen 0x{received_crc:04X}"
            )

        try:
            msg_type = MsgType(msg_type_val)
        except ValueError as exc:
            raise ProtocolError(f"Bilinmeyen MsgType: 0x{msg_type_val:02X}") from exc

        payload = json.loads(payload_bytes.decode("utf-8")) if payload_bytes else {}
        return cls(
            msg_type=msg_type,
            session_id=session_id,
            seq_num=seq_num,
            flags=Flags(flags_val),
            payload=payload,
        )


async def read_tcp_packet(reader: asyncio.StreamReader) -> Optional[Packet]:
    """
    TCP byte akışından tam bir çerçevelenmiş (framed) paket okur.
    Bağlantı temiz şekilde kapandıysa None döner.
    """
    try:
        header = await reader.readexactly(HEADER_SIZE)
    except asyncio.IncompleteReadError as exc:
        if len(exc.partial) == 0:
            return None  # İstemci bağlantıyı temiz kapattı (EOF)
        raise ProtocolError("TCP akışı başlık ortasında koptu") from exc

    magic, _, _, _, _, payload_len, _ = struct.unpack(HEADER_FORMAT, header)
    if magic != MAGIC:
        raise ProtocolError(f"TCP akışında geçersiz Magic byte: {magic!r}")

    try:
        payload_bytes = await reader.readexactly(payload_len) if payload_len > 0 else b""
    except asyncio.IncompleteReadError as exc:
        raise ProtocolError("TCP akışı payload ortasında koptu") from exc

    return Packet.decode(header + payload_bytes)