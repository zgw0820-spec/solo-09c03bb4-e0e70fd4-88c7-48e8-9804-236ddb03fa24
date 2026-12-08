"""SIP 报文构造：双路试拨（orchestrator）与并发试拨（burst）共用的纯函数。"""
from __future__ import annotations

from sipkit.sipmsg import SipMessage, new_branch

from .config import CALLER_USER, SIP_VIA_HOST, SIP_VIA_PORT


def via_value(branch: str) -> str:
    return f"SIP/2.0/UDP {SIP_VIA_HOST}:{SIP_VIA_PORT};branch={branch};rport"


def from_value(from_tag: str) -> str:
    return f'"DutyDesk" <sip:{CALLER_USER}@{SIP_VIA_HOST}:{SIP_VIA_PORT}>;tag={from_tag}'


def to_value(number: str, host: str, port: int, to_tag: str | None = None,
             received_to: str | None = None) -> str:
    if received_to and "tag=" in received_to.lower():
        return received_to
    tag = f";tag={to_tag}" if to_tag else ""
    return f"<sip:{number}@{host}:{port}>{tag}"


def our_contact() -> str:
    return f"<sip:{CALLER_USER}@{SIP_VIA_HOST}:{SIP_VIA_PORT}>"


def build_invite(number: str, host: str, port: int, call_id: str,
                 from_tag: str, branch: str, cseq: int = 1) -> SipMessage:
    req_uri = f"sip:{number}@{host}:{port}"
    return SipMessage(
        method="INVITE",
        request_uri=req_uri,
        headers=[
            ("Via", via_value(branch)),
            ("From", from_value(from_tag)),
            ("To", f"<sip:{number}@{host}:{port}>"),
            ("Call-ID", call_id),
            ("CSeq", f"{cseq} INVITE"),
            ("Contact", our_contact()),
            ("Max-Forwards", "70"),
            ("User-Agent", "DutyDial-FastAPI/1.0 signaling-demo"),
        ],
    )


def build_cancel(invite: SipMessage, call_id: str, cseq: int) -> SipMessage:
    """CANCEL 必须复用 INVITE 的顶层 Via branch、Request-URI 与 CSeq 号。"""
    return SipMessage(
        method="CANCEL",
        request_uri=invite.request_uri,
        headers=[
            ("Via", invite.header("Via", "")),
            ("From", invite.header("From", "")),
            ("To", invite.header("To", "")),
            ("Call-ID", call_id),
            ("CSeq", f"{cseq} CANCEL"),
            ("Max-Forwards", "70"),
        ],
    )


def build_ack_2xx(number: str, target: tuple[str, int], call_id: str,
                  from_tag: str, to_header: str | None, cseq: int) -> SipMessage:
    """对 2xx 的 ACK：新 Via branch，送往 200 的 Contact。"""
    return SipMessage(
        method="ACK",
        request_uri=f"sip:{number}@{target[0]}:{target[1]}",
        headers=[
            ("Via", via_value(new_branch())),
            ("From", from_value(from_tag)),
            ("To", to_header or f"<sip:{number}@{target[0]}:{target[1]}>"),
            ("Call-ID", call_id),
            ("CSeq", f"{cseq} ACK"),
            ("Max-Forwards", "70"),
        ],
    )


def build_tx_ack(number: str, host: str, port: int, invite_via: str,
                 call_id: str, from_tag: str, to_header: str | None,
                 cseq: int) -> SipMessage:
    """对非 2xx 终态的事务层 ACK：复用 INVITE 的 Via branch。"""
    return SipMessage(
        method="ACK",
        request_uri=f"sip:{number}@{host}:{port}",
        headers=[
            ("Via", invite_via),
            ("From", from_value(from_tag)),
            ("To", to_header or f"<sip:{number}@{host}:{port}>"),
            ("Call-ID", call_id),
            ("CSeq", f"{cseq} ACK"),
            ("Max-Forwards", "70"),
        ],
    )


def build_bye(number: str, target: tuple[str, int], call_id: str,
              from_tag: str, to_tag: str | None, cseq: int) -> SipMessage:
    return SipMessage(
        method="BYE",
        request_uri=f"sip:{number}@{target[0]}:{target[1]}",
        headers=[
            ("Via", via_value(new_branch())),
            ("From", from_value(from_tag)),
            ("To", to_value(number, target[0], target[1], to_tag)),
            ("Call-ID", call_id),
            ("CSeq", f"{cseq} BYE"),
            ("Contact", our_contact()),
            ("Max-Forwards", "70"),
        ],
    )
