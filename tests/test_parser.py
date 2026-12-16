import json

from app.config import Settings
from app.sftp_sync import normalize_timestamp, parse_baileys_payload


def payload(**overrides):
    key = {
        "id": "MSG-1",
        "remoteJid": "15550001111@s.whatsapp.net",
        "fromMe": False,
    }
    content = {
        "key": key,
        "message": {"conversation": "Hello there"},
        "pushName": "Alice",
    }
    data = {"content": content}
    for path, value in overrides.items():
        target = data
        parts = path.split(".")
        for part in parts[:-1]:
            target = target[part]
        target[parts[-1]] = value
    return json.dumps(data)


def test_parses_plain_text_message():
    parsed = parse_baileys_payload(payload())

    assert parsed is not None
    assert parsed["mid"] == "MSG-1"
    assert parsed["chat_jid"] == "15550001111@s.whatsapp.net"
    assert parsed["display_name"] == "Alice"
    assert parsed["phone_number"] == "15550001111"
    assert parsed["content"] == "Hello there"
    assert parsed["msg_type"] == "text"
    assert parsed["from_me"] == 0


def test_prefers_remote_jid_alt_over_lid():
    key = {
        "id": "MSG-2",
        "remoteJid": "998877665544@lid",
        "remoteJidAlt": "15550002222@s.whatsapp.net",
        "fromMe": True,
    }
    parsed = parse_baileys_payload(
        json.dumps(
            {
                "content": {
                    "key": key,
                    "message": {"extendedTextMessage": {"text": "Sent by me"}},
                }
            }
        )
    )

    assert parsed is not None
    assert parsed["chat_jid"] == "15550002222@s.whatsapp.net"
    assert parsed["phone_number"] == "15550002222"
    assert parsed["from_me"] == 1


def test_uses_contact_alias_when_lid_has_no_remote_jid_alt():
    key = {
        "id": "MSG-3",
        "remoteJid": "998877665544@lid",
        "fromMe": False,
    }
    parsed = parse_baileys_payload(
        json.dumps(
            {
                "content": {
                    "key": key,
                    "message": {"conversation": "From LID only"},
                    "pushName": "Alice",
                }
            }
        ),
        contact_aliases={"998877665544@lid": "15550003333@s.whatsapp.net"},
    )

    assert parsed is not None
    assert parsed["chat_jid"] == "15550003333@s.whatsapp.net"
    assert parsed["phone_number"] == "15550003333"
    assert parsed["from_me"] == 0


def test_extracts_media_captions():
    parsed = parse_baileys_payload(
        payload(**{"content.message": {"imageMessage": {"caption": "Holiday"}}})
    )

    assert parsed is not None
    assert parsed["content"] == "[Image] Holiday"
    assert parsed["msg_type"] == "image"


def test_unwraps_view_once_messages():
    parsed = parse_baileys_payload(
        payload(
            **{
                "content.message": {
                    "viewOnceMessageV2": {
                        "message": {"conversation": "Secret text"},
                    }
                }
            }
        )
    )

    assert parsed is not None
    assert parsed["content"] == "Secret text"


def test_rejects_groups_and_protocol_messages():
    group = payload(**{"content.key.remoteJid": "1203630@g.us"})
    protocol = payload(**{"content.message": {"protocolMessage": {"type": 0}}})

    assert parse_baileys_payload(group) is None
    assert parse_baileys_payload(protocol) is None


def test_normalizes_timestamp_formats():
    assert normalize_timestamp("2025-01-02 03:04:05 +00:00") == "2025-01-02T03:04:05.000Z"
    assert normalize_timestamp(1_735_781_045_000) == "2025-01-02T01:24:05.000Z"


def test_normalizes_pasted_sftp_and_panel_paths():
    settings = Settings(
        _env_file=None,
        sftp_host="sftp://node.example.com:2022",
        remote_db_path="https://panel.example.com/server/abc/files/edit#/levanter/messages.db",
    )

    assert settings.sftp_host == "node.example.com"
    assert settings.remote_db_path == "/levanter/messages.db"
