from __future__ import annotations

import logging
import os
from typing import Callable, Optional

import paho.mqtt.client as mqtt
from dotenv import load_dotenv
from meshtastic.protobuf import mqtt_pb2

from .meshtastic import (
    Handlers,
    is_meshtastic_topic,
    process_packet,
    update_node_info,
    update_node_position,
    update_node_telemetry,
)


load_dotenv()

BROKER = os.getenv('MQTT_BROKER', '127.0.0.1')
USER = os.getenv('MQTT_USER', '')
PASS = os.getenv('MQTT_PASS', '')
PORT = int(os.getenv('MQTT_PORT', '1883'))
TOPICS = [t.strip() for t in os.getenv('MQTT_TOPICS', 'msh/US/CT/#').split(',') if t.strip()]


logger = logging.getLogger("meshy.mqtt")
_mqtt_client: Optional[mqtt.Client] = None
_schedule_callback: Optional[Callable[[str, str, str, str, Optional[str]], None]] = None
_allow_non_text: Callable[[], bool] = lambda: False


def set_schedule_callback(callback: Optional[Callable[[str, str, str, str, Optional[str]], None]]) -> None:
    global _schedule_callback
    _schedule_callback = callback


def set_non_text_supplier(func: Callable[[], bool]) -> None:
    global _allow_non_text
    _allow_non_text = func


def set_mqtt_client(client: Optional[mqtt.Client]) -> None:
    global _mqtt_client
    _mqtt_client = client


def get_mqtt_client() -> Optional[mqtt.Client]:
    return _mqtt_client


def _noop_schedule(channel_name: str, message_type: str, content: str, from_node: str, to_node: Optional[str] = None) -> None:
    logger.debug(
        "Dropping Discord delivery for %s:%s (no callback configured)",
        channel_name,
        message_type,
    )


__all__ = [
    "BROKER",
    "USER",
    "PASS",
    "PORT",
    "TOPICS",
    "on_connect",
    "on_message",
    "start_mqtt_client",
    "set_schedule_callback",
    "set_non_text_supplier",
    "set_mqtt_client",
    "get_mqtt_client",
]


def on_connect(client, userdata, flags, rc):
    if rc == 0:
        logger.info("Connected to MQTT broker")
        for topic in TOPICS:
            client.subscribe(topic, qos=0)  # QoS 0 to reduce duplicates
            logger.info("Subscribed to topic: %s", topic)
    else:
        logger.error("Failed to connect to MQTT broker. Return code: %s", rc)


def on_message(client, userdata, msg):
    try:
        if getattr(msg, "retain", False):
            logger.info("Skipping retained MQTT message on %s", msg.topic)
            return

        topic = msg.topic
        if is_meshtastic_topic(topic):
            service_envelope = mqtt_pb2.ServiceEnvelope()
            service_envelope.ParseFromString(msg.payload)
            schedule_cb = _schedule_callback or _noop_schedule
            handlers = Handlers(
                schedule_discord=schedule_cb,
                update_node_info=update_node_info,
                update_node_position=update_node_position,
                update_node_telemetry=update_node_telemetry,
            )
            process_packet(
                topic,
                service_envelope.packet,
                handlers=handlers,
                allow_non_text=_allow_non_text(),
            )
        else:
            logger.debug("Ignoring non-Meshtastic topic: %s", topic)

    except Exception as exc:
        logger.exception("Error processing MQTT message: %s", exc)


def start_mqtt_client():
    client = mqtt.Client()
    client.on_connect = on_connect
    client.on_message = on_message
    if USER:
        client.username_pw_set(USER, PASS)

    try:
        client.connect(BROKER, PORT, keepalive=60)
        logger.info("MQTT client starting…")
        set_mqtt_client(client)
        client.loop_forever()
    except Exception as exc:
        logger.error("MQTT error: %s", exc)
