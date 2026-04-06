"""
Tashi FoxMQ Warmup — The Stateful Handshake
Starter skeleton for participants.

FoxMQ is a Byzantine fault-tolerant MQTT 5.0 broker powered by Vertex consensus.
Any standard MQTT client library works against it — messages are consensus-ordered
before delivery, so all subscribers always see the same event order.

This script connects to a local FoxMQ node and:
  - Connects with credentials
  - Subscribes to the swarm topic
  - Publishes a raw HELLO message so you can see it arrive on the other side

Your job is to extend this into the full Stateful Handshake challenge.

Pre-requisites:
    1. FoxMQ broker running locally (see setup steps below or README)
    2. Python 3.8+
    3. pip install -r requirements.txt

Usage:
    python node.py --host 127.0.0.1 --port 1883 \\
                   --username agent_a --password secret \\
                   --agent-id agent_a
"""

import argparse
import json
import time
import threading
import paho.mqtt.client as mqtt

# ---------------------------------------------------------------------------
# Topics — you are free to add more
# ---------------------------------------------------------------------------
TOPIC_SWARM = "swarm/state"  # shared BFT-ordered state topic
TOPIC_HELLO = "swarm/hello"  # initial handshake topic

# ---------------------------------------------------------------------------
# Shared state — replicated across all agents via FoxMQ consensus ordering
# ---------------------------------------------------------------------------
state_lock = threading.Lock()
peer_state = {}  # peer_id -> { "peer_id", "last_seen_ms", "role", "status" }


def on_connect(client: mqtt.Client, userdata, flags, reason_code, properties):
    """Called when the client connects to the FoxMQ broker."""
    if reason_code == 0:
        print(f"[CONNECTED] broker={userdata['host']}:{userdata['port']}")

        # Subscribe to the shared swarm topics
        client.subscribe(TOPIC_SWARM, qos=1)
        client.subscribe(TOPIC_HELLO, qos=1)
        print(f"[SUBSCRIBED] {TOPIC_SWARM}, {TOPIC_HELLO}")

        # Initialize own state
        with state_lock:
            peer_state[userdata["agent_id"]] = {
                "peer_id": userdata["agent_id"],
                "last_seen_ms": now_ms(),
                "role": "scout",
                "status": "ready",
            }

        # Send HELLO handshake
        hello_msg = {
            "peer_id": userdata["agent_id"],
            "last_seen_ms": now_ms(),
            "role": "scout",
            "status": "ready",
            "type": "HELLO",
        }
        publish_json(client, TOPIC_HELLO, hello_msg)

        # Start background heartbeat thread
        heartbeat_thread = threading.Thread(
            target=heartbeat_loop, args=(client, userdata["agent_id"]), daemon=True
        )
        heartbeat_thread.start()

    else:
        print(f"[ERROR] Connection failed: {reason_code}")


def on_message(client: mqtt.Client, userdata, message: mqtt.MQTTMessage):
    """Called for every consensus-ordered message that arrives from FoxMQ."""
    topic = message.topic
    payload = message.payload.decode("utf-8")

    print(f"[RECV] topic={topic}  payload={payload}")

    try:
        data = json.loads(payload)
    except json.JSONDecodeError:
        print(f"[WARN] Invalid JSON payload received")
        return

    peer_id = data.get("peer_id")
    if not peer_id:
        return

    msg_type = data.get("type", "")
    my_id = userdata["agent_id"]
    current_time = now_ms()

    with state_lock:
        old_role = peer_state.get(peer_id, {}).get("role")
        new_role = data.get("role", "unknown")

        if msg_type == "HELLO":
            print(f"[HANDSHAKE] Received HELLO from {peer_id}")
            peer_state[peer_id] = {
                "peer_id": peer_id,
                "last_seen_ms": data.get("last_seen_ms", current_time),
                "role": new_role,
                "status": data.get("status", "unknown"),
            }
            print(f"[STATE] Updated state for {peer_id}: {peer_state[peer_id]}")

        elif msg_type == "HEARTBEAT":
            if peer_id in peer_state:
                peer_state[peer_id]["last_seen_ms"] = data.get(
                    "last_seen_ms", current_time
                )
                peer_state[peer_id]["role"] = new_role
                if peer_state[peer_id]["status"] == "stale":
                    print(f"[RECOVERED] Peer {peer_id} is back online")
                peer_state[peer_id]["status"] = data.get(
                    "status", peer_state[peer_id]["status"]
                )
            else:
                peer_state[peer_id] = {
                    "peer_id": peer_id,
                    "last_seen_ms": data.get("last_seen_ms", current_time),
                    "role": new_role,
                    "status": data.get("status", "unknown"),
                }

            print(f"[STATE] Updated state for {peer_id}: {peer_state[peer_id]}")

            # Detect role change from peer
            if old_role and old_role != new_role and peer_id != my_id:
                print(
                    f"[ROLE CHANGE] {peer_id} changed role from '{old_role}' to '{new_role}'"
                )

        # Stale detection - check all peers
        stale_threshold = 10000  # 10 seconds in milliseconds
        for pid, state in peer_state.items():
            if pid != my_id:
                if current_time - state["last_seen_ms"] > stale_threshold:
                    if state["status"] != "stale":
                        state["status"] = "stale"
                        print(f"[STALE] Peer {pid} is now stale")

    # Mirror role changes - Agent B mirrors Agent A's role
    if msg_type in ["HELLO", "HEARTBEAT"] and peer_id != my_id:
        with state_lock:
            peer_role = peer_state.get(peer_id, {}).get("role")
            my_role = peer_state.get(my_id, {}).get("role")
            if peer_role and peer_role != my_role:
                peer_state[my_id]["role"] = peer_role
                print(f"[MIRROR] Adopting role '{peer_role}' from {peer_id}")


def on_disconnect(client: mqtt.Client, userdata, flags, reason_code, properties):
    print(f"[DISCONNECTED] reason={reason_code}")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def now_ms() -> int:
    return int(time.time() * 1000)


def publish_json(client: mqtt.Client, topic: str, data: dict) -> None:
    """Publish a dict as a JSON message with QoS 1."""
    payload = json.dumps(data)
    client.publish(topic, payload, qos=1)
    print(f"[SEND] topic={topic}  payload={payload}")


def heartbeat_loop(client: mqtt.Client, agent_id: str) -> None:
    """Background thread that publishes heartbeats every 2 seconds."""
    while True:
        try:
            heartbeat_msg = {
                "peer_id": agent_id,
                "last_seen_ms": now_ms(),
                "role": "scout",
                "status": "ready",
                "type": "HEARTBEAT",
            }
            with state_lock:
                if agent_id in peer_state:
                    heartbeat_msg["role"] = peer_state[agent_id]["role"]
                    heartbeat_msg["status"] = peer_state[agent_id]["status"]
            publish_json(client, TOPIC_SWARM, heartbeat_msg)
        except Exception:
            pass
        time.sleep(2)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> None:
    parser = argparse.ArgumentParser(description="FoxMQ Warmup – Stateful Handshake")
    parser.add_argument("--host", default="127.0.0.1", help="FoxMQ broker host")
    parser.add_argument("--port", default=1883, type=int, help="FoxMQ broker MQTT port")
    parser.add_argument("--username", required=True, help="FoxMQ username")
    parser.add_argument("--password", required=True, help="FoxMQ password")
    parser.add_argument("--agent-id", required=True, help="Unique ID for this agent")
    args = parser.parse_args()

    client = mqtt.Client(
        client_id=args.agent_id,
        protocol=mqtt.MQTTv5,
        userdata={"host": args.host, "port": args.port, "agent_id": args.agent_id},
    )

    client.username_pw_set(args.username, args.password)
    client.on_connect = on_connect
    client.on_message = on_message
    client.on_disconnect = on_disconnect

    print(f"[INFO] Connecting to FoxMQ at {args.host}:{args.port} as {args.agent_id}")
    client.connect(args.host, args.port, keepalive=60)

    mqtt_thread = threading.Thread(target=client.loop_forever, daemon=True)
    mqtt_thread.start()

    if args.agent_id == "agent_a":
        print("[INFO] Press 'r' to toggle role, 'q' to quit")
        current_role = "scout"
        while True:
            try:
                key = input().strip().lower()
                if key == "q":
                    print("[INFO] Shutting down...")
                    client.disconnect()
                    break
                elif key == "r":
                    current_role = "carrier" if current_role == "scout" else "scout"
                    with state_lock:
                        if args.agent_id in peer_state:
                            peer_state[args.agent_id]["role"] = current_role
                    print(f"[TRIGGER] Changed role to '{current_role}'")
            except EOFError:
                break
            except Exception:
                pass
    else:
        print("[INFO] Agent running. Press Ctrl+C to stop.")
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            print("[INFO] Shutting down...")
            client.disconnect()


if __name__ == "__main__":
    main()
