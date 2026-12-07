from flask import Flask
from flask_socketio import SocketIO
from kafka import KafkaConsumer
import json
import threading

app = Flask(__name__)
socketio = SocketIO(app, cors_allowed_origins="*")

consumer = KafkaConsumer(
    'soc_attacks',
    bootstrap_servers='kafka:9092',
    auto_offset_reset='latest',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

def consume_attacks():

    for message in consumer:

        attack = message.value

        socketio.emit("attack_event", attack)

        print("[ATTACK]", attack)

@app.route("/")
def home():
    return "SOC Backend Running"

if __name__ == "__main__":

    threading.Thread(target=consume_attacks).start()

    socketio.run(app, host="0.0.0.0", port=5000)