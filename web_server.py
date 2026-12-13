import os
from flask import Flask
from threading import Thread

app = Flask('')

@app.route('/')
def home():
    return "NewsRadar v6.4 System Online 🛰️"

def run():
    port = int(os.getenv("PORT") or "8080")
    app.run(host='0.0.0.0', port=port)

def keep_alive():
    t = Thread(target=run, daemon=True)
    t.start()