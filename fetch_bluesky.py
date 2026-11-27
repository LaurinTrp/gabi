import asyncio, json
import websockets
from confluent_kafka import Producer

URL = ("wss://jetstream2.us-east.bsky.network/subscribe"
       "?wantedCollections=app.bsky.feed.post")
producer = Producer({"bootstrap.servers": "127.0.0.1:9094"})

async def main():
    async for ws in websockets.connect(URL):   # reconnect bei Abbruch
        try:
            async for msg in ws:
                ev = json.loads(msg)
                if ev.get("kind") != "commit":
                    continue
                producer.produce("bsky.posts", key=ev["did"], value=msg)
                producer.poll(0)
        except websockets.ConnectionClosed:
            continue

asyncio.run(main())
