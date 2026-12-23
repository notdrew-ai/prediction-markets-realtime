"""A stand-in for the market channel: every connection gets frames at a steady average rate,
each in its own write (its own TLS record, as the real server sends them), some in bursts."""
import asyncio, random, ssl, sys, hashlib, base64
import uvloop
PORT, FPS = int(sys.argv[1]), float(sys.argv[2])  # frames a second per connection
random.seed(7)
def frame(payload, op=1):
    n = len(payload)
    head = bytes([0x80 | op]) + (bytes([n]) if n < 126 else b"\x7e" + n.to_bytes(2, "big") if n < 65536 else b"\x7f" + n.to_bytes(8, "big"))
    return head + payload
def body(n):
    base = b'{"market":"0x' + bytes(random.choices(b"0123456789abcdef", k=64)) + b'","price_changes":[{"asset_id":"' + bytes(random.choices(b"0123456789", k=77)) + b'","price":"0.%d","size":"%d","side":"BUY"}],"pad":"' % (random.randint(10, 99), random.randint(1, 99999))
    return base + bytes(random.choices(b"0123456789abcdef", k=max(0, n - len(base) - 2))) + b'"}'
FRAMES = [frame(body(int(random.choice([420, 640, 700, 760, 760, 800, 1100])))) for _ in range(500)]
print("mean payload", sum(map(len, FRAMES)) / len(FRAMES), flush=True)
class Conn(asyncio.Protocol):
    def connection_made(self, t):
        self.t, self.buf, self.task = t, b"", None
    def data_received(self, data):
        if self.task is None:
            self.buf += data
            if b"\r\n\r\n" in self.buf:
                key = [l.split(b":", 1)[1].strip() for l in self.buf.split(b"\r\n") if l.lower().startswith(b"sec-websocket-key")][0]
                accept = base64.b64encode(hashlib.sha1(key + b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest())
                self.t.write(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + accept + b"\r\n\r\n")
                self.task = asyncio.create_task(self.feed())
        elif len(data) < 40:
            self.t.write(frame(b"PONG"))
    def connection_lost(self, exc):
        if self.task: self.task.cancel()
    async def feed(self):
        await asyncio.sleep(0.5)
        r = random.Random(id(self))
        while True:
            burst = r.choice([1, 1, 1, 1, 2, 3, 5])  # mean 2
            for _ in range(burst):
                self.t.write(r.choice(FRAMES))
            await asyncio.sleep(r.expovariate(FPS / 2))
async def main():
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER); ctx.load_cert_chain("/tmp/bench/cert.pem", "/tmp/bench/key.pem")
    s = await asyncio.get_running_loop().create_server(Conn, "127.0.0.1", PORT, ssl=ctx)
    await s.serve_forever()
uvloop.run(main())
