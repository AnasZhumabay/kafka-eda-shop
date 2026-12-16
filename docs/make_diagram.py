"""Generates docs/architecture.svg and architecture.jpg (needs rsvg-convert + ImageMagick). Run inside docs/."""
import subprocess, html, tempfile, os

W, H = 2140, 1230
GREEN, PURPLE, ORANGE, GREY = "#1E7B34", "#5B3A9E", "#C0561C", "#444444"
out = []
add = out.append
esc = html.escape


def text(x, y, s, size=15, weight="normal", color="#222", anchor="start", style=""):
    add(f'<text x="{x}" y="{y}" font-size="{size}" font-weight="{weight}" fill="{color}" '
        f'text-anchor="{anchor}" {style}>{esc(s)}</text>')


def lines(x, y, rows, size=14, color="#222", anchor="start", lh=None, weight="normal"):
    lh = lh or size + 5
    for i, r in enumerate(rows):
        if isinstance(r, tuple):
            text(x, y + i * lh, r[0], size, r[1], color, anchor)
        else:
            text(x, y + i * lh, r, size, weight, color, anchor)


def box(x, y, w, h, fill, stroke, sw=2.5, r=16):
    add(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="{r}" fill="{fill}" stroke="{stroke}" stroke-width="{sw}"/>')


def service(x, y, w, h, name, port, bullets, roles):
    box(x, y, w, h, "#E8F1FC", "#1F5FAD")
    text(x + w / 2, y + 34, name, 22, "bold", "#10305A", "middle")
    text(x + w / 2, y + 58, f"Python · FastAPI · port {port}", 13, "normal", "#555", "middle")
    lines(x + 18, y + 88, bullets, 14)
    cx = x + w / 2
    yy = y + h - 18
    if roles == 2:
        text(cx - 8, yy, "PRODUCER", 14, "bold", GREEN, "end")
        text(cx, yy, "+", 14, "bold", "#222", "middle")
        text(cx + 8, yy, "CONSUMER", 14, "bold", "#B03A2E", "start")
    else:
        text(cx, yy, "CONSUMER", 14, "bold", "#B03A2E", "middle")


def cylinder(cx, y, w, h, title, sub, tables, fill="#EDEDED"):
    rx, ry = w / 2, 14
    add(f'<path d="M{cx-rx},{y+ry} L{cx-rx},{y+h-ry} A{rx},{ry} 0 0 0 {cx+rx},{y+h-ry} '
        f'L{cx+rx},{y+ry}" fill="{fill}" stroke="{GREY}" stroke-width="2"/>')
    add(f'<ellipse cx="{cx}" cy="{y+ry}" rx="{rx}" ry="{ry}" fill="{fill}" stroke="{GREY}" stroke-width="2"/>')
    text(cx, y + 50, title, 16, "bold", "#222", "middle")
    text(cx, y + 70, sub, 13, "normal", "#333", "middle")
    lines(cx, y + 90, tables, 11, "#555", "middle", 14)


def path(d, color, dashed=False, width=3, both=False):
    dash = 'stroke-dasharray="10,7"' if dashed else ""
    mk = color.strip("#")
    start = f'marker-start="url(#s{mk})"' if both else ""
    add(f'<path d="{d}" fill="none" stroke="{color}" stroke-width="{width}" {dash} '
        f'marker-end="url(#a{mk})" {start} stroke-linejoin="round"/>')


def label(x, y, rows, color, size=14, anchor="start"):
    """rows: first row bold."""
    lh = size + 4
    widths = [len(r) * size * 0.56 for r in rows]
    w = max(widths) + 12
    bx = x - 6 if anchor == "start" else (x - w / 2 if anchor == "middle" else x - w + 6)
    add(f'<rect x="{bx}" y="{y - size - 2}" width="{w}" height="{lh * len(rows) + 4}" rx="4" fill="white" opacity="0.92"/>')
    for i, r in enumerate(rows):
        text(x, y + i * lh, r, size, "bold" if i == 0 else "normal", color, anchor)


# ------------------------------------------------------------------ document
add(f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" viewBox="0 0 {W} {H}" '
    f'font-family="DejaVu Sans, Helvetica, Arial, sans-serif">')
add("<defs>")
for c in (GREEN, PURPLE, ORANGE, GREY, "#B03A2E", "#0B7285"):
    m = c.strip("#")
    add(f'<marker id="a{m}" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="5" markerHeight="5" orient="auto">'
        f'<path d="M0,0 L10,5 L0,10 z" fill="{c}"/></marker>')
    add(f'<marker id="s{m}" viewBox="0 0 10 10" refX="1" refY="5" markerWidth="5" markerHeight="5" orient="auto">'
        f'<path d="M10,0 L0,5 L10,10 z" fill="{c}"/></marker>')
add("</defs>")
add(f'<rect width="{W}" height="{H}" fill="white"/>')

TEAL, RED = "#0B7285", "#B03A2E"
text(W / 2, 52, "E-Shop Order Processing — Event-Driven Architecture with Apache Kafka", 32, "bold", "#111", "middle")
text(W / 2, 84, "4 microservices · database-per-service · Kafka cluster (3 brokers, RF=3) · transactional outbox · "
     "6 Avro events · replicated + partitioned storage", 16, "normal", "#555", "middle")

# legend
box(20, 115, 430, 250, "#FAFAFA", "#999", 1.5, 8)
text(40, 143, "Legend", 16, "bold")
path("M40,170 H110", "#333"); text(125, 175, "publish event (via outbox relay)", 14)
path("M40,200 H110", "#333", dashed=True); text(125, 205, "consume event (consumer group)", 14)
path("M45,230 H105", GREY, both=True); text(125, 235, "service <-> its own database (SQL)", 14)
path("M40,260 H110", TEAL, width=3); text(125, 265, "WAL streaming replication (async)", 14)
path("M40,290 H110", TEAL, dashed=True); text(125, 295, "read-only queries (replica)", 14)
lines(40, 325, ["Producers (3): Order, Inventory, Payment",
                "Consumers (4): Order, Inventory, Payment, Notification"], 13, "#333")

# --------------------------------------------------------------------- kafka
KX, KY, KW, KH = 700, 250, 480, 600
box(KX, KY, KW, KH, "#FFF7E6", "#231F20", 3.5, 20)
text(KX + KW / 2, KY + 38, "Apache Kafka cluster", 26, "bold", "#111", "middle")
text(KX + KW / 2, KY + 62, "KRaft (Raft consensus) · replication factor 3 · min.insync.replicas=2", 13, "normal", "#555", "middle")
for i, bx in enumerate((740, 880, 1020)):
    box(bx, KY + 78, 120, 44, "#FFFFFF", "#231F20", 2, 8)
    text(bx + 60, KY + 105, f"broker {i + 1}", 14, "bold", "#222", "middle")
TOPICS = [("orders", 395, "#D9F2DF", GREEN, "OrderCreated"),
          ("inventory", 505, "#E5DDF7", PURPLE, "StockReserved · StockRejected · StockReleased"),
          ("payments", 615, "#FCE3D5", ORANGE, "PaymentCompleted · PaymentFailed")]
for name, ty, fill, col, evs in TOPICS:
    box(740, ty, 400, 90, fill, col, 2.5, 8)
    text(940, ty + 30, f"topic: {name}", 19, "bold", col, "middle")
    text(940, ty + 52, evs, 12, "normal", "#333", "middle")
    text(940, ty + 72, "3 partitions x 3 replicas · key = order_id · Avro", 11, "normal", "#666", "middle")
box(740, 725, 400, 80, "#F3E3E1", RED, 2.5, 8)
text(940, 753, "topic: dead-letters", 17, "bold", RED, "middle")
text(940, 775, "poison messages after 3 failed attempts", 12, "normal", "#333", "middle")
text(940, 793, "(every consumer writes here, error kept in headers)", 11, "normal", "#666", "middle")

# ------------------------------------------------------------------ services
service(260, 400, 300, 320, "Order Service", 8001,
        ["• REST API: POST /orders", "• Owns the order lifecycle:", "   PENDING → STOCK_RESERVED", "   → CONFIRMED / CANCELLED",
         "• Idempotency-Key for retries", "• Outbox relay publishes events"], 2)
service(1560, 175, 320, 270, "Inventory Service", 8002,
        ["• Product catalog & stock", "• Reserves stock (row lock)", "• Releases stock if payment", "   fails (compensation)",
         "• Reads served by the replica"], 2)
service(1560, 760, 320, 240, "Payment Service", 8003,
        ["• Customer wallets", "• Charges the customer after", "   stock is reserved",
         "• Debit + event = 1 transaction"], 2)
service(780, 1010, 320, 190, "Notification Service", 8004,
        ["• E-mail / SMS notification", "   for every order event", "• Mongo aggregation /stats"], 1)

# client
box(20, 515, 180, 90, "#F2F2F2", "#555", 2, 14)
text(110, 552, "Client", 20, "bold", "#222", "middle")
text(110, 578, "browser · Swagger · curl", 12, "normal", "#555", "middle")
path("M200,560 H256", GREY)
text(228, 548, "HTTP", 12, "bold", "#555", "middle")

# databases (own DB per service)
cylinder(410, 790, 230, 150, "order_db", "PostgreSQL · :5436", ["orders: HASH-partitioned", "p0 · p1 · p2 · p3", "outbox · processed_events"])
path("M410,724 V786", GREY, both=True)
cylinder(2030, 200, 190, 150, "inventory_db", "PostgreSQL PRIMARY :5434", ["products, reservations", "outbox · processed_events", "takes all writes"])
path("M1884,290 H1931", GREY, both=True)
cylinder(2030, 420, 190, 125, "inventory_db replica", "PostgreSQL STANDBY :5437", ["hot standby, read-only", "async WAL streaming"], "#DDF1F4")
path("M2030,356 V418", TEAL, width=3)
text(2042, 392, "WAL", 12, "bold", TEAL)
path("M1884,410 H1931", TEAL, dashed=True)
cylinder(2030, 820, 190, 125, "payment_db", "PostgreSQL · :5435", ["wallets, payments", "outbox · processed_events"])
path("M1884,880 H1931", GREY, both=True)
cylinder(1270, 1040, 200, 120, "notification_db", "MongoDB · :27017", ["notifications", "unique index event_id"], "#E3F2E1")
path("M1104,1100 H1168", GREY, both=True)

# ------------------------------------------------------------- event flows
# left side (Order Service)
path("M560,440 H736", GREEN)
label(575, 423, ["① publish", "OrderCreated"], GREEN, 13)
path("M740,550 H564", PURPLE, dashed=True)
label(575, 500, ["⑥ consume", "StockReserved", "StockRejected"], PURPLE, 12)
path("M740,660 H564", ORANGE, dashed=True)
label(575, 610, ["⑥ consume", "PaymentCompleted", "PaymentFailed"], ORANGE, 12)

# right side (Inventory / Payment)
path("M1140,440 H1230 V205 H1556", GREEN, dashed=True)
label(1245, 195, ["② consume: OrderCreated"], GREEN, 14)
path("M1560,330 H1320 V550 H1144", PURPLE)
label(1335, 245, ["③ publish:", "StockReserved", "StockRejected", "StockReleased"], PURPLE, 13)
path("M1140,640 H1410 V420 H1556", ORANGE, dashed=True)
label(1425, 485, ["⑥ consume: PaymentCompleted / Failed", "→ commit or release reserved stock"], ORANGE, 13)
path("M1140,575 H1230 V810 H1556", PURPLE, dashed=True)
label(1335, 798, ["④ consume: StockReserved"], PURPLE, 14)
path("M1560,930 H1320 V685 H1144", ORANGE)
label(1335, 955, ["⑤ publish:", "PaymentCompleted", "PaymentFailed"], ORANGE, 13)

# bottom (Notification consumes all 3 topics)
for x, col in ((870, GREEN), (940, PURPLE), (1010, ORANGE)):
    path(f"M{x},850 V1006", col, dashed=True)
label(1030, 900, ["consume ALL events", "from orders, inventory, payments"], "#333", 13)

# flow description
box(20, 960, 700, 250, "#FBFBFB", "#BBB", 1.5, 8)
lines(40, 988, [("Event flow (choreography saga)", "bold"),
                "① Order Service saves order (PENDING) + outbox row in ONE transaction",
                "② Inventory reserves stock → ③ publishes StockReserved (or StockRejected)",
                "④ Payment charges the wallet → ⑤ publishes PaymentCompleted / PaymentFailed",
                "⑥ Order Service sets status CONFIRMED / CANCELLED",
                "⑥ Compensation: PaymentFailed → Inventory releases stock (StockReleased)",
                "Every service publishes through its outbox table (atomic with its DB change);",
                "every consumer is idempotent (processed_events / unique event_id) and commits",
                "its Kafka offset only after the DB transaction succeeded."], 13, "#222", lh=24)

# mechanisms
box(1560, 1030, 560, 175, "#FBFBFB", "#BBB", 1.5, 8)
lines(1580, 1058, [("Reliability & distributed-systems mechanisms", "bold"),
                   "• Kafka: RF=3, min ISR=2, acks=all, idempotent producer",
                   "• 1 broker down → leaders move, nothing stops; Raft needs 2 of 3",
                   "• Kafka down → orders still accepted, outbox buffers events",
                   "• DB / service down → consumer retries the same offset",
                   "• Poison message → dead-letters topic, pipeline continues",
                   "• Replica reads are eventually consistent (?consistent=true → primary)"], 13, "#222", lh=22)

add("</svg>")
open("architecture.svg", "w").write("\n".join(out))
import shutil
if shutil.which("rsvg-convert") and shutil.which("convert"):
    png = os.path.join(tempfile.mkdtemp(), "architecture.png")
    subprocess.run(["rsvg-convert", "-z", "1.3", "-o", png, "architecture.svg"], check=True)
    subprocess.run(["convert", png, "-background", "white", "-flatten", "-quality", "95", "architecture.jpg"], check=True)
else:  # macOS fallback: headless Chrome renders the SVG, sips converts PNG -> JPEG
    chrome = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
    png = os.path.join(tempfile.mkdtemp(), "architecture.png")
    subprocess.run([chrome, "--headless", "--disable-gpu", "--hide-scrollbars", f"--window-size={W},{H}",
                    "--force-device-scale-factor=1.3", f"--screenshot={png}", "file://" + os.path.abspath("architecture.svg")],
                   check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    subprocess.run(["sips", "-s", "format", "jpeg", "-s", "formatOptions", "92", png, "--out", "architecture.jpg"],
                   check=True, stdout=subprocess.DEVNULL)
print("ok")
