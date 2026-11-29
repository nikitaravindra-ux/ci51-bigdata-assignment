"""Task 2 input - generate 7 days of web-server access logs (Apache/Nginx combined format
plus response time in ms) for an online food-ordering service, written gzipped per day
the way a cloud log shipper drops them in object storage: raw/logs/dt=YYYY-MM-DD/access.log.gz

Injected patterns to discover:
  * daily traffic curve with lunch (12-14 h) and dinner (19-22 h) peaks, weekend lift
  * 2026-11-19 14:00-14:45  payment-gateway outage -> 503/504 burst on /api/payment
  * a bot scanning /wp-admin, /.env etc. -> 404 burst from one IP range
  * /api/search slow (p95 latency) during dinner peak
"""
import gzip, os, random
from datetime import datetime, timedelta

random.seed(5)
HERE = os.path.dirname(os.path.abspath(__file__))
ENDPOINTS = [  # path, method, weight, base latency ms
    ("/", "GET", 14, 40), ("/restaurants", "GET", 16, 60), ("/api/search", "GET", 18, 90),
    ("/api/menu", "GET", 15, 50), ("/api/cart", "POST", 9, 45), ("/api/orders", "POST", 5, 120),
    ("/api/payment", "POST", 5, 300), ("/api/track", "GET", 10, 35), ("/login", "POST", 4, 80),
    ("/static/app.js", "GET", 4, 10)]
HOUR_W = [1, 0.6, 0.4, 0.3, 0.3, 0.5, 1, 2, 3, 3.5, 4, 5, 8, 9, 6, 4, 3.5, 4, 5, 8, 10, 9, 6, 3]
AGENTS = ["Mozilla/5.0 (Linux; Android 14) Chrome/131", "Mozilla/5.0 (iPhone; iOS 18) Safari/604",
          "Mozilla/5.0 (Windows NT 10.0) Chrome/131", "FoodApp/5.2 (Android)", "FoodApp/5.2 (iOS)"]
BOT_PATHS = ["/wp-admin", "/.env", "/phpmyadmin", "/admin.php", "/.git/config", "/xmlrpc.php"]
start = datetime(2026, 11, 16)
total = 0
for day in range(7):
    d = start + timedelta(days=day)
    weekend = 1.35 if d.weekday() >= 5 else 1.0
    lines = []
    for hour in range(24):
        n = int(HOUR_W[hour] * 900 * weekend * random.uniform(0.9, 1.1))
        for _ in range(n):
            ts = d + timedelta(hours=hour, seconds=random.randint(0, 3599))
            path, method, _, base = random.choices(ENDPOINTS, weights=[e[2] for e in ENDPOINTS])[0]
            ip = f"{random.choice([49, 103, 106, 117, 152, 157])}.{random.randint(0, 255)}.{random.randint(0, 255)}.{random.randint(1, 254)}"
            status = random.choices([200, 201, 304, 400, 401, 404, 500], weights=[880, 30, 40, 12, 10, 18, 3])[0]
            if method == "POST" and status == 304: status = 201
            if method == "GET" and status == 201: status = 200
            lat = base * random.lognormvariate(0, 0.35)
            if path == "/api/search" and 19 <= hour <= 21: lat *= 2.6             # dinner slowdown
            if day == 3 and path == "/api/payment" and hour == 14 and ts.minute < 45:
                status = random.choices([503, 504, 200], weights=[55, 30, 15])[0]
                lat = random.uniform(5000, 30000) if status == 504 else lat
            size = 0 if status in (304, 204) else int(random.uniform(300, 9000))
            ua = random.choice(AGENTS)
            lines.append((ts, f'{ip} - - [{ts:%d/%b/%Y:%H:%M:%S} +0530] "{method} {path} HTTP/1.1" '
                              f'{status} {size} "-" "{ua}" {int(lat)}'))
    if day == 5:                                                              # bot scan at 02:00-02:20
        for k in range(2500):
            ts = d + timedelta(hours=2, seconds=random.randint(0, 1200))
            lines.append((ts, f'185.220.101.{random.randint(1, 30)} - - [{ts:%d/%b/%Y:%H:%M:%S} +0530] '
                              f'"GET {random.choice(BOT_PATHS)} HTTP/1.1" 404 162 "-" "python-requests/2.31" 3'))
    lines.sort()
    out = os.path.join(HERE, "raw", "logs", f"dt={d:%Y-%m-%d}")
    os.makedirs(out, exist_ok=True)
    with gzip.open(os.path.join(out, "access.log.gz"), "wt") as f:
        f.write("\n".join(l for _, l in lines) + "\n")
    total += len(lines)
    print(f"dt={d:%Y-%m-%d}  {len(lines):>7,} lines")
print(f"total {total:,} log lines")
