# Blinkut Flash Sale — k6 Load Test Results

| Timestamp (UTC) | Target | Profile | Stock | Users | VUs | Duration | Catalog p95 (ms) | 200 OK | 409 Conflict | 429 Shed | 5xx / Network Errors | Confirmed Orders | Final Stock | Oversell Count | Notes |
| :--- | :--- | :--- | ---: | ---: | ---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| 2026-12-24T14:21:05Z | `https://blinkut-flash-sale-9opw.onrender.com` | small | 50 | 100 | 25 | 15s | 472.21 | 308 | 5 | 0 | 2 | 50 | 0 | 0 | `oversell_count=0`, `reserve no 5xx=100%`, `checkout no 5xx=100%`; `catalog_read_duration` p95 reflects public WAN RTT to Render + 2 TCP dial timeouts to Render edge (`216.24.57.16/18:443`) |
