# Local Vertex ingress trial

From the root of the `vertex-us-ingress` branch:

    docker compose -f compose.vertex.yaml up -d --build

Open http://127.0.0.1:6101, choose the built-in Vertex AI model preset, set
its location to global, and enable server-side requests. Use ordinary chat
without tools. The fresh instance has no imported credentials or chats.
Image, network, save and backups are separate from upstream RisuAI.

When POCKETRISU_VERTEX_US_INGRESS=1, server model jobs for global Google
generateContent and streamGenerateContent resolve the official hostname with
US ECS hints (central, west, east). DNS A records are cached for at most ten
minutes. The destination IP can change; TLS hostname and request URL do not.
Labels identify the DNS hints, not where Google performs inference.
All A records from all three hints are deduplicated and interleaved into a
candidate pool. The pool size follows DNS; it is not capped at three or fixed
at 26. Each request tries each eligible IP at most once, stopping on success.
Subsequent requests start after the previous request's first attempted IP.
Capacity-related 429s put only the project/IP on cooldown for ten minutes
while other candidates remain; other IPs from the same hint remain eligible.
After capacity errors exhaust the current pool, the project's IP cooldowns
reset together without resetting its rotation position. The current job
returns the last 429. A new job may try again after 5 seconds; consecutive
failed cycles double this delay up to 60 seconds. Success resets the delay.
No second account is used. A server Retry-After, quota error,
unknown 429, or started success stream is returned without trying another IP.
IP cooldowns, rotation and DNS caches reset when the process restarts.
Only candidate counts, IPs, DNS hint labels and status codes are logged.

    docker compose -f compose.vertex.yaml logs -f app

To remove this local deployment including its test data and local image:

    docker compose -f compose.vertex.yaml down -v --rmi all

To run the synthetic journal and TLS tests on Linux, from the checkout:

    docker run --rm --network none -e POCKETRISU_VERTEX_US_INGRESS=1 -e NODE_EXTRA_CA_CERTS=/tmp/cert \
      -v "$PWD/test/vertex-ingress.docker.cjs:/tmp/test.cjs:ro" --entrypoint sh pocketrisu-vertex-local:1.18.0 \
      -ec 'openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=aiplatform.googleapis.com -addext subjectAltName=DNS:aiplatform.googleapis.com -keyout /tmp/key -out /tmp/cert 2>/dev/null && node /tmp/test.cjs'
