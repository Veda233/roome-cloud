FROM coredns/coredns:1.12.1 AS dns
FROM python:3.12-slim
RUN apt-get update && apt-get install -y --no-install-recommends openssl && rm -rf /var/lib/apt/lists/* && pip install --no-cache-dir aiohttp==3.11.18
WORKDIR /srv
COPY --from=dns /coredns /usr/local/bin/coredns
COPY server.py index.html ringtone.py ringtone-agent.sh alarm.py ./
CMD ["python","-u","server.py"]
