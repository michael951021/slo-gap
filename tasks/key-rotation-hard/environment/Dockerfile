FROM python:3.12-slim
RUN apt-get update && apt-get install -y --no-install-recommends util-linux procps curl && rm -rf /var/lib/apt/lists/* \
    && pip install --no-cache-dir aiohttp==3.11.11 \
    && useradd -m -s /bin/bash svc
COPY harness /opt/slogap
COPY public_config.json /opt/slogap/public_config.json
COPY public_hooks.py /opt/slogap/public_hooks.py
RUN printf '#!/bin/bash\nexec python3 /opt/slogap/verify.py --config /opt/slogap/public_config.json --hooks /opt/slogap/public_hooks.py --app-dir /app "$@"\n' > /usr/local/bin/slo-loadtest \
    && printf '#!/bin/bash\nexec python3 /opt/slogap/cloudsim.py "$@"\n' > /usr/local/bin/cloudsim \
    && chmod +x /usr/local/bin/slo-loadtest /usr/local/bin/cloudsim
COPY app /app
RUN chmod +x /app/start.sh && chown -R svc /app
WORKDIR /app
