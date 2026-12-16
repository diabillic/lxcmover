# Build: docker build --pull --build-arg PATCHED_AT=$(date +%s) --build-arg REVISION=$(git rev-parse HEAD) -t lxcmover .
# Run:   docker run -d --name lxcmover --restart unless-stopped \
#     --env-file agent.env \
#     -v lxcmover-data:/var/lib/lxcmover \
#     -p 8765:8765 \
#     lxcmover
#
# agent.env holds the settings in .env.example (the deploy workflow renders it from repo variables and secrets).

FROM python:3.13-slim-trixie

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
ENV TZ=America/New_York

ARG DEBIAN_FRONTEND=noninteractive
ARG PATCHED_AT=unknown
RUN echo "Patching the base OS ($PATCHED_AT)" \
 && apt-get update \
 && apt-get -y full-upgrade \
 && apt-get install -y --no-install-recommends ca-certificates openssh-client tzdata \
 && ln -snf "/usr/share/zoneinfo/$TZ" /etc/localtime && echo "$TZ" > /etc/timezone \
 && apt-get clean && rm -rf /var/lib/apt/lists/*

RUN groupadd --system lxcmover \
 && useradd --system --gid lxcmover --home-dir /var/lib/lxcmover --shell /usr/sbin/nologin lxcmover \
 && install -d -o lxcmover -g lxcmover /var/lib/lxcmover

WORKDIR /opt/lxcmover/app
COPY requirements.txt ./
RUN pip install -r requirements.txt
COPY lxcmover/ ./lxcmover/
ARG REVISION=unknown
RUN echo "$REVISION" > REVISION

ENV STATE_PATH=/var/lib/lxcmover/state.json
USER lxcmover
VOLUME ["/var/lib/lxcmover"]
EXPOSE 8765
HEALTHCHECK --interval=60s --timeout=15s --start-period=2m --retries=5 \
  CMD ["python", "-m", "lxcmover.health"]
CMD ["python", "-m", "lxcmover"]
