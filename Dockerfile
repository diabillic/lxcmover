# Build: docker build --pull --build-arg PATCHED_AT=$(date +%s) --build-arg REVISION=$(git rev-parse HEAD) -t lxcmover-agent .
# Run:   docker run -d --name lxcmover-agent --restart unless-stopped \
#     --env-file agent.env \
#     -v lxcmover-agent-data:/var/lib/lxcmover-agent \
#     -p 8765:8765 \
#     lxcmover-agent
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

RUN groupadd --system lxcmover-agent \
 && useradd --system --gid lxcmover-agent --home-dir /var/lib/lxcmover-agent --shell /usr/sbin/nologin lxcmover-agent \
 && install -d -o lxcmover-agent -g lxcmover-agent /var/lib/lxcmover-agent

WORKDIR /opt/lxcmover-agent/app
COPY requirements.txt ./
RUN pip install -r requirements.txt
COPY lxcmover_agent/ ./lxcmover_agent/
ARG REVISION=unknown
RUN echo "$REVISION" > REVISION

ENV STATE_PATH=/var/lib/lxcmover-agent/state.json
USER lxcmover-agent
VOLUME ["/var/lib/lxcmover-agent"]
EXPOSE 8765
HEALTHCHECK --interval=60s --timeout=15s --start-period=2m --retries=5 \
  CMD ["python", "-m", "lxcmover_agent.health"]
CMD ["python", "-m", "lxcmover_agent"]
