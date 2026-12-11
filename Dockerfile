FROM python:3.12-bookworm

ARG BUILDX_QEMU_ENV

WORKDIR /usr/src/app

COPY ./requirements.txt ./
COPY ./run.py ./

ENV CRYPTOGRAPHY_DONT_BUILD_RUST=1
# glibc creates a malloc arena per thread, and the miner runs many threads (watch loop,
# HLS playback, websockets, chat, rewards). Capping the arenas stops the slow memory
# growth caused by fragmentation.
ENV MALLOC_ARENA_MAX=2
# Print logs right away instead of buffering them
ENV PYTHONUNBUFFERED=1

RUN pip install --upgrade pip

RUN apt-get update
RUN apt-get upgrade -y
RUN DEBIAN_FRONTEND=noninteractive apt-get install -qq -y --fix-missing --no-install-recommends \
    gcc \
    libffi-dev \
    rustc \
    zlib1g-dev \
    libjpeg-dev \
    libssl-dev \
    libblas-dev \
    liblapack-dev \
    make \
    cmake \    
    automake \
    ninja-build \
    g++ \
    subversion \
    python3-dev \
  && if [ "${BUILDX_QEMU_ENV}" = "true" ] && [ "$(getconf LONG_BIT)" = "32" ]; then \
        pip install -U cryptography==3.3.2; \
     fi \
  && pip install -r requirements.txt \
  && pip cache purge \
  && apt-get remove -y gcc rustc \
  && apt-get autoremove -y \
  && apt-get autoclean -y \
  && apt-get clean -y \
  && rm -rf /var/lib/apt/lists/* \
  && rm -rf /usr/share/doc/*

ADD ./TwitchChannelPointsMiner ./TwitchChannelPointsMiner

# Run as an unprivileged user. The miner writes cookies/, streaks/, logs/ and analytics/
# into the working directory, so that user owns it. A volume mounted on one of these
# folders must be writable by uid 1000.
RUN useradd --uid 1000 --no-create-home --shell /usr/sbin/nologin miner \
  && mkdir -p cookies streaks logs analytics \
  && chown -R miner:miner /usr/src/app
USER miner

ENTRYPOINT [ "python", "run.py" ]
