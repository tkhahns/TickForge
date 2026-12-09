# TickForge in a container: the same bootstrap and one-command run as on a bare host.
#
#   docker build -t tickforge .
#   docker run --rm --cap-add NET_ADMIN --cap-add NET_RAW --cap-add SYS_PTRACE \
#              -v "$PWD/results:/tickforge/results" tickforge
#
#   NET_ADMIN    SO_RCVBUFFORCE (64 MiB socket buffer regardless of rmem_max)
#   NET_RAW      tcpdump
#   SYS_PTRACE   strace -p
#
# The feed runs over multicast on the container's own loopback interface, so
# no host networking is needed. Build with -march=native happens at image
# build time: build the image on the machine that will run it.
FROM ubuntu:24.04

ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update -qq && \
    apt-get install -y -qq g++ make python3-venv python3-pip strace tcpdump iproute2 util-linux && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /tickforge
COPY requirements.txt .
RUN python3 -m venv .venv && .venv/bin/pip install -q -r requirements.txt

COPY . .
RUN make -j"$(nproc)"

# QUICK=1 for a few-minute pass; unset it for full-length runs.
ENV QUICK=1
CMD ["./run_all.sh"]
