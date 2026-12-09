#!/usr/bin/env bash
# Prepare a cold Ubuntu or Debian host: compiler, diagnostics tools, and a
# Python environment for the analysis scripts in .venv.
#
#   tools/bootstrap.sh
set -euo pipefail
cd "$(dirname "$0")/.."
SUDO=""
[ "$(id -u)" -ne 0 ] && SUDO="sudo"

export DEBIAN_FRONTEND=noninteractive
$SUDO apt-get update -qq
$SUDO apt-get install -y -qq g++ make python3-venv python3-pip strace tcpdump iproute2 util-linux >/dev/null

python3 -m venv .venv
.venv/bin/pip install -q --upgrade pip
.venv/bin/pip install -q -r requirements.txt

echo "compiler: $(g++ --version | head -1)"
echo "python:   $(.venv/bin/python --version), $(.venv/bin/python -c 'import pyarrow, duckdb, numpy, pandas; print("pyarrow", pyarrow.__version__, "duckdb", duckdb.__version__, "numpy", numpy.__version__, "pandas", pandas.__version__)')"
echo "ready: run ./run_all.sh"
