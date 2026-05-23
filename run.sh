#!/usr/bin/env bash
set -euo pipefail

echo "==> Building and starting JsonDB cluster with Docker Compose..."
docker compose down --remove-orphans
docker compose up --build -d

echo ""
echo "==> JsonDB cluster is starting up."
echo "    Node 1 : TCP localhost:5001 | HTTP http://localhost:8081"
echo "    Node 2 : TCP localhost:5002 | HTTP http://localhost:8082"
echo "    Node 3 : TCP localhost:5003 | HTTP http://localhost:8083"
echo ""
echo "Metrics are available at /metrics on any node."
echo "Example: curl http://localhost:8081/metrics"
echo ""
echo "Useful commands:"
echo "  docker compose logs -f      # follow logs"
echo "  docker compose stop         # stop the server"
echo "  docker compose down         # stop and remove container"
echo "  docker compose down -v      # also remove data volume"
