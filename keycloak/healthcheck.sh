#!/usr/bin/env bash
# The Keycloak image ships neither curl nor wget; this uses bash's /dev/tcp
# to hit the management health endpoint directly.
exec 3<>/dev/tcp/127.0.0.1/9000
printf 'GET /health/ready HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n' >&3
cat <&3 | grep -q '"status": "UP"'
