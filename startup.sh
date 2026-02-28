#!/bin/bash
set -e

cd /root/mcp_testing
exec /root/mcp_testing/venv/bin/python telinfy_mcp_host_new.py
