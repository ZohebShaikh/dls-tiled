#!/bin/sh
# The data and policy test_integration.py puts next to this script.
exec /opa run --server --addr localhost:8181 -b /mnt/opa_data -b /mnt/authz/policy
