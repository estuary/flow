#!/usr/bin/env bash
# Stable keys become part of stamped actions' cache keys. Release builds embed this version.
echo "STABLE_FLOW_VERSION $(git describe --dirty --tags)"
# Volatile keys don't invalidate cached actions.
echo "BUILD_DATE $(date +%F-%T-%Z)"
