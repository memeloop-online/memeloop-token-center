#!/bin/bash
set -eu
d=$(cd -- "$(dirname -- "$0")" && pwd)
[[ $# == 2 || $# == 3 || $# == 4 ]]
case "${3:-window}" in window|single-get|canary) ;; *) exit 2;; esac
python3 "$d/verify-receipt.py" "${3:-window}" "$1" "$2" "${4:-}"
