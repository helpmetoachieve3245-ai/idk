#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"
python_bin="${PYTHON:-.venv/bin/python}"
failures=()
export PATH="$PWD/.venv/bin:$PWD/node_modules/.bin:$PATH"

for test_file in test_*.py; do
	printf '\n==> %s\n' "$test_file"
	if ! "$python_bin" "$test_file"; then
		failures+=("$test_file")
	fi
done

printf '\n==> pip check\n'
if ! "$python_bin" -m pip check; then
	failures+=("pip check")
fi

if ((${#failures[@]})); then
	printf '\nFailed checks:\n'
	printf ' - %s\n' "${failures[@]}"
	exit 1
fi

printf '\nAll offline tests and dependency checks passed.\n'