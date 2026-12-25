#!/usr/bin/env sh
# DeltaFlow CLI end-to-end example (runnable). Usage: sh examples/quickstart.sh [DIR]
# Requires the package installed in the project venv (.venv/bin/deltaflow).
set -eu
DF=${DELTAFLOW:-.venv/bin/deltaflow}
DIR=${1:-demo}

$DF generate "$DIR" --scale 2000 --tables 6 --seed 7          # config + SQL + version-1 sources
$DF validate --project "$DIR"
$DF plan --project "$DIR"
$DF run --project "$DIR" --mode full                          # ingest snapshot 1 + full baseline
$DF generate "$DIR" --scale 2000 --tables 6 --seed 7 --increment 0.01   # 1% I/U/D in the sources
$DF ingest --project "$DIR"                                   # CDC -> snapshot 2
$DF explain summary --project "$DIR"                          # preview of the refresh (no writes)
$DF run --project "$DIR" --mode incremental --no-ingest --verify   # incremental refresh + verify
$DF inspect pipelines --project "$DIR"
$DF inspect --project "$DIR" --verify --verify-index --verify-results
