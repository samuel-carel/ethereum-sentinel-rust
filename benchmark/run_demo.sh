#!/bin/zsh

set -e

cd "$(dirname "$0")"

source .venv/bin/activate

mkdir -p logs

DATE=$(date +%Y%m%d_%H%M%S)

echo "======================================"
echo " ETHEREUM SENTINEL - BENCHMARK"
echo " Réda SOUIDI"
echo " MacBook Pro M2"
echo "======================================"

echo ""
echo "Architecture : $(uname -m)"
echo "Python : $(python --version)"
echo "Date : $(date)"
echo ""

echo "Lancement de la simulation..."

set -o pipefail

python src/reda.py demo --n 100000 \
  | tee "logs/demo_${DATE}.log"

echo ""
echo "Simulation terminée."

GRAPH_DETECTION=$(find results/SIMULATION/detection \
  -name 'benchmark.png' | sort | tail -1)

GRAPH_FULL=$(find results/SIMULATION/corps \
  -name 'benchmark.png' | sort | tail -1)

echo "Ouverture des graphiques..."

open "$GRAPH_DETECTION"
open "$GRAPH_FULL"

echo ""
echo "Résultats disponibles dans results/"
echo "Logs disponibles dans logs/"
echo ""
echo "Benchmark terminé avec succès."
