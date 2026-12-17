#!/bin/zsh

cd "$(dirname "$0")"

mkdir -p logs

LOG="logs/clock_$(date +%Y%m%d_%H%M%S).log"

echo "Début du contrôle des horloges"
echo "Fichier : $LOG"

while true
do
    {
        echo "---------------------------------"
        date -u +"%Y-%m-%dT%H:%M:%SZ"
        sntp time.apple.com
    } 2>&1 | tee -a "$LOG"

    sleep 60
done
