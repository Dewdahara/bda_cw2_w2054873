#!/usr/bin/env bash
# Phase 2 teardown, run in Azure Cloud Shell (Bash) AFTER screenshots and the video clip.
# Removes everything Phase 2 created; keeps rg-bda-cw2 and the stbdacw2dahara data
# (including the streaming-sink output files, which are your evidence).
set -uo pipefail

RG="rg-bda-cw2-streaming"
DATA_RG="rg-bda-cw2"
DATA_SA="stbdacw2dahara"
SUB_NAME="streaming-sink-to-function"

SA_ID=$(az storage account show -g "$DATA_RG" -n "$DATA_SA" --query id -o tsv)

echo "=== Stop the Stream Analytics job (if still running) ==="
for job in $(az resource list -g "$RG" --resource-type Microsoft.StreamAnalytics/streamingjobs --query "[].name" -o tsv); do
  az resource invoke-action --action stop -g "$RG" -n "$job" \
    --resource-type Microsoft.StreamAnalytics/streamingjobs --output none && echo "  stopped $job"
done

echo "=== Delete the Event Grid subscription on $DATA_SA ==="
az eventgrid event-subscription delete --name "$SUB_NAME" --source-resource-id "$SA_ID" \
  && echo "  deleted" || echo "  (not found)"

echo "=== Delete the Event Grid system topic left in $DATA_RG ==="
for t in $(az eventgrid system-topic list -g "$DATA_RG" --query "[].name" -o tsv); do
  az eventgrid system-topic delete -g "$DATA_RG" -n "$t" --yes && echo "  deleted $t"
done

echo "=== Delete resource group $RG (Event Hubs, Stream Analytics, Function App, App Insights) ==="
az group delete --name "$RG" --yes --no-wait && echo "  deletion started (takes a few minutes)"

echo
echo "Check in a few minutes: Confirm the targeted streaming resource groups have been deleted and retained resources remain available."
