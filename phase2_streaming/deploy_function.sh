#!/usr/bin/env bash
# Phase 2.3 setup, run in Azure Cloud Shell (Bash).
# Creates the Linux Consumption Function App, deploys function/ and connects it to the
# streaming-sink container through an Event Grid subscription.
# Safe to rerun: steps that already exist are reused.
#
# Costs: the Function App (Consumption) and Event Grid are pay-per-use with free
# monthly grants, so they cost close to nothing while idle. The small storage
# account for the Function App costs cents.
set -euo pipefail

RG="rg-bda-cw2-streaming"        # deleted at teardown
LOC="koreacentral"
DATA_RG="rg-bda-cw2"             # existing: keep
DATA_SA="stbdacw2dahara"         # existing ADLS Gen2 account with streaming-sink
FUNC_SA="stfuncbdacw2dahara"     # storage for the Function App itself (must be globally unique)
APP="func-bda-cw2-dahara"        # Function App name (must be globally unique)
FUNCTION_NAME="validate_window"
SUB_NAME="streaming-sink-to-function"

step() { echo; echo "=== $* ==="; }

step "1/8 Register resource providers (free)"
for p in Microsoft.Web Microsoft.Storage Microsoft.EventGrid Microsoft.Insights \
         Microsoft.OperationalInsights Microsoft.EventHub Microsoft.StreamAnalytics; do
  az provider register --namespace "$p" --wait --output none
  echo "  $p: $(az provider show -n "$p" --query registrationState -o tsv)"
done

step "2/8 Resource group $RG"
az group create --name "$RG" --location "$LOC" --output none
echo "  ok"

step "3/8 Container streaming-sink in $DATA_SA"
DATA_CONN=$(az storage account show-connection-string -g "$DATA_RG" -n "$DATA_SA" -o tsv)
az storage container create --name streaming-sink --connection-string "$DATA_CONN" --output none
echo "  ok"

step "4/8 Storage account $FUNC_SA for the Function App"
if ! az storage account show -g "$RG" -n "$FUNC_SA" --output none 2>/dev/null; then
  az storage account create -g "$RG" -n "$FUNC_SA" -l "$LOC" \
    --sku Standard_LRS --kind StorageV2 --min-tls-version TLS1_2 --output none
fi
echo "  ok"

step "5/8 Function App $APP (Linux Consumption, Python 3.11, Functions v4)"
if ! az functionapp show -g "$RG" -n "$APP" --output none 2>/dev/null; then
  az functionapp create -g "$RG" -n "$APP" \
    --storage-account "$FUNC_SA" \
    --consumption-plan-location "$LOC" \
    --os-type Linux --runtime python --runtime-version 3.11 \
    --functions-version 4 --output none
fi
az functionapp show -g "$RG" -n "$APP" \
  --query "{name:name, state:state, kind:kind, sku:sku}" -o table
az functionapp config appsettings set -g "$RG" -n "$APP" \
  --settings "STREAMING_STORAGE=$DATA_CONN" --output none
echo "  STREAMING_STORAGE app setting set"

step "6/8 Deploy function code (remote build)"
rm -f function.zip
(cd function && zip -q -r ../function.zip function_app.py host.json requirements.txt)
az functionapp deployment source config-zip -g "$RG" -n "$APP" \
  --src function.zip --build-remote true --output none
echo "  deployed"

step "7/8 Wait for the blob trigger's Event Grid key (can take a few minutes)"
KEY=""
for i in $(seq 1 30); do
  curl -s -o /dev/null "https://$APP.azurewebsites.net/" || true   # wake the host
  KEY=$(az functionapp keys list -g "$RG" -n "$APP" \
        --query "systemKeys.blobs_extension" -o tsv 2>/dev/null || true)
  if [ -n "$KEY" ]; then break; fi
  echo "  waiting ($i/30)..."
  sleep 20
done
if [ -z "$KEY" ]; then
  echo "ERROR: blobs_extension key not found. Check the function is listed under the"
  echo "Function App's Overview in the portal, then rerun this script."
  exit 1
fi
echo "  key found"

step "8/8 Event Grid subscription: streaming-sink BlobCreated -> $FUNCTION_NAME"
SA_ID=$(az storage account show -g "$DATA_RG" -n "$DATA_SA" --query id -o tsv)
ENDPOINT="https://$APP.azurewebsites.net/runtime/webhooks/blobs?functionName=Host.Functions.$FUNCTION_NAME&code=$KEY"
az eventgrid event-subscription create \
  --name "$SUB_NAME" \
  --source-resource-id "$SA_ID" \
  --endpoint "$ENDPOINT" \
  --endpoint-type webhook \
  --included-event-types Microsoft.Storage.BlobCreated \
  --subject-begins-with "/blobServices/default/containers/streaming-sink/" \
  --output none
az eventgrid event-subscription show --name "$SUB_NAME" --source-resource-id "$SA_ID" \
  --query "{name:name, state:provisioningState}" -o table

echo
echo "DONE. Next: upload test_window.json to test the function (see the guide)."
