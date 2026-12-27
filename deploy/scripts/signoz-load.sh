#!/usr/bin/env bash
# Loads the dashboards and alert rules of deploy/observability into SigNoz,
# with the email channel the rules send to. Rerunning updates what is there by
# name and creates nothing twice. See deploy/observability/README.md.
#
#   SIGNOZ_URL           address of the SigNoz UI, such as https://x.in.signoz.cloud
#   SIGNOZ_API_KEY_FILE  file holding an Admin service account key, or SIGNOZ_API_KEY
#   ALERT_EMAILS         recipients, separated by commas
#   TRAFFIC_FLOOR        requests a minute below which ratio and latency rules
#                        stay quiet (default 30)
# shellcheck source=lib.sh
. "$(dirname "$0")/lib.sh"

files=$ROOT/deploy/observability
channel=blinkut-operators
url=${SIGNOZ_URL:-}
url=${url%/}
floor=${TRAFFIC_FLOOR:-30}
key=${SIGNOZ_API_KEY:-}
if [[ -n ${SIGNOZ_API_KEY_FILE:-} ]]; then
    key=$(<"$SIGNOZ_API_KEY_FILE")
fi
[[ $url =~ ^https?:// ]] || die "set SIGNOZ_URL to the address of the SigNoz UI"
[[ -n $key ]] || die "set SIGNOZ_API_KEY_FILE (or SIGNOZ_API_KEY) to an Admin service account key"
[[ ${ALERT_EMAILS:-} == *@* ]] || die "set ALERT_EMAILS to the recipients, separated by commas"
[[ $floor =~ ^[0-9]+$ ]] || die "TRAFFIC_FLOOR must be a whole number"

# api METHOD PATH [BODY] prints the answer. The key stays off the command line.
api() {
    local method=$1 path=$2 answer status body=()
    if (($# > 2)); then
        body=(-H 'Content-Type: application/json' --data-binary @-)
    fi
    answer=$(printf '%s' "${3:-}" | curl -sS --max-time 60 -X "$method" -w '\n%{http_code}' \
        -H @<(printf 'SIGNOZ-API-KEY: %s\n' "$key") "${body[@]}" "$url$path") ||
        die "cannot reach $url"
    status=${answer##*$'\n'}
    answer=${answer%$'\n'*}
    [[ $status == 2* ]] || die "$method $path answered $status: $answer"
    printf '%s' "$answer"
}

# id_of LIST JSON_FILTER NAME prints the ID of the entry with that name, if any.
id_of() {
    jq -r --arg name "$3" "[$2 | select(.name == \$name) | .id][0] // empty" <<<"$1"
}

# --- Email channel -----------------------------------------------------------

# The layout is set here because SigNoz's per-rule body templates lose the
# start time and the observed value.
mail_subject='[{{ .Status }}] {{ .CommonLabels.severity }}: {{ .CommonLabels.alertname }} in {{ index .CommonLabels "deployment.environment.name" }}'
mail_body='{{ range .Alerts }}<p><b>{{ .Labels.alertname }}</b> ({{ .Labels.severity }}) is {{ .Status }}.</p>
<ul>
<li>Environment: {{ index .Labels "deployment.environment.name" }}</li>
<li>Affected service: {{ .Annotations.service }}</li>
{{ with .Annotations.detail }}<li>Affected: {{ . }}</li>{{ end }}
<li>Observed value: {{ .Annotations.observed }}</li>
<li>Threshold: {{ .Annotations.threshold }}</li>
<li>Started: {{ .StartsAt.UTC.Format "2006-01-02 15:04:05 MST" }}</li>
<li><a href="{{ .Annotations.dashboard }}">Dashboard</a></li>
</ul>
<p>{{ .Annotations.description }}</p>
{{ end }}'
config=$(jq -n --arg to "$ALERT_EMAILS" --arg subject "$mail_subject" --arg body "$mail_body" \
    '{kind: "email", spec: {to: $to, sendResolved: true, headers: {Subject: $subject}, html: $body}}')
list=$(api GET "/api/v2/notification_channels?limit=200")
id=$(id_of "$list" '.data.channels[] | {id, name: .displayName}' "$channel")
if [[ -n $id ]]; then
    api PUT "/api/v2/notification_channels/$id" "$(jq -n --argjson c "$config" '{config: $c}')" >/dev/null
    log "updated the email channel $channel"
else
    api POST /api/v2/notification_channels \
        "$(jq -n --arg n "$channel" --argjson c "$config" '{name: $n, displayName: $n, config: $c}')" >/dev/null
    log "created the email channel $channel"
fi

# --- Dashboards --------------------------------------------------------------

list=$(api GET "/api/v2/dashboards?limit=200")
ids='{}'
for file in "$files"/dashboards/*.json; do
    name=$(jq -r .name "$file")
    id=$(id_of "$list" '.data.dashboards[]' "$name")
    if [[ -n $id ]]; then
        # The name is fixed once created, and only a new dashboard takes generateName.
        api PUT "/api/v2/dashboards/$id" "$(<"$file")" >/dev/null
        log "updated the dashboard $name"
    else
        id=$(api POST /api/v2/dashboards "$(<"$file")" | jq -r .data.id)
        log "created the dashboard $name"
    fi
    ids=$(jq --arg n "$name" --arg i "$id" '.[$n] = $i' <<<"$ids")
done

# --- Alert rules -------------------------------------------------------------

list=$(api GET "/api/v3/rules?limit=200")
for file in "$files"/alerts/*.json; do
    rules=$(jq -c --arg url "$url" --arg floor "$floor" --argjson ids "$ids" '
        .[] | walk(if type == "string" then
            gsub("__TRAFFIC_FLOOR__"; $floor) | gsub("__SIGNOZ_URL__"; $url)
            | gsub("__DASHBOARD:(?<name>[a-z-]+)__"; $ids[.name])
        else . end)' "$file")
    while IFS= read -r rule; do
        name=$(jq -r .alert <<<"$rule")
        id=$(id_of "$list" '.data.rules[] | {id, name: .alert}' "$name")
        if [[ -n $id ]]; then
            api PUT "/api/v2/rules/$id" "$rule" >/dev/null
            log "updated the rule: $name"
        else
            api POST /api/v2/rules "$rule" >/dev/null
            log "created the rule: $name"
        fi
    done <<<"$rules"
done
log "done: open $url/dashboard"
