# SigNoz: dashboards, alerts and investigation

## Load the dashboards and alerts

In SigNoz, under **Settings → Service Accounts**, create a service account with
the role **signoz-admin** and add a key. Save the key to a file that only you
can read, outside the repository. Then, with `curl` and `jq` installed:

```sh
SIGNOZ_URL=https://<your-instance>.<region>.signoz.cloud \
SIGNOZ_API_KEY_FILE=~/signoz-admin.key \
ALERT_EMAILS=you@example.com \
make signoz-load
```

This creates the email channel `blinkut-operators`, the four dashboards in
`dashboards/` and the rules in `alerts/`. Rerunning updates them by name, so
edit the JSON files rather than the loaded copies. SigNoz Cloud sends the email
itself. Delete the Admin key afterwards if you do not expect to reload.

`TRAFFIC_FLOOR` (default 30) is the number of requests in a rule's window below
which the 5xx ratio and latency rules stay quiet. Set it from your load test.

The Collector's `SIGNOZ_ENDPOINT` and ingestion key are a different pair
(**Settings → Ingestion**). The stack makes the services export delta metrics,
so SigNoz counts a new series from its first observation. Set
`OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE=delta` the same way if you
run the services yourself.

Panels of things that have not happened yet are empty: 5xx responses, breaker
transitions, queueing, shed requests, dead letters, export failures and
suppressed log records. SigNoz evaluates rules about two minutes behind, so an
alert arrives that long after its condition is met.

## Investigate with an AI client

SigNoz hosts an [MCP server](https://github.com/SigNoz/signoz-mcp-server); there
is nothing to run.

1. Create a second service account with the role **signoz-viewer** only, and add
   a key. The role is what makes the connection read-only.
2. Add the server. With Claude Code, in the project:

   ```sh
   claude mcp add --scope local --transport http signoz https://mcp.<region>.signoz.cloud/mcp
   ```

   Then run `/mcp`, choose `signoz`, and give your instance URL and the viewer
   key in the browser page it opens. Never put the key in the repository or in
   a prompt.
3. Allow only investigation tools, in `.claude/settings.local.json`:

   ```json
   {
     "permissions": {
       "allow": [
         "mcp__signoz__signoz_list_services",
         "mcp__signoz__signoz_get_service_top_operations",
         "mcp__signoz__signoz_list_metrics",
         "mcp__signoz__signoz_query_metrics",
         "mcp__signoz__signoz_execute_builder_query",
         "mcp__signoz__signoz_get_field_keys",
         "mcp__signoz__signoz_get_field_values",
         "mcp__signoz__signoz_search_logs",
         "mcp__signoz__signoz_aggregate_logs",
         "mcp__signoz__signoz_search_traces",
         "mcp__signoz__signoz_aggregate_traces",
         "mcp__signoz__signoz_get_trace_details",
         "mcp__signoz__signoz_list_alerts",
         "mcp__signoz__signoz_list_alert_rules",
         "mcp__signoz__signoz_get_alert",
         "mcp__signoz__signoz_get_alert_history",
         "mcp__signoz__signoz_list_dashboards",
         "mcp__signoz__signoz_get_dashboard"
       ]
     }
   }
   ```

4. Check the connection by asking for the Gateway's request count in the last 15
   minutes and for Gateway logs of the same time.

### The prompt

Fill in the date, environment and time.

> Why did checkout errors spike at 20:03 IST on `<date>` in `<environment>`?
> Compare 20:00–20:05 with the preceding five minutes. Show request counts,
> 5xx rates and p95 by affected route. Separate admission rejections and
> payment declines. Follow correlated logs and available traces into Inventory
> and PostgreSQL. Check pool waits, breaker transitions and stuck sagas.
> Cite timestamps, metric values and representative IDs. Distinguish evidence
> from hypotheses, identify missing data and explain whether service recovered.

Reading the answer: a successful checkout response means the order was accepted,
not confirmed ([checkout saga](../../docs/flows/05-checkout-and-payments.md)). A
503 from an open breaker may have no downstream span
([resilience](../../docs/flows/07-gateway-and-resilience.md)), and an HTTP
timeout alone does not show a database bottleneck.
