# Console pipeline demo

Run commands in PowerShell from the project root with Docker Desktop running.

## Start the project

```powershell
docker compose up --build -d
docker compose ps -a
```

Confirm nginx, ingester, kafka, and analyzer are running.

These examples use http://localhost:8080. If NGINX uses port 80 on your machine, pass `-BaseUrl http://localhost` to the request script.

## Enable simulated server errors

```powershell
docker compose cp ./scripts/nginx-demo-errors.conf nginx:/etc/nginx/conf.d/demo-errors.conf
docker compose exec nginx nginx -t
```

Only if the configuration check succeeds, reload NGINX:

```powershell
docker compose exec nginx nginx -s reload
```

The demo configuration returns HTTP 503 for requests with the Host header `demo.local`. The request script supplies this header for the 503 scenario.

Repeat this setup whenever the NGINX container is recreated.

## Generate requests

```powershell
.\scripts\demo-requests.ps1 -Scenario normal -Count 5
.\scripts\demo-requests.ps1 -Scenario 404 -Count 25
.\scripts\demo-requests.ps1 -Scenario 503 -Count 10
```

Expected HTTP responses are 200, 404, and 503 respectively. Each run prints an identifier that also appears in its request URLs.

## Check Spark output

Allow time for processing, then run:

```powershell
docker compose logs --tail 150 analyzer
```

Look for:
- Validated records with `is_valid = true`.
- `repeated_404_alert = true` when one client generates at least 10 valid 404 responses within one minute.
- `server_error_alert = true` when a window contains at least five server errors and a server-error rate of at least 10%.

Windows use UTC event time. Requests crossing a minute boundary are counted in separate windows. Other traffic affects totals and rates.

If the 25 requests returning 404 and ten returning 503 occur in the same window with no other traffic, expect 35 requests and a server-error rate of approximately 0.286.

Console output shows updates, so earlier rows may show partial counts. The script confirms HTTP responses; inspect Spark output separately to verify alerts.

## Remove the simulated-error endpoint

```powershell
docker compose exec nginx rm -f /etc/nginx/conf.d/demo-errors.conf
docker compose exec nginx nginx -t
```

If validation succeeds:

```powershell
docker compose exec nginx nginx -s reload
```