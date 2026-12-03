"""Use real Chromium to click Try it out → Execute without editing either request body."""
import json
import os
from urllib.parse import urlsplit
from uuid import UUID

from playwright.sync_api import sync_playwright

import smoke


def main():
    base = smoke.BASE
    parsed = urlsplit(base)
    if not ((parsed.scheme == "http" and parsed.hostname == "127.0.0.1" and parsed.port
             and not (parsed.username or parsed.password or parsed.path or parsed.query or parsed.fragment))
            or base == "https://durable-job-api-86wpw.ondigitalocean.app"):
        raise SystemExit("Use an explicit loopback port or this project's exact HTTPS demo URL.")
    token = os.environ["API_TOKEN"]
    # Swagger gets only a marker; the real credential never appears in the DOM, curl preview or browser logs.
    marker = "browser-verification-only"
    cases = (
        ("schedule_schedules_post", "/schedules", 201,
         {"cron": "*/5 * * * *", "job": {"handler": "echo", "payload": {"source": "cron"}}}),
        ("submit_jobs_post", "/jobs", 202, {"handler": "echo", "payload": {"message": "Hello from DigitalOcean"}}),
    )
    with sync_playwright() as pw:
        browser = pw.chromium.launch()
        try:
            page = browser.new_page(service_workers="block")
            page.set_default_timeout(20000)
            page.goto(base + "/docs", wait_until="domcontentloaded")
            for operation, path, status, expected in cases:
                box = page.locator("#operations-default-" + operation)
                box.locator(".opblock-summary-control").click()
                box.get_by_role("button", name="Try it out").click()
                assert json.loads(box.locator("textarea").input_value()) == expected, f"invalid editor default: {path}"
                page.evaluate("(key) => ui.preauthorizeApiKey('CallerToken', key)", marker)
                schedules = []

                def send(route):
                    req = route.request
                    if (req.url != base + path or req.method != "POST" or req.post_data_json != expected
                            or req.headers.get("authorization") != "Bearer " + marker):
                        route.abort()
                        return
                    # Restrict the credential to this exact verified origin, verb and body. Never forward a redirect.
                    res = route.fetch(headers={**req.headers, "authorization": "Bearer " + token}, max_redirects=0)
                    if path == "/schedules" and res.status == 201:
                        schedules.append(UUID(res.json()["id"]))
                    route.fulfill(response=res)

                page.route(base + path, send)
                try:
                    with page.expect_response(lambda r: r.url == base + path and r.request.method == "POST") as result:
                        box.get_by_role("button", name="Execute", exact=True).click()
                    assert result.value.status == status, f"{path}: HTTP {result.value.status}"
                    data = result.value.json()
                    UUID(data["id"])
                    if path == "/schedules":
                        assert data["cron"] == expected["cron"] and data["next_run_at"]
                    else:
                        assert urlsplit(data["status_url"]).path == "/jobs/" + data["id"]
                    print(f"Chromium: {path}, untouched editor → Execute → {status}; id={data['id']}", flush=True)
                finally:
                    page.unroute(base + path, send)
                    for schedule_id in schedules:
                        assert smoke.call(f"/schedules/{schedule_id}", token, method="DELETE")[0] == 204
                        print("Verified schedule disabled (204).", flush=True)
        finally:
            browser.close()


if __name__ == "__main__":
    main()
