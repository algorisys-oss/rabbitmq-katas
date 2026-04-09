import requests

MANAGEMENT_URL = "http://localhost:15672/api"
AUTH = ("guest", "guest")


def get_overview() -> dict:
    resp = requests.get(f"{MANAGEMENT_URL}/overview", auth=AUTH)
    resp.raise_for_status()
    data = resp.json()
    return {
        "management_version": data.get("management_version"),
        "rabbitmq_version": data.get("rabbitmq_version"),
        "cluster_name": data.get("cluster_name"),
        "queue_totals": data.get("queue_totals", {}),
    }


def list_queues() -> list[dict]:
    resp = requests.get(f"{MANAGEMENT_URL}/queues", auth=AUTH)
    resp.raise_for_status()
    return [
        {
            "name": q["name"],
            "messages": q.get("messages", 0),
            "state": q.get("state", "unknown"),
        }
        for q in resp.json()
    ]


def check_health() -> dict:
    try:
        resp = requests.get(f"{MANAGEMENT_URL}/health/checks/alarms", auth=AUTH)
        return {"status": "ok" if resp.ok else "error", "code": resp.status_code}
    except Exception as e:
        return {"status": "error", "error": str(e)}
