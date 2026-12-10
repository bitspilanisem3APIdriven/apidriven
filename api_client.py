
import json
import requests
from prefect.settings import get_current_settings

settings = get_current_settings()

API_URL = settings.api.url
API_KEY = settings.api.key

if not API_URL or not API_KEY:
    raise RuntimeError("Please run prefect cloud login first.")

BASE_URL = str(API_URL).rstrip("/")
API_KEY = API_KEY.get_secret_value()

HEADERS = {
    "Authorization": f"Bearer {API_KEY}",
    "Content-Type": "application/json"
}


def fetch_details(endpoint, payload=None):
    response = requests.post(
        f"{BASE_URL}{endpoint}",
        headers=HEADERS,
        json=payload or {"limit": 10},
        timeout=30
    )
    return response


def get_flows():
    return fetch_details("/flows/filter")


def get_deployments():
    return fetch_details("/deployments/filter")


def get_flow_runs():
    return fetch_details(
        "/flow_runs/filter",
        {
            "limit": 10,
            "sort": "START_TIME_DESC"
        }
    )


def get_task_runs():
    return fetch_details("/task_runs/filter")


def get_logs():
    return fetch_details(
        "/logs/filter",
        {
            "limit": 20,
            "sort": "TIMESTAMP_DESC"
        }
    )


if __name__ == "__main__":

    apis = {
        "Flows": get_flows,
        "Deployments": get_deployments,
        "Flow Runs": get_flow_runs,
        "Task Runs": get_task_runs,
        "Logs": get_logs
    }

    passed = 0

    for name, function in apis.items():

        print("\n" + "=" * 60)
        print(f"API: {name}")

        try:
            response = function()

            print(f"Method: {response.request.method}")
            print(f"URL: {response.url}")
            print(f"Status Code: {response.status_code}")

            if response.ok:
                data = response.json()

                print("Result: SUCCESS")
                print(f"Records retrieved: {len(data)}")
                print(json.dumps(data, indent=2))

                passed += 1
            else:
                print("Result: FAILED")
                print(response.text)

        except requests.RequestException as error:
            print(f"Error: {error}")

    print("\n" + "=" * 60)
    print(f"API Test Summary: {passed}/{len(apis)} passed")
