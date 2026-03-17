import requests
import sys

try:
    import creds as C
except ImportError:
    try:
        import _creds as C
    except ImportError:
        import importlib.util

        spec = importlib.util.spec_from_file_location("dotcreds", ".creds.py")
        if spec and spec.loader:
            C = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(C)  # type: ignore
        else:
            print("ERROR: Не найден .creds.py (см. .creds.example.py)", file=sys.stderr)
            sys.exit(2)

TESTIT_TOKEN = getattr(C, "TESTIT_TOKEN", None)  # PrivateToken
url = "https://10.21.18.5/api/v2/workItems/search"
# url = "https://10.21.18.5/api/v2/projects" // для того, чтобы найти GUID всех трех проектов
headers = {
    "Authorization": "PrivateToken " + TESTIT_TOKEN,
    "Content-Type": "application/json"
}
body = {
    "filter": {
        "projectIds": ["08eec571-fcda-47cc-a772-b284e58579ef"],
        "isAutomated": True
    },
    "page": 1,
    "pageSize": 1
}
resp = requests.post(url, headers=headers, json=body, verify=False)
# resp = requests.get(url, headers=headers, verify=False)
print("Status:", resp.status_code)
print(resp.text)
