#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Пайплайн для формирования датасета обучения LLM из Test IT + GitLab:

1) GitLab:
   - ветка фиксирована: feature/tests
   - ищем в .feature строки-теги @TestIT-{id}
   - извлекаем "блок под тегом": от строки с тегом до следующей строки, начинающейся с '@', либо до конца файла
   - копим все уникальные global_id и индекс соответствующих блоков

2) Test IT:
   - по списку global_id из шага (1) получаем work items проекта TESTIT_PROJECT_ID
     (через /api/v2/workItems/search с фильтром по globalIds),
   - по каждому найденному workItem тянем карточку /api/v2/workItems/{id} (полные тексты)
     и нормализуем: preconditions, steps, postconditions

3) Датасет:
   - на каждую пару (TMS кейс ↔ feature-блок) создаём запись:
     {
       global_id, tms_* поля, feature_content, repo_url, file_path, source_branch
     }
   - сохраняем в dataset.jsonl, dataset.jsonl.gz, dataset.parquet

Зависимости:
  pip install requests pyarrow
"""

import re
import sys
import time
import json
import gzip
import hashlib
from typing import Dict, List, Optional, Tuple, Iterable, Set
from urllib.parse import urlparse, quote

import requests
import pyarrow as pa
import pyarrow.parquet as pq

# ==========================
#         КРЕДЫ
# ==========================
# Все секреты, URL и список репозиториев — в .creds.py (НЕ КОММИТИТЬ)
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

# ==========================
#            КОНФИГ
# ==========================

# --- Test IT (из .creds.py) ---
TESTIT_BASE_URL = getattr(C, "TESTIT_BASE_URL", None)
TESTIT_TOKEN = getattr(C, "TESTIT_TOKEN", None)  # PrivateToken
TESTIT_PROJECT_ID = getattr(C, "TESTIT_PROJECT_ID", "08eec571-fcda-47cc-a772-b284e58579ef")

TESTIT_HEADERS = {
    "Authorization": f"PrivateToken {TESTIT_TOKEN}",
    "Content-Type": "application/json",
    "Accept": "application/json",
}

# --- GitLab (из .creds.py) ---
GITLAB_TOKEN = getattr(C, "GITLAB_TOKEN", None)
tests_projects: List[str] = list(getattr(C, "tests_projects", []))

# Ветка по заданию фиксирована
GITLAB_BRANCH = "feature/tests"
GITLAB_RECURSIVE = True

# --- Шаблоны для .feature ---
TAG_LINE_REGEX = re.compile(r"^[ \t]*@.*?\bTestIT-(?P<id>\d+)\b.*$", re.IGNORECASE | re.MULTILINE)
NEXT_TAG_START = re.compile(r"^[ \t]*@", re.MULTILINE)

# --- Попытки и таймауты для HTTP ---
REQ_TIMEOUT = 30
MAX_RETRIES = 3
RETRY_SLEEP = 1.5

# --- Выходные файлы ---
OUT_JSONL = "dataset.jsonl"
OUT_JSONL_GZ = "dataset.jsonl.gz"
OUT_PARQUET = "dataset.parquet"

# --- Пакетная выборка по globalIds ---
SEARCH_BATCH_SIZE = 50  # чтобы не перегружать search большим списком


# ==========================
#       УТИЛИТЫ HTTP
# ==========================

def _req_with_retry(method: str, url: str, **kwargs) -> requests.Response:
    last_exc = None
    for i in range(MAX_RETRIES):
        try:
            resp = requests.request(method, url, timeout=REQ_TIMEOUT, verify=False, **kwargs)
            # Повторяем только на 5xx, 4xx отдаём сразу (обычно ошибка запроса/прав доступа)
            if 500 <= resp.status_code < 600:
                time.sleep(RETRY_SLEEP * (i + 1))
                continue
            return resp
        except requests.RequestException as e:
            last_exc = e
            time.sleep(RETRY_SLEEP * (i + 1))
    if last_exc:
        raise last_exc
    raise RuntimeError(f"Failed request {method} {url}")


# ==========================
#      Test IT API (v2)
# ==========================

def search_testit_by_global_ids(
        base_url: str,
        project_id: str,  # GUID!
        headers: dict,
        global_ids: list,
) -> list:
    url = f"{base_url.rstrip('/')}/api/v2/workItems/search"
    out = []
    for gid in global_ids:
        body = {
            "filter": {
                "projectIds": [project_id],
                "globalIds": [gid],
                # "isAutomated": True            # так не ищет и в архивах не ищет
                # "archived": "both",            # такого в нашей версии нет
                # "includeArchived": True,       # такого в нашей версии нет
            }
        }
        resp = _req_with_retry("POST", url, headers=headers, data=json.dumps(body))
        if resp.status_code != 200:
            raise RuntimeError(f"TestIT search failed: {resp.status_code} {resp.text}")
        data = resp.json()
        # print(f"Ответ для globalId={gid}:", data)
        for wi in data:
            out.append({
                "id": wi.get("id"),
                "globalId": wi.get("globalId"),
                "name": wi.get("name"),
                "state": wi.get("stateName") or wi.get("state"),
                "priority": wi.get("priority"),
                "tags": ";".join(wi.get("tagNames") or []),
                "section": wi.get("sectionName"),
            })
    return out


def fetch_testit_case_details(base_url: str, work_item_id: str, headers: Dict[str, str], ) -> Dict:
    """
    Тянет полную карточку work item по внутреннему Id (GUID).
    Возвращает словарь с нормализованными текстами preconditions, postconditions, steps
    """

    url = f"{base_url.rstrip('/')}/api/v2/workItems/{work_item_id}"
    resp = _req_with_retry("GET", url, headers=headers)
    if resp.status_code != 200:
        raise RuntimeError(f"TestIT get workItem failed: {resp.status_code} {resp.text}")

    data = resp.json()

    # Нормализуем тексты
    pre_steps = data.get("preconditionSteps") or []
    section_pre_steps = data.get("sectionPreconditionSteps") or []
    all_pre = pre_steps + section_pre_steps
    preconditions_text = steps_to_text(all_pre)

    post_steps = data.get("postconditionSteps") or []
    section_post_steps = data.get("sectionPostconditionSteps") or []
    all_post = post_steps + section_post_steps
    postconditions_text = steps_to_text(all_post)

    steps = data.get("steps") or []
    steps_text = steps_to_text(steps)

    # Добавляем нормализованные тексты в данные
    data["preconditions"] = preconditions_text
    data["postconditions"] = postconditions_text
    data["steps_text"] = steps_text

    return data


def normalize_steps_to_text(steps: Optional[List[Dict]]) -> str:
    """
    Превращает список шагов Test IT в читаемый многострочный текст.
    Если структура другая — стараемся извлечь action/expectedResult или сериализуем в JSON.
    """
    if not steps:
        return ""
    lines: List[str] = []

    def walk(lst: List[Dict], prefix: str = ""):
        for idx, s in enumerate(lst, start=1):
            n = f"{prefix}{idx}."
            action = s.get("action") or s.get("Action") or s.get("step") or ""
            expected = s.get("expected") or s.get("ExpectedResult") or ""
            if action:
                lines.append(f"{n} {action}".rstrip())
            if expected:
                lines.append(f"{n} Ожидаемый результат: {expected}".rstrip())
            # вложенные шаги
            if s.get("steps") and isinstance(s["steps"], list):
                walk(s["steps"], prefix=f"{n}")

    try:
        walk(steps)
        return "\n".join(lines).strip()
    except Exception:
        # если структура нестандартная — отдадим сырой JSON
        return json.dumps(steps, ensure_ascii=False, indent=2)


# ==========================
#       GitLab API v4
# ==========================

def parse_gitlab_project_path(gitlab_url: str) -> Tuple[str, str]:
    u = urlparse(gitlab_url)
    base = f"{u.scheme}://{u.netloc}"
    path = u.path.strip("/")
    if "/-/" in path:
        path = path.split("/-/", 1)[0]
    return base, path


def gitlab_headers() -> Dict[str, str]:
    h = {"Accept": "application/json"}
    if GITLAB_TOKEN:
        h["PRIVATE-TOKEN"] = GITLAB_TOKEN
    return h


def gitlab_get(base: str, api_path: str, params: Optional[Dict] = None) -> requests.Response:
    url = f"{base.rstrip('/')}/api/v4{api_path}"
    return _req_with_retry("GET", url, headers=gitlab_headers(), params=params or {})


def gitlab_get_project_info(base: str, project_path: str) -> Dict:
    pid = quote(project_path, safe="")
    r = gitlab_get(base, f"/projects/{pid}")
    if r.status_code != 200:
        raise RuntimeError(f"GitLab: can't get project {project_path}: {r.status_code} {r.text}")
    return r.json()


def gitlab_list_tree(base: str, project_path: str, ref: Optional[str] = None, recursive: bool = True) -> List[Dict]:
    pid = quote(project_path, safe="")
    params = {"per_page": 100, "recursive": "true" if recursive else "false"}
    if ref:
        params["ref"] = ref
    items: List[Dict] = []
    page = 1
    while True:
        params["page"] = page
        r = gitlab_get(base, f"/projects/{pid}/repository/tree", params=params)
        if r.status_code != 200:
            raise RuntimeError(f"GitLab tree error: {r.status_code} {r.text}")
        chunk = r.json()
        if not chunk:
            break
        items.extend(chunk)
        if len(chunk) < 100:
            break
        page += 1
    return items


def gitlab_get_raw_file(base: str, project_path: str, file_path: str, ref: Optional[str] = None) -> str:
    pid = quote(project_path, safe="")
    fp = quote(file_path, safe="")
    params = {}
    if ref:
        params["ref"] = ref
    r = gitlab_get(base, f"/projects/{pid}/repository/files/{fp}/raw", params=params)
    if r.status_code != 200:
        raise RuntimeError(f"GitLab get file raw error ({file_path}): {r.status_code} {r.text}")
    return r.text


# ==========================
#   Парсинг .feature файлов
# ==========================

def extract_blocks_by_tag(text: str) -> List[Tuple[int, str]]:
    """
    Находит все @TestIT-{id} и возвращает [(id, content_block)],
    где content_block — шаги предусловий (если есть) + шаги сценария для этого теста.
    """
    # Ищем единственный блок 'Предыстория:' в начале файла
    bg_match = re.search(
        r"^[ \t]*Предыстория:(.*?)(?=^[ \t]*@|$(?![\r\n]))",
        text,
        re.DOTALL | re.MULTILINE
    )
    background = bg_match.group(0).strip() if bg_match else ""

    results: List[Tuple[int, str]] = []
    for m in TAG_LINE_REGEX.finditer(text):
        gid = int(m.group("id"))
        start = m.start()
        nxt = NEXT_TAG_START.search(text, pos=m.end())
        end = nxt.start() if nxt else len(text)
        block = text[start:end].rstrip()
        # К каждому тесту добавляем background (если есть)
        full_block = (background + "\n" if background else "") + block
        results.append((gid, full_block.strip()))
    return results


def iter_gitlab_feature_files(project_url: str) -> Iterable[Tuple[str, str, str]]:
    """
    Итерирует все .feature в проекте GitLab на ветке feature/tests.
    yield: (project_url, file_path, file_text)
    """
    base, proj_path = parse_gitlab_project_path(project_url)
    _ = gitlab_get_project_info(base, proj_path)  # проверка доступа/наличия
    ref = GITLAB_BRANCH
    tree = gitlab_list_tree(base, proj_path, ref=ref, recursive=GITLAB_RECURSIVE)
    for node in tree:
        if node.get("type") != "blob":
            continue
        path = node.get("path") or ""
        if not path.lower().endswith(".feature"):
            continue
        try:
            text = gitlab_get_raw_file(base, proj_path, path, ref=ref)
        except Exception as e:
            print(f"[WARN] can't fetch {project_url}:{path}: {e}", file=sys.stderr)
            continue
        yield project_url, path, text


# ==========================
#          ML ROW
# ==========================

def steps_to_text(steps: list) -> str:
    """Преобразует список шагов TestIT к многострочному тексту."""
    if not steps:
        return ""
    lines = []
    for idx, step in enumerate(steps, 1):
        parts = []
        if "action" in step:
            parts.append(f"{idx}. {step['action']}")
        if "expected" in step and step["expected"]:
            parts.append(f"   Ожидаемый результат: {step['expected']}")
        if "testData" in step and step["testData"]:
            parts.append(f"   Данные: {step['testData']}")
        if "comments" in step and step["comments"]:
            parts.append(f"   Комментарий: {step['comments']}")
        lines.extend(parts)
    return "\n".join(lines)


def tags_to_list(tags):
    # В Test IT иногда tags — это список словарей, иногда просто список строк
    if not tags:
        return []
    if isinstance(tags[0], dict):
        return [t.get('name', '') for t in tags]
    return list(tags)


def make_record(wi: dict, proj: str, path: str, block: str, branch: str) -> dict:
    """
    wi — объединенная карточка из detailed_by_gid (уже содержит нормализованные тексты)
    """
    # Извлекаем нормализованные тексты из wi (они уже подготовлены в fetch_testit_case_details)
    preconditions_text = wi.get("preconditions", "")
    postconditions_text = wi.get("postconditions", "")
    steps_text = wi.get("steps_text", "")

    # Также сохраняем исходные структуры для возможности расширения
    preconditions_raw = wi.get("preconditionSteps", []) or wi.get("sectionPreconditionSteps", [])
    postconditions_raw = wi.get("postconditionSteps", []) or wi.get("sectionPostconditionSteps", [])
    steps_raw = wi.get("steps", [])

    # Парсим feature-блок на отдельные шаги для возможности сопоставления
    feature_steps = []
    if block:
        # Извлекаем шаги из Gherkin (Given/When/Then/And/But)
        gherkin_lines = block.split('\n')
        current_step = []
        for line in gherkin_lines:
            line = line.strip()
            if line and (line.startswith(('Given', 'When', 'Then', 'And', 'But', '*')) or
                     line.startswith(('Допустим', 'Когда', 'Тогда', 'И', 'Но', '*'))):
                if current_step:
                    feature_steps.append('\n'.join(current_step).strip())
                current_step = [line]
            elif current_step and line and not line.startswith('@') and not line.startswith('#'):
                current_step.append(line)
        if current_step:
            feature_steps.append('\n'.join(current_step).strip())

    # Разбиваем шаги Test IT на отдельные шаги для сопоставления
    tms_step_list = []
    if steps_text:
        tms_step_list = [s.strip() for s in steps_text.split('\n') if s.strip()]

    return {
        "global_id": wi.get("globalId"),
        "tms_name": wi.get("name"),
        "tms_description": wi.get("description", ""),
        "tms_state": wi.get("state"),
        "tms_priority": wi.get("priority"),
        "tms_tags": tags_to_list(wi.get("tags")),

        # Текстовые представления
        "tms_preconditions": preconditions_text,
        "tms_steps": steps_text,
        "tms_postconditions": postconditions_text,

        # Структурированные представления для сопоставления
        "tms_preconditions_raw": json.dumps(preconditions_raw, ensure_ascii=False),
        "tms_steps_raw": json.dumps(steps_raw, ensure_ascii=False),
        "tms_postconditions_raw": json.dumps(postconditions_raw, ensure_ascii=False),

        # Списки шагов для прямого сопоставления
        "tms_step_list": tms_step_list,
        "feature_step_list": feature_steps,

        # Парные сопоставления (пустые, их нужно заполнять отдельно)
        "step_matches": [],  # Здесь будут индексы пар [tms_idx, feature_idx]

        "repo_url": proj or "",
        "file_path": path or "",
        "feature_content": block or "",
        "content_sha256": hashlib.sha256((block or "").encode("utf-8")).hexdigest(),
        "source_branch": branch,
    }


# ==========================
#           MAIN
# ==========================

def main():
    # sanity
    if not TESTIT_BASE_URL or not TESTIT_TOKEN or not TESTIT_PROJECT_ID:
        print("ERROR: Укажите TESTIT_BASE_URL, TESTIT_TOKEN, TESTIT_PROJECT_ID в .creds.py", file=sys.stderr)
        sys.exit(2)
    if not tests_projects:
        print("ERROR: В .creds.py пустой список tests_projects — нечего сканировать в GitLab.", file=sys.stderr)
        sys.exit(2)

    # 1) GitLab: собираем все блоки по @TestIT-{id} и множество уникальных id
    id_to_blocks: Dict[int, List[Tuple[str, str, str]]] = {}  # id -> [(proj_url, file_path, block_text)]
    unique_ids: Set[int] = set()

    for proj in tests_projects:
        for project_url, file_path, text in iter_gitlab_feature_files(proj):
            blocks = extract_blocks_by_tag(text)
            for gid, block in blocks:
                unique_ids.add(gid)
                id_to_blocks.setdefault(gid, []).append((project_url, file_path, block))

    if not unique_ids:
        print("⚠️  В .feature не найдено ни одного @TestIT-{id}. Завершаю.", file=sys.stderr)
        return

    # 2) Test IT: ищем work items по globalIds
    sorted_ids = sorted(unique_ids)
    print("Найденные номера тестов:", sorted_ids)
    search_items = search_testit_by_global_ids(TESTIT_BASE_URL, TESTIT_PROJECT_ID, TESTIT_HEADERS, sorted_ids)
    if not search_items:
        print("⚠️  В Test IT не найдено ни одного workitem по найденным globalIds.", file=sys.stderr)

    # Индекс по globalId -> краткая запись
    by_gid_short: Dict[int, Dict] = {}
    for wi in search_items:
        gid = wi.get("globalId")
        if gid is not None:
            by_gid_short[int(gid)] = wi

    # 2b) детальные карточки по каждому найденному work item (по внутреннему id)
    detailed_by_gid: Dict[int, Dict] = {}
    for wi in search_items:
        internal_id = wi.get("id")
        gid = int(wi.get("globalId"))
        try:
            full = fetch_testit_case_details(TESTIT_BASE_URL, internal_id, TESTIT_HEADERS)
        except Exception as e:
            print(f"[WARN] не удалось получить детали workItem gid={gid}: {e}", file=sys.stderr)
            continue

        # нормализация полей текста
        pre = full.get("preconditions") or full.get("Preconditions") or ""
        post = full.get("postconditions") or full.get("Postconditions") or ""
        steps = full.get("steps") or full.get("Steps") or []
        steps_text = normalize_steps_to_text(steps)

        # сохраним в объединённой структуре (краткое + тексты)
        merged = dict(wi)
        merged["preconditions"] = pre or ""
        merged["postconditions"] = post or ""
        merged["steps_text"] = steps_text or ""
        detailed_by_gid[gid] = merged

    if not detailed_by_gid:
        print("⚠️  Не удалось получить детальные карточки ни для одного work item.", file=sys.stderr)

    # 3) Формируем записи датасета: для каждой пары (gid -> каждый feature-блок)
    records: List[Dict] = []
    for gid, refs in id_to_blocks.items():
        wi = detailed_by_gid.get(gid)
        if not wi:
            # Можно пропускать, либо включать запись с пустыми tms_* — выберем пропуск.
            continue
        for (proj_url, file_path, block_text) in refs:
            records.append(make_record(wi, proj_url, file_path, block_text, GITLAB_BRANCH))

    if not records:
        print("⚠️  Нет пар TMS ↔ feature для выгрузки. Завершаю.", file=sys.stderr)
        return

    # 4) Сохранение датасета
    # 4a) JSONL
    with open(OUT_JSONL, "w", encoding="utf-8") as f:
        for rec in records:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")

    # 4b) JSONL.GZ
    with gzip.open(OUT_JSONL_GZ, "wt", encoding="utf-8") as f:
        for rec in records:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")

    # 4c) Parquet
    table = pa.Table.from_pylist(records)
    pq.write_table(table, OUT_PARQUET)

    print(f"✓ Готово. Найдено тегов: {len(unique_ids)}, совпадений TMS ↔ feature: {len(records)}")
    print(f" - {OUT_JSONL}")
    print(f" - {OUT_JSONL_GZ}")
    print(f" - {OUT_PARQUET}")
    print("Тесты получены из проектов:")
    for proj_url in tests_projects:
        proj_name = proj_url.rstrip('/').split('/')[-1]
        print(f" - {proj_name}")


if __name__ == "__main__":
    main()
