import re
import sys
import time
import yaml
import logging
from concurrent.futures import ThreadPoolExecutor, as_completed

from kubernetes import client, config
from kubernetes.client.rest import ApiException

# --- Константы ---
ANNOTATION_KEY = "prometheus.io/scrape"
ANNOTATION_VALUE = "false"
CONFIG_FILE_PATH = "config.yaml"

def setup_logging(level_str):
    level = getattr(logging, level_str.upper(), logging.INFO)
    logging.basicConfig(level=level, format='%(asctime)s - %(levelname)s - %(message)s')

def load_config():
    default_conf = {
        "namespaces": {"include_patterns": [".*"], "exclude_patterns": ["^kube-.*", "^monitoring$"]},
        "deployments": {"include_patterns": [".*"], "exclude_patterns": []},
        "execution": {"delay_seconds": 30, "workers": 10, "dry_run": False},
        "logging": {"level": "INFO"}
    }
    try:
        with open(CONFIG_FILE_PATH, 'r') as f:
            user_conf = yaml.safe_load(f)
            for section, settings in user_conf.items():
                if section in default_conf:
                    default_conf[section].update(settings)
            return default_conf
    except FileNotFoundError:
        logging.error(f"Config file not found at '{CONFIG_FILE_PATH}'. Exiting.")
        sys.exit(1)
    except Exception as e:
        logging.error(f"Error reading or parsing config file: {e}")
        sys.exit(1)

def filter_by_patterns(names, include_patterns, exclude_patterns):
    """
    Фильтрует список имен. Сначала компилирует все паттерны, обрабатывая ошибки.
    Затем применяет правила включения (OR) и исключения (OR).
    """
    compiled_includes = []
    for pattern_str in include_patterns:
        try:
            compiled_includes.append(re.compile(pattern_str))
        except re.error as e:
            logging.error(f"Invalid include regex pattern '{pattern_str}': {e}. This pattern will be ignored.")

    compiled_excludes = []
    for pattern_str in exclude_patterns:
        try:
            compiled_excludes.append(re.compile(pattern_str))
        except re.error as e:
            logging.error(f"Invalid exclude regex pattern '{pattern_str}': {e}. This pattern will be ignored.")

    if not compiled_includes:
        logging.warning("No valid include patterns found after compilation, no items will be selected.")
        return []

    included_names = set()
    for name in names:
        if any(compiled_pattern.search(name) for compiled_pattern in compiled_includes):
            included_names.add(name)
    logging.debug(f"After include patterns, {len(included_names)} items remain: {list(included_names)[:5]}...")

    if not compiled_excludes or not included_names:
        return list(included_names)

    excluded_names = set()
    for name in included_names:
        if any(compiled_pattern.search(name) for compiled_pattern in compiled_excludes):
            excluded_names.add(name)
    logging.debug(f"After exclude patterns, {len(excluded_names)} items were removed: {list(excluded_names)[:5]}...")

    final_list = list(included_names - excluded_names)
    return final_list

def process_namespace(namespace, conf):
    logging.info(f"[{namespace}] Starting processing...")
    apps_api = client.AppsV1Api()
    updated_count, error_count, skipped_count = 0, 0, 0
    try:
        deployments_list = apps_api.list_namespaced_deployment(namespace).items
        all_deployment_names = [d.metadata.name for d in deployments_list]
        target_deployment_names = filter_by_patterns(
            all_deployment_names,
            conf['deployments']['include_patterns'],
            conf['deployments']['exclude_patterns']
        )
        target_deployments = [d for d in deployments_list if d.metadata.name in target_deployment_names]
        logging.info(f"[{namespace}] Filtered deployments: {target_deployment_names}")
        logging.info(f"[{namespace}] Targeting {len(target_deployments)} deployments after filtering.")
    except ApiException as e:
        logging.error(f"[{namespace}] Could not list deployments: {e}")
        return namespace, 0, 1, 0

    if not target_deployments:
        logging.info(f"[{namespace}] No target deployments found. Skipping.")
        return namespace, 0, 0, 0

    for dep in target_deployments:

        if conf['execution']['delay_seconds'] > 0 and updated_count > 0:
            logging.debug(f"[{namespace}] Waiting for {conf['execution']['delay_seconds']} seconds...")
            time.sleep(conf['execution']['delay_seconds'])

        dep_name = dep.metadata.name
        current_value = None
        if dep.spec.template.metadata and dep.spec.template.metadata.annotations:
            current_value = dep.spec.template.metadata.annotations.get(ANNOTATION_KEY)

        if current_value == "true":
            logging.info(f"[{namespace}] Found deployment '{dep_name}' with '{ANNOTATION_KEY}: true'. Changing to 'false'.")

            patch_body = {"spec": {"template": {"metadata": {"annotations": {ANNOTATION_KEY: ANNOTATION_VALUE}}}}}

            if conf['execution']['dry_run']:
                logging.info(f"[{namespace}] DRY-RUN: Would patch deployment '{dep_name}'.")
                updated_count += 1
            else:
                try:
                    apps_api.patch_namespaced_deployment(name=dep_name, namespace=namespace, body=patch_body)
                    logging.info(f"[{namespace}] SUCCESS: Patched deployment '{dep_name}'.")
                    updated_count += 1

                except ApiException as e:
                    logging.error(f"[{namespace}] FAILED to patch deployment '{dep_name}': {e}")
                    error_count += 1
        else:
            # Во всех остальных случаях (аннотация отсутствует, равна 'false' или другому значению) - пропускаем
            logging.debug(f"[{namespace}] Deployment '{dep_name}' does not require update (annotation is not 'true'). Current value: '{current_value}'. Skipping.")
            skipped_count += 1
            continue

        # --- КОНЕЦ ИЗМЕНЕННОГО БЛОКА ЛОГИКИ ---

    return namespace, updated_count, error_count, skipped_count

def main():
    # ... (функция main остается без изменений) ...
    cfg = load_config()
    setup_logging(cfg['logging']['level'])
    try:
        config.load_incluster_config()
        logging.info("Loaded in-cluster Kubernetes config.")
    except config.ConfigException:
        try:
            config.load_kube_config()
            logging.info("Loaded local kubeconfig.")
        except config.ConfigException:
            logging.critical("Could not load any Kubernetes configuration.")
            sys.exit(1)
    core_api = client.CoreV1Api()
    try:
        all_namespaces = [ns.metadata.name for ns in core_api.list_namespace().items]
    except ApiException as e:
        logging.critical(f"Fatal: could not fetch namespaces from cluster: {e}")
        sys.exit(1)
    target_namespaces = filter_by_patterns(
        all_namespaces,
        cfg['namespaces']['include_patterns'],
        cfg['namespaces']['exclude_patterns']
    )
    logging.info(f"Filtered namespaces: {target_namespaces}")
    if not target_namespaces:
        logging.warning("No namespaces to process after filtering. Exiting.")
        return
    if cfg['execution']['dry_run']:
        logging.warning("--- DRY RUN MODE ENABLED: NO CHANGES WILL BE APPLIED ---")
    logging.info(f"Starting update process for {len(target_namespaces)} namespaces with max {cfg['execution']['workers']} workers.")
    total_updated, total_errors, total_skipped = 0, 0, 0
    with ThreadPoolExecutor(max_workers=cfg['execution']['workers']) as executor:
        future_to_ns = {executor.submit(process_namespace, ns, cfg): ns for ns in target_namespaces}
        for future in as_completed(future_to_ns):
            ns = future_to_ns[future]
            try:
                ns_name, updated, errors, skipped = future.result()
                logging.info(f"--- Namespace '{ns_name}' finished. Updated: {updated}, Errors: {errors}, Skipped: {skipped} ---")
                total_updated += updated
                total_errors += errors
                total_skipped += skipped
            except Exception as e:
                logging.error(f"--- An unexpected error occurred in worker for namespace '{ns}': {e} ---", exc_info=True)
                total_errors += 1
    logging.info("\n================== SUMMARY ==================")
    logging.info(f"Total deployments updated/patched: {total_updated}")
    logging.info(f"Total deployments skipped (already compliant): {total_skipped}")
    logging.info(f"Total errors encountered: {total_errors}")
    if total_errors > 0: sys.exit(1)

if __name__ == "__main__":
    main()