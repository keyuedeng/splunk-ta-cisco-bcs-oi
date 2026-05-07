import json
import logging

import httpx
import import_declare_test
from solnlib import conf_manager, log
from splunklib import modularinput as smi


ADDON_NAME = "TA-cisco-bcs-oi"

def logger_for_input(input_name: str) -> logging.Logger:
    return log.Logs().get_logger(f"{ADDON_NAME.lower()}_{input_name}")


def get_account_credentials(session_key: str, account_name: str):
    cfm = conf_manager.ConfManager(
        session_key,
        ADDON_NAME,
        realm=f"__REST_CREDENTIAL__#{ADDON_NAME}#configs/conf-ta-cisco-bcs-oi_account",
    )
    account_conf_file = cfm.get_conf("ta-cisco-bcs-oi_account")
    account = account_conf_file.get(account_name)
    return {"client_id": account.get("client_id"), 
        "client_secret": account.get("client_secret"),
        "region": account.get("region")}

def get_jwt_token(logger: logging.Logger, client_id: str, client_secret: str) -> str:
    url = 'https://api-cx.cisco.com/torii-auth/v1/token'
    data = {
        "grantType": "client_credentials",
        "clientId": client_id, 
        "secret": client_secret,
        "scope": "api.bcs.manage"
    }

    try:
        resp = httpx.Client().post(url=url, json=data)
        resp.raise_for_status()
    except (httpx.HTTPStatusError, httpx.RequestError) as err:
        logger.error(
            f"Failed to get JSON Web Token (JWT): {err}"
        )
        raise err
    else:
        return resp.json().get('accessToken')


def get_devices(logger: logging.Logger, jwt: str, region: str) -> dict:
    url = f"https://api-cx.cisco.com/{region}/bcs/v2/inventory/devices"

    headers = {
        "Authorization": f"Bearer {jwt}",
        "Accept": "application/json"
    }
    try:
        resp = httpx.Client().get(url, headers = headers)
        resp.raise_for_status()
    except (httpx.HTTPStatusError, httpx.RequestError) as err:
        logger.error(f"Failed to get devices: {err}")
        raise err
    else:
        return resp.json()

def validate_input(definition: smi.ValidationDefinition):
    return


def stream_events(inputs: smi.InputDefinition, event_writer: smi.EventWriter):
    # inputs.inputs is a Python dictionary object like:
    # {
    #   "bcs_oi_devices://<input_name>": {
    #     "account": "<account_name>",
    #     "disabled": "0",
    #     "host": "$decideOnStartup",
    #     "index": "<index_name>",
    #     "interval": "<interval_value>",
    #     "python.version": "python3",
    #   },
    # }
    for input_name, input_item in inputs.inputs.items():
        normalized_input_name = input_name.split("/")[-1]
        logger = logger_for_input(normalized_input_name)
        try:
            session_key = inputs.metadata["session_key"]
            log_level = conf_manager.get_log_level(
                logger=logger,
                session_key=session_key,
                app_name=ADDON_NAME,
                conf_name="ta-cisco-bcs-oi_settings",
            )
            logger.setLevel(log_level)
            log.modular_input_start(logger, normalized_input_name)
            credentials = get_account_credentials(session_key, input_item.get("account"))
            jwt = get_jwt_token(logger, credentials["client_id"], credentials["client_secret"])
            data = get_devices(logger, jwt, credentials["region"])
            sourcetype = "cisco:bcs:devices"
            devices = data.get("items", [])
            for line in devices:
                event_writer.write_event(
                    smi.Event(
                        data=json.dumps(line, ensure_ascii=False, default=str),
                        index=input_item.get("index"),
                        sourcetype=sourcetype,
                    )
                )
            log.events_ingested(
                logger,
                input_name,
                sourcetype,
                len(devices),
                input_item.get("index"),
                account=input_item.get("account"),
            )
            log.modular_input_end(logger, normalized_input_name)
        except Exception as e:
            log.log_exception(logger, e, "BCS OI ingestion error", msg_before=f"Exception raised while ingesting data for {normalized_input_name}")
