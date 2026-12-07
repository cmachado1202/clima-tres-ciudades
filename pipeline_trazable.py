"""Checkpoint 4: clima de tres ciudades, Prefect + MLflow.

MLFLOW_TRACKING_URI debe indicar un backend configurable (HTTP o SQLite).
Ejemplo local: export MLFLOW_TRACKING_URI=sqlite:///mlflow.db
Ejecutar: python pipeline_trazable.py --simulada
No se requieren claves ni llamadas a modelos de pago.
"""
from __future__ import annotations
import argparse
import asyncio
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import tempfile

import httpx
import mlflow
import mlflow.sklearn
from mlflow.models import infer_signature
import numpy as np
from prefect import flow, get_run_logger, task
from prefect.context import get_run_context
from prefect.tasks import exponential_backoff
from sklearn.dummy import DummyRegressor
from src.ingestion.client import DataCollector

CITIES = {'Buenos Aires': (-34.6037, -58.3816),
          'Córdoba': (-31.4201, -64.1888), 'Rosario': (-32.9442, -60.6505)}


def mock_weather(request: httpx.Request) -> httpx.Response:
    """Fixture reproducible; no se presenta como clima actual."""
    lat = float(request.url.params['latitude'])
    temperature = {-34.6037: 25.0, -31.4201: 27.5, -32.9442: 26.0}[lat]
    return httpx.Response(200, json={
        'current': {'time': '2026-11-29T12:00', 'temperature_2m': temperature},
        'current_units': {'temperature_2m': '°C'}})


@task(name='ingesta-lote', retries=2, retry_delay_seconds=exponential_backoff(2))
async def ingesta(simulada: bool, timeout_seconds: float) -> list[dict]:
    logger = get_run_logger()
    logger.info('Inicio ingesta: ciudades=%d simulada=%s', len(CITIES), simulada)
    transport = httpx.MockTransport(mock_weather) if simulada else None
    async with httpx.AsyncClient(base_url='https://api.open-meteo.com',
                                 timeout=timeout_seconds, transport=transport) as session:
        collector = DataCollector(session)
        rows = await asyncio.gather(*(collector.fetch(c, xy) for c, xy in CITIES.items()))
    if any(r is None for r in rows):
        raise ValueError('Lote incompleto: no se persisten resultados parciales')
    logger.info('Fin ingesta: registros=%d', len(rows))
    return rows


@task(name='validar-lote')
def validar(rows: list[dict], min_temp: float, max_temp: float) -> list[dict]:
    logger = get_run_logger()
    logger.info('Inicio validación')
    if len(rows) != len(CITIES) or {r['ciudad'] for r in rows} != set(CITIES):
        raise ValueError('Ciudades ausentes o duplicadas')
    for row in rows:
        datetime.fromisoformat(row['hora'])
        value = row['temperatura']
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError('Temperatura no numérica')
        if not math.isfinite(value) or not min_temp <= value <= max_temp:
            raise ValueError('Temperatura fuera de rango')
        if row['unidad'] != '°C':
            raise ValueError('Unidad inesperada')
    logger.info('Fin validación: lote íntegro')
    return sorted(rows, key=lambda r: r['ciudad'])


@task(name='persistir-lote')
def persistir(rows: list[dict], output_dir: str, flow_run_id: str, simulada: bool) -> str:
    logger = get_run_logger()
    logger.info('Inicio persistencia')
    now = datetime.now(timezone.utc)
    directory = Path(output_dir) / ('prueba' if simulada else 'real') / now.date().isoformat()
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / f'clima_{now.date()}_{flow_run_id}.json'
    payload = {'prefect_flow_run_id': flow_run_id, 'generado_utc': now.isoformat(),
               'datos_simulados': simulada, 'registros': rows}
    # Archivo temporal único y rename en el mismo filesystem: no exponer JSON a medio escribir.
    temp_path = None
    try:
        with tempfile.NamedTemporaryFile(mode='w',encoding='utf-8',dir=directory,
                                         suffix='.tmp',delete=False) as handle:
            temp_path = Path(handle.name)
            json.dump(payload, handle, ensure_ascii=False, indent=2)
        temp_path.replace(target)
    finally:
        if temp_path is not None:
            temp_path.unlink(missing_ok=True)
    logger.info('Fin persistencia: %s', target)
    return str(target)


def registrar_artefactos(rows: list[dict], path: str, model_name: str) -> dict:
    """Registro real en MLflow; se llama dentro del único run abierto por el flow."""
    mlflow.log_artifact(path, artifact_path='ingesta')
    mlflow.log_metrics({'registros_validos': len(rows),
                        'completitud_lote': len(rows) / len(CITIES)})
    # Baseline técnico para demostrar Model Registry. Tres observaciones de una
    # misma captura NO permiten entrenar ni validar un predictor meteorológico.
    coordinates = np.array([CITIES[r['ciudad']] for r in rows], dtype=float)
    target = np.array([r['temperatura'] for r in rows], dtype=float)
    model = DummyRegressor(strategy='mean').fit(coordinates, target)
    signature = infer_signature(coordinates, model.predict(coordinates))
    mlflow.set_tags({'modelo_proposito': 'baseline_referencia_no_predictor_validado',
                     'evaluacion_predictiva': 'no_realizada_muestra_insuficiente'})
    info = mlflow.sklearn.log_model(
        sk_model=model, name='modelo_referencia', registered_model_name=model_name,
        signature=signature, input_example=coordinates[:1])
    report = {'registros': len(rows), 'temperatura_media_c': float(target.mean()),
              'model_uri': info.model_uri,
              'limitacion': 'Snapshot de tres ciudades; no hay validación predictiva.'}
    mlflow.log_dict(report, 'evaluacion/reporte.json')
    return report


@flow(name='Clima tres ciudades trazable', log_prints=True)
async def clima_trazable(simulada: bool = True, timeout_seconds: float = 10.0,
                          output_dir: str = 'salida', min_temp: float = -60.0,
                          max_temp: float = 60.0,
                          model_name: str = 'ClimaTresCiudades_Referencia') -> dict:
    logger = get_run_logger()
    if timeout_seconds <= 0 or min_temp >= max_temp:
        raise ValueError('Configuración inválida')
    tracking_uri = os.environ.get('MLFLOW_TRACKING_URI')
    if not tracking_uri:
        raise ValueError('Definir MLFLOW_TRACKING_URI; no se hardcodea el backend')
    mlflow.set_tracking_uri(tracking_uri)
    mlflow.set_registry_uri(os.environ.get('MLFLOW_REGISTRY_URI', tracking_uri))
    mlflow.set_experiment('AI_Automation_Pipeline')
    context = get_run_context()
    prefect_id = str(context.flow_run.id)
    deployment_id = context.flow_run.deployment_id
    # Un solo run a nivel de @flow: las tareas NO abren runs fragmentados.
    # Una falla dentro del contexto deja el run MLflow en FAILED.
    with mlflow.start_run(run_name=f'clima-{prefect_id}') as run:
        mlflow.log_params({'simulada': simulada, 'timeout_seconds': timeout_seconds,
            'output_dir': output_dir, 'min_temp': min_temp, 'max_temp': max_temp,
            'model_name': model_name, 'ciudades': json.dumps(CITIES, ensure_ascii=False),
            'ingesta_task_retries': 2, 'collector_retries': 1})
        mlflow.set_tags({'prefect_flow_run_id': prefect_id,
            'prefect_deployment_id': str(deployment_id) if deployment_id else 'sin_deployment_ejecucion_directa',
            'datos_simulados': str(simulada).lower(), 'checkpoint': '4'})
        logger.info('Inicio flow: prefect=%s mlflow=%s', prefect_id, run.info.run_id)
        rows = await ingesta(simulada, timeout_seconds)
        valid = validar(rows, min_temp, max_temp)
        path = persistir(valid, output_dir, prefect_id, simulada)
        report = registrar_artefactos(valid, path, model_name)
        result = {'prefect_flow_run_id': prefect_id, 'mlflow_run_id': run.info.run_id,
                  'prefect_deployment_id': str(deployment_id) if deployment_id else None,
                  'archivo': path, **report}
        mlflow.log_dict(result, 'linaje.json')
        logger.info('Fin flow: modelo y artefactos registrados; mlflow=%s', run.info.run_id)
        return result


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group()
    source.add_argument('--simulada', action='store_true', help='Fixture sin llamadas externas (por defecto)')
    source.add_argument('--real', action='store_true', help='Consultar Open-Meteo')
    parser.add_argument('--timeout-seconds', type=float, default=10.0)
    parser.add_argument('--output-dir', default='salida')
    parser.add_argument('--min-temp', type=float, default=-60.0)
    parser.add_argument('--max-temp', type=float, default=60.0)
    parser.add_argument('--model-name', default='ClimaTresCiudades_Referencia')
    args = parser.parse_args()
    result = asyncio.run(clima_trazable(simulada=not args.real,
        timeout_seconds=args.timeout_seconds, output_dir=args.output_dir,
        min_temp=args.min_temp, max_temp=args.max_temp, model_name=args.model_name))
    print(json.dumps(result,ensure_ascii=False,indent=2))
