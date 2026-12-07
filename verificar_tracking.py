"""Pruebas de integración reales contra Prefect y MLflow locales, con datos simulados."""
import asyncio
import json
import os
from pathlib import Path
import mlflow
from mlflow.tracking import MlflowClient
import numpy as np
from pipeline_trazable import clima_trazable

async def main():
    result = await clima_trazable(simulada=True)
    client = MlflowClient(tracking_uri=os.environ['MLFLOW_TRACKING_URI'])
    run = client.get_run(result['mlflow_run_id'])
    assert run.info.status == 'FINISHED'
    assert run.data.tags['prefect_flow_run_id'] == result['prefect_flow_run_id']
    assert run.data.tags['prefect_deployment_id'] == 'sin_deployment_ejecucion_directa'
    assert run.data.params['simulada'] == 'True'
    assert run.data.metrics['registros_validos'] == 3
    artifacts = [a.path for a in client.list_artifacts(run.info.run_id)]
    assert {'linaje.json','evaluacion','ingesta'} <= set(artifacts)
    model = mlflow.sklearn.load_model(result['model_uri'])
    predictions = model.predict(np.array([[-34.6037,-58.3816]]))
    assert np.isclose(predictions[0],26.166666666666668)
    versions = client.search_model_versions("name = 'ClimaTresCiudades_Referencia'")
    assert any(v.run_id == run.info.run_id for v in versions)
    # Configuración válida pero lote fuera de rango: falla en validar, dentro del run.
    try:
        await clima_trazable(simulada=True,max_temp=20.0)
    except ValueError as e:
        assert 'fuera de rango' in str(e)
    else:
        raise AssertionError('Debió rechazar el lote fuera de rango')
    experiment=client.get_experiment_by_name('AI_Automation_Pipeline')
    failures=client.search_runs([experiment.experiment_id],"attributes.status = 'FAILED'",order_by=['attributes.start_time DESC'])
    assert failures and failures[0].data.params['max_temp']=='20.0'
    failed=failures[0]
    assert not client.list_artifacts(failed.info.run_id)
    evidence={'fecha_utc':'2026-12-07','orquestacion_real':True,'datos_meteorologicos_simulados':True,
       'exito':result,'estado_mlflow':'FINISHED','versiones_registry':len(versions),
       'prediccion_modelo_recargado':float(predictions[0]),
       'fallo_controlado':{'mlflow_run_id':failed.info.run_id,
           'prefect_flow_run_id':failed.data.tags['prefect_flow_run_id'],'estado':'FAILED','artefactos':[]},
       'checks':['tres tareas completadas','parámetros registrados','IDs enlazados','modelo registrado',
                 'modelo recargado','JSON y reporte persistidos','error de validación marca FAILED sin artefactos']}
    Path('evidencias').mkdir(exist_ok=True)
    Path('evidencias/tracking_verificado.json').write_text(json.dumps(evidence,ensure_ascii=False,indent=2))
    print(json.dumps(evidence,ensure_ascii=False,indent=2))
if __name__=='__main__': asyncio.run(main())
