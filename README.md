# Temperatura en tres ciudades
Consulto Open-Meteo para Buenos Aires, Córdoba y Rosario. Cada respuesta trae hora, valor y unidad. Guardo una foto del último lote en data/temperaturas.json; no necesito una clave para esta API.
## Preparar el entorno
Copiar .env.example a .env. Para esta práctica los valores pueden quedar vacíos. Abrir la carpeta en VS Code y elegir Dev Containers: Reopen in Container. El Dockerfile instala las dependencias. Desde la terminal integrada ejecutar python src/check_env.py y python src/main.py. Para correr fuera del contenedor, instalar antes con python -m pip install -r requirements.txt.
## Qué pasa si falla una ciudad
Las tres consultas se inician juntas. Cada una tiene diez segundos de timeout por operación y un único reintento ante un error de transporte, un 429 o un error del servidor. Un error de formato o un 4xx permanente se registra sin reintento. Si llegan dos respuestas guardo esas dos y devuelvo código 1. Si ninguna llega conservo el archivo anterior y también devuelvo 1.
Simulación local, tres respuestas con 100 ms de espera: secuencial 0.302 s, concurrente 0.101 s.

## Checkpoint 4: Prefect + MLflow

`pipeline_trazable.py` continúa el recolector de este repositorio con tareas de ingesta, validación y persistencia. Abre **un único run de MLflow dentro del flow**, registra todos los parámetros, vincula `prefect_flow_run_id` y `prefect_deployment_id`, guarda JSON e informe y registra `ClimaTresCiudades_Referencia` en el Model Registry.

### Reproducir sin servicios pagos

Desde la raíz del repositorio, con Python 3.12:

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements-tracking.txt
mkdir -p .tracking
export MLFLOW_TRACKING_URI=sqlite:///$PWD/.tracking/mlflow.db
export PREFECT_SERVER_ANALYTICS_ENABLED=false
python pipeline_trazable.py --simulada
python verificar_tracking.py
```

En PowerShell, activar con `.venv\Scripts\Activate.ps1` y definir la variable como `$env:MLFLOW_TRACKING_URI="sqlite:///$($PWD.Path.Replace('\','/'))/.tracking/mlflow.db"`. La carpeta `.tracking` debe existir. Para un Tracking Server remoto, reemplazar la variable por la URI correspondiente; el código no contiene direcciones ni claves fijas. `MLFLOW_REGISTRY_URI` permite un Registry separado, si hace falta. En redes con proxy, excluir `localhost,127.0.0.1` mediante `NO_PROXY`.

Prefect puede iniciar un servidor temporal local si no se define `PREFECT_API_URL`. Una ejecución directa no tiene deployment: se registra `sin_deployment_ejecucion_directa`, no un ID inventado. Con un deployment real, el código toma su ID del contexto.

`--simulada` es el modo predeterminado: tres respuestas de ejemplo mediante MockTransport, sin tráfico externo. `--real` consulta Open-Meteo. Ingesta rechaza lotes incompletos y tiene dos reintentos a nivel de tarea; el recolector conserva su propio reintento por ciudad. Cada tarea registra inicio y fin. La validación rechaza NaN, infinito, unidades inesperadas y ciudades ausentes/repetidas; persistencia usa archivo temporal y rename atómico.

### Evidencia real del 7/12/2026

`evidencias/tracking_verificado.json` registra IDs reales de ejecuciones locales: flow exitoso, run MLflow FINISHED, modelo registrado y recargado con predicción comprobada, artefactos de ingesta/evaluación/linaje. La segunda prueba usa un rango de temperatura incompatible con la fixture: el flow falla en validación y MLflow queda FAILED, sin artefactos parciales. `verificar_tracking.py` reproduce ambas pruebas con orquestación real de Prefect; los **datos meteorológicos son simulados**.

El modelo del Registry es un **DummyRegressor de referencia**, no un predictor meteorológico validado. Tres ciudades de una captura no son suficientes para evaluar pronósticos; no se informa accuracy ni rendimiento predictivo ficticio. La entrega demuestra observabilidad, persistencia y registro del modelo. Los pasos futuros necesitan historia temporal, horizonte de predicción y validación posterior en el tiempo.

No se suben bases locales, modelos serializados, entornos virtuales ni credenciales. Las salidas y backend se regeneran al ejecutar. Se fijaron FastAPI y SQLAlchemy para compatibilidad de estas versiones de Prefect y MLflow.
