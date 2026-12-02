# ContentFlow · Explotación de datos NoSQL (EP3 BDY0101 · Forma A)

Pipeline: **archivos JSON → `contentflow` (MongoDB Atlas) → Apache NiFi → `actualizar.js` → `contentflow_analitica` → Atlas Charts**.

## Contenido

| Archivo | Para qué sirve |
|---|---|
| `datos/cargar.js` | Carga las 5 colecciones del anexo en la base `contentflow` |
| `nifi/limpieza_reacciones.json` | Flujo de NiFi exportado: GetMongo → QueryRecord (`SELECT DISTINCT`) → PutMongoRecord |
| `datos/actualizar.js` | Construye las 3 colecciones analíticas con aggregation pipelines (drop + `$merge`, equivalente a `$out`; ver nota en el script) |
| `datos/agregar_reacciones.js` | Inserta 20 reacciones de prueba para la evidencia de automatización |
| `docker-compose.yml` | Levanta Apache NiFi |
| `capturas/` | Evidencias (carga, NiFi, scripts, dashboard antes y después) |

## Requisitos

- Docker Desktop
- Un cluster de MongoDB Atlas, un usuario con lectura y escritura, y tu IP en *Network Access*

## Pasos

Comandos para PowerShell. En bash, cambia `` ` `` por `\` y `${PWD}` por `$(pwd)`.

1. **Cargar los datos**
   ```powershell
   docker run --rm -it -v "${PWD}/datos:/datos" mongo:8.0 `
     mongosh "mongodb+srv://<TU-HOST-ATLAS>/" --username <usuario> --file /datos/cargar.js
   ```
2. **Levantar NiFi**: copia `.env.example` como `.env`, define usuario y clave, y ejecuta `docker compose up -d`. Entra en https://localhost:8443/nifi.
3. **Importar el flujo**: arrastra un *Process Group* y elige *Import from file* → `nifi/limpieza_reacciones.json`. En *MongoDBControllerService* ingresa tu host, usuario y clave (la clave no viene en el archivo). Habilita los servicios, inicia QueryRecord y PutMongoRecord, y usa *Run Once* en GetMongo.
   Resultado: `contentflow.reacciones_limpias` con 4.800 documentos.
4. **Construir las colecciones analíticas** (se puede volver a ejecutar sin duplicar datos)
   ```powershell
   docker run --rm -it -v "${PWD}/datos:/datos" mongo:8.0 `
     mongosh "mongodb+srv://<TU-HOST-ATLAS>/" --username <usuario> --file /datos/actualizar.js
   ```
5. **Dashboard**: en Atlas Charts, *ContentFlow – Panel de interacción*, con fuente en `contentflow_analitica`.
6. **Prueba de automatización**: ejecuta `agregar_reacciones.js` una vez, vacía `reacciones_limpias`, repite el *Run Once* en NiFi y ejecuta `actualizar.js`. El dashboard se actualiza solo (auto-refresh).

## Colecciones resultantes (`contentflow_analitica`)

| Colección | Documentos | Campos |
|---|---|---|
| `interacciones_publicacion` | 600 | `_id, categoria, tipo, fecha_publicacion, hora, reacciones, comentarios, interacciones` |
| `actividad_usuario` | 300 | `_id, nombre, pais, dispositivo, interacciones, segmento` |
| `cumplimiento_campanas` | 12 | `_id, nombre, reacciones_logradas, comentarios_logrados, meta_reacciones, meta_comentarios, cumplimiento_reacciones, cumplimiento_comentarios, estado` |

## Seguridad

El repositorio no contiene contraseñas ni cadenas de conexión con credenciales: `.env` está en `.gitignore` y NiFi no exporta propiedades sensibles.
