# Integración SAP B1 — Documentación técnica

Integración de **CuadraERP (business-api)** con **SAP Business One Service Layer** (OData v4, `/b1s/v2`), usando **Kafka** para procesamiento asíncrono y un **panel administrativo** para activar el plugin y gestionar credenciales.

Referencia oficial SAP: [Service Layer API Reference](https://help.sap.com/doc/056f69366b5345a386bb8149f1700c19/10.0/en-US/Service%20Layer%20API%20Reference.html)

---

## 1. Resumen ejecutivo

| Capacidad | Dirección | Mecanismo |
|-----------|-----------|-----------|
| Importación maestros y documentos | SAP → CuadraERP | Webhooks + cola async + `SapImportService` |
| Notas de entrega (DeliveryNotes) | SAP → CuadraERP | Webhook `delivery-notes` → tabla `deliveries` (upsert `sap_doc_entry`) |
| Exportación ventas | CuadraERP → SAP | Cola async + `sapSyncHandlers` |
| Configuración y toggle | Panel admin | Tabla `sap_integration_settings` + `/api/config/sap` |
| Prueba de conexión | Panel admin | `POST /api/config/sap/test-connection` → `/Login` |

**No se usa Debezium.** Los eventos son JSON propios publicados en temas Kafka `cuadra.sap.*`.

---

## 2. Arquitectura

```mermaid
flowchart TB
    subgraph Frontend
        UI[Panel Config SAP]
        WH[Webhooks / Sync UI]
    end

    subgraph API["business-api"]
        CFG["/api/config/sap"]
        SAP["/api/sap/*"]
        MW[requireSapPluginEnabled]
        PROD[Kafka Producer]
        CON[Kafka Consumer]
        IMP[SapImportService]
        EXP[sapSyncHandlers]
        CLIENT[sapClient]
    end

    subgraph Infra
        K1[cuadra.sap.webhook]
        K2[cuadra.sap.export]
        K3[cuadra.sap.import]
        ZK[Zookeeper + Kafka]
    end

    subgraph External
        SL[SAP Service Layer]
        PG[(PostgreSQL externo)]
    end

    UI --> CFG
    UI --> CFG
    WH --> SAP
    SAP --> MW
    MW --> PROD
    PROD --> K1 & K2 & K3
    K1 & K2 & K3 --> CON
    CON --> IMP & EXP
    IMP & EXP --> CLIENT
    CLIENT --> SL
    IMP & EXP --> PG
    CFG --> CLIENT
    ZK --> K1
```

### Flujo webhook

1. Cliente llama `GET` o `POST` `/api/sap/{entidad}/{id}` (o `GET .../{entidad}/search`).
2. Por defecto la API responde **202** y publica en `cuadra.sap.webhook`.
3. Consumidor Kafka ejecuta:
   - `fetch` — lee un registro en SAP;
   - `search` — lista con OData (`$filter`, `$top`…);
   - `import` — crea/actualiza en PostgreSQL (`?action=update` en HTTP).
4. Con `?sync=true` la misma petición ejecuta la acción y devuelve **200** (útil en pruebas).
5. Si `is_enabled = false`, la API responde **503** y el consumidor ignora mensajes.

---

## 3. Estructura del código

```
src/
├── sap/
│   ├── sapClient.ts              # Cliente HTTP + Login + testSapConnection
│   ├── sapOData.ts               # Helpers OData / paginación
│   ├── sapImport.types.ts        # Tipos de entidades importables
│   ├── plugin/sapEntityRegistry.ts  # Catálogo entidades ↔ URLs webhooks
│   ├── kafka/events.ts           # Contratos de mensajes Kafka
│   ├── kafka/producer.ts
│   ├── kafka/config.ts
│   ├── dto/                      # DTOs Service Layer
│   ├── mappers/                  # CuadraERP → SAP (export)
│   ├── import/                   # SAP → CuadraERP (mapeo e import)
│   └── sync-dtos/                # DTOs para lectura SQL export
├── services/sap/
│   ├── sapIntegrationSettings.service.ts  # Toggle + credenciales BD/env
│   ├── sapImportService.ts       # Import batch y por ID
│   ├── sapSyncHandlers.ts        # Export orders/invoices/payments
│   ├── sapWebhookService.ts      # Encolar y procesar webhooks
│   ├── kafkaConsumer.ts
│   └── sourceDataLoader.ts
├── controllers/
│   ├── sap.controller.ts
│   ├── sap-integration-config.controller.ts
│   └── sap-sync.controller.ts
├── routes/
│   ├── sap.routes.ts
│   ├── sap-integration-config.routes.ts  # montado en /api/config/sap
│   └── sap-sync.routes.ts        # legacy /api/sap-sync
├── middlewares/sapPluginEnabled.ts
└── models/Integration/
    ├── SapIntegrationSettings.ts
    └── SapSyncState.ts

migrations/
├── 20260208130000-add-sap-sync-fields.js
├── 20260525140000-create-sap-integration-settings.js
└── 20260724120000-create-delivery-notes-sap.js   # sap_* en deliveries + invoices.delivery_id

scripts/
├── start.sh          # Dev: Kafka + migrate + npm run dev
├── kafka.sh          # Solo Kafka
└── sap-import.ts     # CLI importación masiva
```

---

## 4. Base de datos

### 4.1 `sap_integration_settings` (singleton `id = 1`)

| Columna | Descripción |
|---------|-------------|
| `is_enabled` | **Interruptor del plugin** (panel admin) |
| `sap_url` | Base Service Layer, ej. `https://host:50000/b1s/v2` |
| `sap_company` | CompanyDB |
| `sap_user` / `sap_password` | Credenciales login |
| `sap_credit_card_code` | Código tarjeta B1 (pagos export) |
| `sap_tls_insecure` | Omitir validación TLS (solo dev) |

Si un campo es `NULL`, se usa fallback de variables de entorno (`.env`).

Migración: `migrations/20260525140000-create-sap-integration-settings.js`

### 4.2 `sap_sync_states`

Trazabilidad de exportación CuadraERP → SAP (`source_table`, `source_id`, `sap_doc_entry`, `sync_status`, errores, etc.).

Migración: `migrations/20260208130000-add-sap-sync-fields.js`

### 4.3 Campos `sap_*` en documentos

Tablas: `sales_orders`, `invoices`, `payments`, `credit_notes`, `return_requests`, **`deliveries`**.

- `sap_doc_entry`, `sap_doc_number`, `sap_doc_data` (JSONB)
- Upsert de import por webhook/masivo: clave `sap_doc_entry`

### 4.4 `deliveries` (DeliveryNotes SAP)

Notas de entrega **SAP** (ObjectType **15**, recurso `/DeliveryNotes`) se importan a la **misma** tabla de entregas Cuadra: `deliveries` / `delivery_lines`.

> **No** existe tabla `delivery_notes`. Un diseño previo con esa tabla se eliminó en la migración `20260724120000-create-delivery-notes-sap.js`.

| Campo / tabla | Uso |
|---------------|-----|
| `deliveries` | Cabecera (upsert por `sap_doc_entry`) |
| `delivery_lines` | Líneas (`qty_delivered`); al reimportar se reemplazan todas |
| `deliveries.sales_order_id` | 1ª línea DN con `BaseType = 17` + `BaseEntry` → OV |
| `invoices.delivery_id` | Factura con línea `BaseType = 15` + `BaseEntry` = DocEntry DN |
| `return_requests.delivery_id` | Devolución con línea `BaseType = 15` + `BaseEntry` = DocEntry DN |

**Status importado** (`mapDeliveryStatus`):

| SAP | `deliveries.status` |
|-----|---------------------|
| Cancelado (`Cancelled` / `bost_Cancelled`) | `cancelled` |
| Cerrado (`bost_Close`) | `delivered` |
| Resto (abierto) | `shipped` |

No usa el flujo de picking Cuadra (`draft` → `picking` → `picked`). El import SAP **no** crea `delivery_picking_lines`.

**Migración** `20260724120000-create-delivery-notes-sap.js` (idempotente):

1. Limpia diseño viejo si existía: `delivery_notes`, `delivery_note_lines`, `invoices.delivery_note_id`, `return_requests.delivery_note_id`.
2. Añade `deliveries.sap_doc_entry` / `sap_doc_number` / `sap_doc_data` + índice.
3. Añade `invoices.delivery_id` → FK `deliveries.id` (`return_requests.delivery_id` ya existía).

---

## 5. Configuración (variables de entorno)

Ver `.env.example`:

| Variable | Uso |
|----------|-----|
| `SAP_URL`, `SAP_COMPANY`, `SAP_USER`, `SAP_PASSWORD` | Fallback si no están en BD |
| `SAP_CREDIT_CARD_CODE` | Pagos con tarjeta en export |
| `SAP_TLS_INSECURE` | `true` en dev con cert autofirmado |
| `KAFKA_BROKERS` | `localhost:9092` (API en host) o `kafka:29092` (API en Docker) |
| `KAFKA_TOPIC_PREFIX` | Prefijo temas (default `cuadra.sap`) |
| `SAP_KAFKA_ENABLED` | `false` desactiva consumidor al arrancar |
| `SAP_PLUGIN_FORCE_DISABLE` | `true` fuerza plugin off aunque BD diga enabled |

**PostgreSQL** no va en Docker del proyecto; se configura con `DB_*` hacia el servidor externo.

---

## 6. Kafka

### Temas

| Tema | Evento `type` | Uso |
|------|---------------|-----|
| `cuadra.sap.webhook` | `webhook` | `GET/POST /api/sap/:entity/:id` |
| `cuadra.sap.export` | `export` | Enviar documento local a SAP |
| `cuadra.sap.import` | `import` / `import_bulk` | Importar desde SAP |

### Arranque local

```bash
./scripts/kafka.sh up
# o
npm run kafka:up

./scripts/start.sh        # Kafka + migrate + npm run dev
```

Compose: `docker-compose.kafka.yml` / `docker-compose.infra.yml` (solo Kafka, sin Postgres).

El consumidor se inicia en `src/index.ts` si `SAP_KAFKA_ENABLED !== "false"`.

---

## 7. API REST

Todas las rutas (salvo auth) requieren JWT: `Authorization: Bearer <token>`.

### 7.1 Panel administrativo — `/api/config/sap`

Aparece en el menú de configuración vía `GET /api/config` (sección `id: "sap"`).

| Método | Ruta | Permiso | Descripción |
|--------|------|---------|-------------|
| GET | `/api/config/sap` | `sap.config_view` | Lee configuración (password enmascarado `********`) |
| PUT | `/api/config/sap` | `sap.config_edit` | Guarda credenciales y `is_enabled` |
| POST | `/api/config/sap/test-connection` | `sap.config_edit` | Prueba `POST /Login` en Service Layer |

**PUT body (ejemplo):**

```json
{
  "is_enabled": true,
  "sap_url": "https://192.0.0.1:50000/b1s/v2",
  "sap_company": "SBODEMO",
  "sap_user": "manager",
  "sap_password": "secret",
  "sap_tls_insecure": true,
  "sap_credit_card_code": "100000000"
}
```

**Test connection — éxito (200):**

```json
{
  "success": true,
  "message": "Autenticación SAP exitosa.",
  "sap_url": "https://.../b1s/v2",
  "company": "SBODEMO",
  "user": "manager",
  "latency_ms": 280
}
```

**Test connection — error (400/401):**

```json
{
  "success": false,
  "message": "Prueba de conexión SAP: ...",
  "status": 401,
  "retryable": true
}
```

> La prueba de conexión **no requiere** `is_enabled = true`.  
> Errores de red (`ENETUNREACH`, `ECONNREFUSED`) indican que el **host de la API** no alcanza SAP (VPN, firewall, IP), no credenciales incorrectas.

### 7.2 Operaciones SAP — `/api/sap`

Requieren **`is_enabled = true`** (middleware `requireSapPluginEnabled` → 503 `SAP_PLUGIN_DISABLED`).

| Método | Ruta | Permiso | Comportamiento |
|--------|------|---------|----------------|
| GET | `/api/sap` | `sap.view` | Catálogo entidades + `plugin_enabled` |
| GET | `/api/sap/status` | `sap.view` | Estado rápido del plugin |
| GET | `/api/sap/:entity/search` | `sap.webhook` | Búsqueda OData (`$filter`, `$top`…) |
| GET | `/api/sap/:entity/:id` | `sap.webhook` | Por ID: `?action=fetch\|search\|update` (ver ejemplos) |
| POST | `/api/sap/:entity/:id` | `sap.webhook` | **202** → Kafka; `?action=update` importa/actualiza |
| GET | `/api/sap/:entity/:id?persist=false` | `sap.webhook` | Atajo: `action=fetch` |
| GET/POST | `...?sync=true` | `sap.webhook` | Ejecución **síncrona** (pruebas, sin Kafka) |

**Ejemplos curl (buscar / actualizar):** [`docs/SAP-WEBHOOK-EXAMPLES.md`](./SAP-WEBHOOK-EXAMPLES.md)
| POST | `/api/sap/sync/export` | `sap.export` | **202** → export a SAP |
| POST | `/api/sap/sync/import` | `sap.import` | **202** → import un registro |
| POST | `/api/sap/sync/import/bulk` | `sap.import` | **202** → import masivo |
| POST | `/api/sap/sync/import/run` | `sap.import` | Import **síncrono** (admin) |
| GET | `/api/sap/sync-state/:table/:id` | `sap.view_sync` | Estado sync (funciona con plugin off) |

**Legacy:** `GET /api/sap-sync/:sourceTable/:sourceId` (misma lectura de estado).

### 7.3 Entidades webhook

| Slug URL | Recurso SAP | ID en URL | Import a BD |
|----------|-------------|-----------|-------------|
| `branches` | Branches | `Code` | Sí |
| `warehouses` | Warehouses | `WarehouseCode` | Sí |
| `cost-centers` | ProfitCenters | `CenterCode` | Sí |
| `products` | Items | `ItemCode` | Sí |
| `orders` | Orders | `DocEntry` | Sí → `sales_orders` |
| `invoices` | Invoices | `DocEntry` | Sí → `invoices` |
| `delivery-notes` | `/DeliveryNotes` | `DocEntry` | Sí → `deliveries` |
| `returns` | Returns | `DocEntry` | Sí → `return_requests` |
| `credit-notes` | CreditNotes | `DocEntry` | Sí → `credit_notes` |
| `payments` | IncomingPayments | `DocEntry` | Solo `fetch` |
| `business-partners` | BusinessPartners | `CardCode` | Solo `fetch` |

**Alias import masivo / CLI:** slug URL `delivery-notes` ↔ entidad `deliveries` (también `delivery_notes`, `deliverynotes`, `notas_entrega`).

### 7.3.1 Notas de entrega (DeliveryNotes) — SAP → Cuadra

- **Recurso SAP:** `/DeliveryNotes` (ObjectType **15**).
- **Persistencia:** `deliveries` + `delivery_lines`; upsert por `sap_doc_entry`.
- **API negocio Cuadra:** mismas entregas en `/api/delivery` (picking local y DN SAP comparten tabla).
- **Dirección:** solo SAP → Cuadra (no hay export de `deliveries` a SAP en el registry).
- **Requisitos webhook:** plugin activo + recepción habilitada (`webhook_receive_enabled`) + permiso `sap.webhook`.

| Relación | Cómo se resuelve |
|----------|------------------|
| DN → OV | Línea DN con `BaseType = 17` → `deliveries.sales_order_id` |
| Factura → DN | Línea factura `BaseType = 15` + `BaseEntry` = DocEntry DN → `invoices.delivery_id` |
| Devolución → DN | Línea return `BaseType = 15` + `BaseEntry` = DocEntry DN → `return_requests.delivery_id` |

**Desde SAP / B1i** (crear o modificar DeliveryNote):

```http
POST /api/sap/delivery-notes/{DocEntry}?action=update
POST /api/sap/delivery-notes/15?action=update&sync=true
```

| Acción | Endpoint |
|--------|----------|
| Buscar por fecha | `GET /api/sap/delivery-notes/search?$filter=DocDate ge '2026-01-01'` |
| Buscar por DocEntry | `GET /api/sap/delivery-notes/15?action=search&sync=true` |
| Importar / actualizar | `POST /api/sap/delivery-notes/15?action=update` |
| Import masivo | `POST /api/sap/sync/import/run` body `{"entities":["deliveries"]}` |

Orden recomendado: importar OV / factura / devolución relacionadas antes (o re-importar la DN) para que se armen los vínculos.

**Respuesta webhook (202):**

```json
{
  "message": "Procesamiento encolado en Kafka (segundo plano)",
  "topic": "cuadra.sap.webhook",
  "job": "invoices:100",
  "action": "import",
  "slug": "invoices",
  "sapId": "100"
}
```

### 7.4 Mensajes Kafka (referencia)

**Webhook:**

```json
{
  "type": "webhook",
  "slug": "invoices",
  "sapId": "100",
  "action": "import",
  "requestedAt": "2026-05-25T12:00:00.000Z"
}
```

**Export:**

```json
{
  "type": "export",
  "table": "sales_orders",
  "sourceId": 42,
  "requestedAt": "..."
}
```

**Import:**

```json
{
  "type": "import",
  "entity": "invoices",
  "sapId": "100",
  "requestedAt": "..."
}
```

---

## 8. Permisos

Definidos en `src/constants/permissions.ts`:

| Código | Uso |
|--------|-----|
| `sap.config_view` | Ver configuración panel |
| `sap.config_edit` | Editar, probar conexión |
| `sap.view` | Catálogo / status |
| `sap.webhook` | Webhooks por entidad |
| `sap.import` | Import manual / bulk |
| `sap.export` | Export a SAP |
| `sap.view_sync` | Consultar `sap_sync_states` |

Seeder: `seeders/20260525140001-sap-integration-permissions.js`

---

## 9. Exportación CuadraERP → SAP

Implementación: `src/services/sap/sapSyncHandlers.ts`

| Tabla local | Documento SAP | Notas |
|-------------|---------------|--------|
| `sales_orders` | Orders | Crea orden; luego dispara facturas/pagos asociados |
| `invoices` | Invoices (factura de reserva) | Requiere orden ya sincronizada (`BaseEntry`) |
| `payments` | IncomingPayments | Requiere facturas con `sap_doc_entry` |

Estado en `sap_sync_states` y columnas `sap_*` en tablas de negocio.

---

## 10. Importación SAP → CuadraERP

Implementación: `src/services/sap/sapImportService.ts`

**CLI:**

```bash
npm run sap:import
npm run sap:import -- --entities=products,invoices
```

Entidades: `branches`, `warehouses`, `cost_centers`, `products`, `uoms`, `orders`, `invoices`, `deliveries` (DeliveryNotes), `returns`, `credit_notes`.

Clientes: resolución por `thirds.code` = `CardCode`; opción `SAP_IMPORT_AUTO_CUSTOMERS` para crear desde `BusinessPartners`.

**DeliveryNotes:** implementación en `SapImportService.importDeliveries` + `linkDeliveryFromSapDocument`; status en `mapDeliveryStatus` (`sap/import/sapImportMapper.ts`).

---

## 11. Cliente SAP (`sapClient`)

- Autenticación: `POST /Login` con sesión por cookies.
- Credenciales: BD (`sap_integration_settings`) con fallback `.env`.
- `testSapConnection(cfg)`: login aislado + `Logout` (no contamina sesión global).
- Errores de red mapeados a mensajes legibles (`ECONNREFUSED`, `ENETUNREACH`, `401`, etc.).

---

## 12. Frontend — guía de integración

### Menú configuración

1. `GET /api/config` → sección `path: "sap"`.
2. Pantalla en `/config/sap` (según router del front).

### Pantalla Integración SAP

| Acción | API |
|--------|-----|
| Cargar formulario | `GET /api/config/sap` |
| Guardar | `PUT /api/config/sap` |
| Probar conexión | `POST /api/config/sap/test-connection` |
| Toggle activar | `PUT` con `{ "is_enabled": true/false }` |

**Password:** si el usuario no cambia la clave, no enviar `sap_password` o enviar `********`; el backend conserva la guardada.

### Indicador global

`GET /api/sap/status` → `{ "plugin_enabled": true|false }`.

### Webhooks desde UI

`POST /api/sap/invoices/100` → esperar **202**; el trabajo real ocurre en el consumidor Kafka (logs del servidor).

---

## 13. Despliegue Docker

`docker-compose.yml` incluye Kafka + API + nginx. La API en contenedor usa:

```yaml
environment:
  KAFKA_BROKERS: kafka:29092
```

PostgreSQL y SAP deben ser alcanzables **desde el contenedor** de la API (no usar `localhost` para servicios externos).

---

## 14. Troubleshooting

| Síntoma | Causa probable | Acción |
|---------|----------------|--------|
| `ECONNREFUSED localhost:9092` | Kafka no levantado | `./scripts/kafka.sh up` |
| `SAP_PLUGIN_DISABLED` (503) | Plugin off en panel | `PUT` `is_enabled: true` |
| `ENETUNREACH host:50000` | Sin ruta/VPN a SAP | Probar `curl` desde el **mismo host** que la API |
| `401` en test-connection | Credenciales / CompanyDB | Revisar user, password, company |
| Webhook 202 pero no importa | Consumer off o plugin off | Logs API, cola async, `is_enabled`, recepción webhook |
| DN no aparece / no relaciona | Migración pendiente o docs base sin importar | Correr `20260724120000-create-delivery-notes-sap.js`; importar OV/factura/return antes o re-importar DN |
| Consumer no procesa | Plugin desactivado | Normal: mensajes se ignoran hasta activar |

---

*Última actualización: 2026-07-24 — webhook DeliveryNotes (`delivery-notes` → `deliveries`), migración `20260724120000-create-delivery-notes-sap.js`, relaciones BaseType 15/17.*