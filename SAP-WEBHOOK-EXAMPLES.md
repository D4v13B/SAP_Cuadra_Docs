# Webhooks SAP — Buscar y actualizar entidades

Guía práctica para **`GET/POST /api/sap/:entity/:id`** y **`GET /api/sap/:entity/search`**.

Requisitos:

- Plugin SAP activo (`PUT /api/config/sap` con `is_enabled: true`).
- Recepción de webhooks habilitada (`webhook_receive_enabled`).
- JWT: `Authorization: Bearer <token>`.
- Permiso `sap.webhook`.
- Cola async en ejecución (salvo que use `?sync=true`).
- Para DeliveryNotes: migración `20260724120000-create-delivery-notes-sap.js` aplicada.

Variables de ejemplo:

```bash
export API_URL="http://localhost:3000"
export TOKEN="<jwt>"
```

---

## Acciones (`?action=`)

| Acción | Qué hace | CuadraERP |
|--------|----------|-----------|
| `fetch` | Lee **un** registro en SAP por ID | No persiste |
| `search` | Lista registros en SAP (OData `$filter`, `$top`…) | No persiste |
| `update` / `import` | Importa o **actualiza** en PostgreSQL | Sí (upsert) |

Atajos legacy:

- `?persist=false` o `?fetch=true` → equivale a `action=fetch`.
- `GET /api/sap/invoices/100` sin `action` → **import** (si la entidad lo admite).

Modo **síncrono** (respuesta inmediata, sin Kafka): añada `?sync=true`.

---

## 1. Buscar (search)

### 1.1 Buscar por código de artículo (filtro OData)

```bash
curl -s -G "$API_URL/api/sap/products/search" \
  -H "Authorization: Bearer $TOKEN" \
  --data-urlencode "\$filter=ItemCode eq 'A001'" \
  --data-urlencode "\$top=5" \
  --data-urlencode "sync=true"
```

Respuesta **200** (sync):

```json
{
  "mode": "sync",
  "action": "search",
  "slug": "products",
  "resource": "/Items",
  "count": 1,
  "value": [{ "ItemCode": "A001", "ItemName": "..." }],
  "odata": { "$filter": "ItemCode eq 'A001'", "$top": 5 }
}
```

### 1.2 Buscar facturas recientes

```bash
curl -s -G "$API_URL/api/sap/invoices/search" \
  -H "Authorization: Bearer $TOKEN" \
  --data-urlencode "\$filter=DocDate ge '2026-01-01'" \
  --data-urlencode "\$top=10" \
  --data-urlencode "sync=true"
```

### 1.3 Buscar por ID sin escribir `$filter`

Equivalente a filtrar por `DocEntry` o `ItemCode` según la entidad:

```bash
curl -s "$API_URL/api/sap/products/A001?action=search&sync=true" \
  -H "Authorization: Bearer $TOKEN"
```

```bash
curl -s "$API_URL/api/sap/invoices/100?action=search&sync=true" \
  -H "Authorization: Bearer $TOKEN"
```

### 1.4 Buscar notas de entrega (DeliveryNotes)

Por fecha, cliente o `DocEntry`:

```bash
curl -s -G "$API_URL/api/sap/delivery-notes/search" \
  -H "Authorization: Bearer $TOKEN" \
  --data-urlencode "\$filter=DocDate ge '2026-01-01'" \
  --data-urlencode "\$top=10" \
  --data-urlencode "sync=true"
```

Por cliente (`CardCode`):

```bash
curl -s -G "$API_URL/api/sap/delivery-notes/search" \
  -H "Authorization: Bearer $TOKEN" \
  --data-urlencode "\$filter=CardCode eq 'C20000'" \
  --data-urlencode "\$top=20" \
  --data-urlencode "sync=true"
```

Por `DocEntry`:

```bash
curl -s "$API_URL/api/sap/delivery-notes/15?action=search&sync=true" \
  -H "Authorization: Bearer $TOKEN"
```

Respuesta **200** (sync):

```json
{
  "mode": "sync",
  "action": "search",
  "slug": "delivery-notes",
  "resource": "/DeliveryNotes",
  "count": 1,
  "value": [{ "DocEntry": 15, "DocNum": 22, "CardCode": "C20000" }],
  "odata": { "$filter": "DocEntry eq 15", "$top": 20 }
}
```

> Recurso SAP: `/DeliveryNotes` (ObjectType 15). Se importa a `deliveries` / `delivery_lines` con `action=update`. Upsert por `sap_doc_entry`.

### 1.5 Búsqueda asíncrona (202)

```bash
curl -s -G "$API_URL/api/sap/products/search" \
  -H "Authorization: Bearer $TOKEN" \
  --data-urlencode "\$filter=contains(ItemName,'Laptop')" \
  --data-urlencode "\$top=20"
```

Respuesta **202**:

```json
{
  "message": "Búsqueda encolada en Kafka (segundo plano)",
  "topic": "cuadra.sap.webhook",
  "job": "products:search",
  "action": "search",
  "slug": "products",
  "sapId": "",
  "odata": { "$filter": "contains(ItemName,'Laptop')", "$top": 20 }
}
```

Revise los logs del servidor: `[Kafka webhook] search products: N registro(s)`.

---

## 2. Leer un registro (fetch)

### 2.1 Solo lectura en SAP (no guarda en CuadraERP)

```bash
curl -s "$API_URL/api/sap/products/A001?action=fetch&sync=true" \
  -H "Authorization: Bearer $TOKEN"
```

Atajo legacy:

```bash
curl -s "$API_URL/api/sap/invoices/100?persist=false&sync=true" \
  -H "Authorization: Bearer $TOKEN"
```

### 2.2 Socio de negocio (solo fetch; no hay import a BD)

```bash
curl -s "$API_URL/api/sap/business-partners/C20000?action=fetch&sync=true" \
  -H "Authorization: Bearer $TOKEN"
```

### 2.3 Fetch asíncrono

```bash
curl -s "$API_URL/api/sap/invoices/100?action=fetch" \
  -H "Authorization: Bearer $TOKEN"
```

---

## 3. Actualizar en CuadraERP (update / import)

`action=update` importa el registro desde SAP y hace **create o update** en la base local (mismo flujo que `import`).

### 3.1 Actualizar un producto

```bash
curl -s -X POST "$API_URL/api/sap/products/A001?action=update&sync=true" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json"
```

Respuesta **200**:

```json
{
  "mode": "sync",
  "action": "update",
  "slug": "products",
  "sapId": "A001",
  "created": 0,
  "updated": 1,
  "skipped": 0,
  "errors": []
}
```

### 3.2 Actualizar factura y orden

```bash
curl -s -X POST "$API_URL/api/sap/invoices/100?action=update&sync=true" \
  -H "Authorization: Bearer $TOKEN"
```

```bash
curl -s -X POST "$API_URL/api/sap/orders/50?action=update&sync=true" \
  -H "Authorization: Bearer $TOKEN"
```

### 3.3 Actualizar devolución, nota de crédito y nota de entrega

```bash
curl -s -X POST "$API_URL/api/sap/returns/10?action=update&sync=true" \
  -H "Authorization: Bearer $TOKEN"
```

```bash
curl -s -X POST "$API_URL/api/sap/credit-notes/5?action=update&sync=true" \
  -H "Authorization: Bearer $TOKEN"
```

```bash
# Crear/modificar DeliveryNote en SAP → notificar a Cuadra (DocEntry = 15)
curl -s -X POST "$API_URL/api/sap/delivery-notes/15?action=update&sync=true" \
  -H "Authorization: Bearer $TOKEN"
```

Al importar una nota de entrega se relacionan:

- **OV** si `DocumentLines.BaseType = 17` → `deliveries.sales_order_id`
- **Factura** si alguna factura local tiene línea `BaseType = 15` + `BaseEntry` = DocEntry → `invoices.delivery_id`
- **Devolución** si alguna devolución local tiene línea `BaseType = 15` + `BaseEntry` = DocEntry → `return_requests.delivery_id`

Import masivo solo DN:

```bash
curl -s -X POST "$API_URL/api/sap/sync/import/run" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"entities":["deliveries"]}'
```

Permiso: `sap.import`. Entidad API/CLI: `deliveries` (slug webhook: `delivery-notes`).

### 3.4 Actualización en segundo plano (async)

```bash
curl -s -X POST "$API_URL/api/sap/invoices/100?action=update" \
  -H "Authorization: Bearer $TOKEN"
```

Respuesta **202**:

```json
{
  "message": "Procesamiento encolado en Kafka (segundo plano)",
  "hint": "Añada ?sync=true para ejecutar en la misma petición (pruebas).",
  "topic": "cuadra.sap.webhook",
  "job": "invoices:100",
  "action": "import",
  "slug": "invoices",
  "sapId": "100"
}
```

### 3.5 Import por defecto (GET sin action)

En entidades con import habilitado, un `GET` dispara import:

```bash
curl -s "$API_URL/api/sap/warehouses/01?sync=true" \
  -H "Authorization: Bearer $TOKEN"
```

---

## 4. Entidades y soporte de update

| Slug | ID ejemplo | `action=update` | `action=search` |
|------|------------|-----------------|-----------------|
| `products` | `A001` | Sí | Sí |
| `warehouses` | `01` | Sí | Sí |
| `branches` | `1` | Sí | Sí |
| `cost-centers` | `CC01` | Sí | Sí |
| `orders` | `50` | Sí | Sí |
| `invoices` | `100` | Sí | Sí |
| `delivery-notes` | `15` | Sí → `deliveries` | Sí |
| `returns` | `10` | Sí | Sí |
| `credit-notes` | `5` | Sí | Sí |
| `payments` | `20` | No (solo fetch/search) | Sí |
| `business-partners` | `C20000` | No (solo fetch/search) | Sí |

---

## 5. Parámetros OData útiles

| Parámetro | Ejemplo |
|-----------|---------|
| `$filter` | `DocEntry eq 100` |
| `$filter` | `ItemCode eq 'A001'` |
| `$filter` | `contains(ItemName,'Laptop')` |
| `$top` | `10` (máximo filas; default 20 en search) |
| `$skip` | `50` |
| `$select` | `ItemCode,ItemName,QuantityOnStock` |
| `$expand` | `ItemPrices` (según recurso SAP) |

También puede enviar `filter` sin `$` o el cuerpo JSON en `POST`:

```bash
curl -s -X POST "$API_URL/api/sap/products/search?sync=true" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"$filter":"Frozen eq '\''tNO'\''","$top":5}'
```

---

## 6. Catálogo y errores

Listar entidades y ejemplos integrados:

```bash
curl -s "$API_URL/api/sap" -H "Authorization: Bearer $TOKEN"
```

| HTTP | Causa |
|------|--------|
| 503 | Plugin SAP desactivado |
| 404 | Slug de entidad incorrecto |
| 400 | `action=update` en entidad sin import |
| 401 | Token inválido |

---

## 7. Flujo recomendado en integraciones

```mermaid
sequenceDiagram
    participant SAP as SAP B1
    participant WH as Webhook caller
    participant API as business-api
    participant Q as Cola async
    participant DB as PostgreSQL

    WH->>API: POST /sap/delivery-notes/15?action=update
    API->>Q: webhook import
    API-->>WH: 202 Accepted
    Q->>API: worker
    API->>SAP: GET /DeliveryNotes(15)
    API->>DB: upsert deliveries + delivery_lines
```

Desde SAP/B1i (o el caller que ya use para invoices/returns), apuntar el evento create/update de **DeliveryNotes** a:

```http
POST /api/sap/delivery-notes/{DocEntry}?action=update
```

Para pruebas manuales use **`sync=true`**; en producción omita `sync` y confíe en el worker async.

Ver también: [`SAP-INTEGRATION.md`](./SAP-INTEGRATION.md) (§4.4 y §7.3.1 — DeliveryNotes).

Ver también: [`SAP-INTEGRATION.md`](./SAP-INTEGRATION.md).